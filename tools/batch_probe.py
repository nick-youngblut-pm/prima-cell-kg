"""Submit and inspect the one Batch job of the recovery test.

The official clients sit behind two narrow protocols. Configuration returned
by the service is compared with the request field by field, never by label.
"""

import json
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Protocol

from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    BatchTarget,
    Hold,
    Intent,
    Manifest,
)
from prima_cell_kg.checkpoint import Observation as JobRecord
from prima_cell_kg.cloud_storage import provider
from prima_cell_kg.images import ContainerImage
from tools.batch_handoff import (
    _RESULT,
    Job,
    Observation,
    Probe,
    ProbeEvidence,
    recorded,
)
from tools.slurm_probe import COMMAND_SECONDS, printed

# A fresh worker has no such directory. The container runtime creates it.
_VOLUME = "/tmp/probe:/work:rw"
# The runtime creates it for root. Hand it to the image user only while empty, so
# a leftover checkpoint stops the job. Both phases then run the unchanged image
# command as that user, in separate containers without a network.
_PREPARE = (
    "import os, sys; "
    "os.listdir('/work') and sys.exit('volume in use'); "
    "os.chmod('/work', 0o700); "
    "os.chown('/work', 65532, 65532)"
)
_PHASES = sorted(("checkpoint written", _RESULT.decode()))
_STATES = {
    "QUEUED": "pending",
    "SCHEDULED": "pending",
    "RUNNING": "running",
    "SUCCEEDED": "succeeded",
    "FAILED": "failed",
    # A cancelled job may have run and cost something. Its billing decides.
    "CANCELLATION_IN_PROGRESS": "running",
    "CANCELLED": "failed",
}


class Jobs(Protocol):
    def create(
        self,
        parent: str,
        job_id: str,
        spec: dict[str, Any],
        *,
        request: str,
        timeout: int,
    ) -> str:
        """Send one request without retries and return the created resource name."""
        ...

    def get(self, name: str) -> Mapping[str, Any] | None:
        """Return the job, or None only if the service says it does not exist."""
        ...


class Logs(Protocol):
    def lines(self, project: str, uid: str, since: str) -> Iterable[str]:
        """Return task output for one job from the project's log store."""
        ...


def specification(probe: Probe, job: Job) -> dict[str, Any]:
    """Build the provider request from the approved probe."""
    prepare = {
        "image_uri": probe.image,
        "entrypoint": "/opt/app/.venv/bin/python",
        "commands": ["-I", "-B", "-c", _PREPARE],
        "volumes": [_VOLUME],
        "options": "--network=none --user=0:0",
    }
    phase = {
        "image_uri": probe.image,
        "volumes": [_VOLUME],
        "options": "--network=none",
    }
    return {
        "task_groups": [
            {
                "task_count": 1,
                "task_spec": {
                    "runnables": [
                        {"container": prepare},
                        {"container": phase},
                        {"container": phase},
                    ],
                    "compute_resource": {"cpu_milli": 1000, "memory_mib": 512},
                    "max_run_duration": "300s",
                    "max_retry_count": 0,
                },
            }
        ],
        "allocation_policy": {
            "location": {"allowed_locations": [f"regions/{probe.region}"]},
            "instances": [
                {
                    "policy": {
                        "machine_type": probe.machine_type,
                        "provisioning_model": "STANDARD",
                        # This image has a container runtime installed, so the
                        # worker needs no route to the internet.
                        "boot_disk": {"image": "batch-cos"},
                    }
                }
            ],
            "service_account": {"email": probe.worker},
            "network": {
                "network_interfaces": [
                    {
                        "network": probe.network,
                        "subnetwork": probe.subnetwork,
                        "no_external_ip_address": True,
                    }
                ]
            },
        },
        "labels": {"attempt": job.attempt_id.hex},
        "logs_policy": {"destination": "CLOUD_LOGGING"},
    }


def _effective(job: Mapping[str, Any]) -> dict[str, Any]:
    """Project what the job runs, where and as whom. Omissions equal defaults."""
    group = _one(job.get("task_groups"))
    task = group.get("task_spec") or {}
    policy = job.get("allocation_policy") or {}
    instance = _one(policy.get("instances"))
    machine = instance.get("policy") or {}
    nic = _one((policy.get("network") or {}).get("network_interfaces"))
    resource = task.get("compute_resource") or {}
    keys = ("image_uri", "entrypoint", "commands", "volumes", "options", "username")
    return {
        "tasks": int(group.get("task_count") or 1),
        "task_environments": group.get("task_environments") or [],
        "containers": [
            {k: (item.get("container") or {}).get(k) or None for k in keys}
            for item in task.get("runnables") or []
        ],
        "flags": [
            bool(item.get(flag))
            for item in task.get("runnables") or []
            for flag in ("ignore_exit_status", "background", "always_run")
        ],
        "environment": task.get("environment") or None,
        "volumes": task.get("volumes") or None,
        "cpu_milli": int(resource.get("cpu_milli") or 0),
        "memory_mib": int(resource.get("memory_mib") or 0),
        "duration": task.get("max_run_duration"),
        "retries": int(task.get("max_retry_count") or 0),
        "machine": machine.get("machine_type"),
        "provisioning": machine.get("provisioning_model"),
        "accelerators": machine.get("accelerators") or None,
        "template": instance.get("instance_template") or None,
        "worker": (policy.get("service_account") or {}).get("email"),
        "network": nic.get("network"),
        "subnetwork": nic.get("subnetwork"),
        "external_ip": not nic.get("no_external_ip_address"),
    }


def _result(lines: Iterable[str]) -> bytes | None:
    """Return the result only if each phase reported exactly once.

    Log entries can arrive late and in any order. The second phase reports
    success only after it verified the checkpoint that the first one wrote.
    """
    return _RESULT if sorted(printed(lines)) == _PHASES else None


def _one(items: Any) -> Mapping[str, Any]:
    # An empty record never equals an approved request.
    return items[0] if items and len(items) == 1 else {}


@dataclass
class BatchProbe:
    """Submitter, inspector and accountant adapter over one evidence snapshot."""

    probe: Probe
    project_number: int
    container: ContainerImage
    max_seconds: int
    jobs: Jobs
    logs: Logs
    evidence: ProbeEvidence = field(init=False)

    def __post_init__(self) -> None:
        self.evidence = self._snapshot(())

    def _snapshot(self, matches: tuple[Observation, ...]) -> ProbeEvidence:
        return ProbeEvidence(self.probe, self.container, self.max_seconds, matches)

    def ready(self) -> None:
        """Prove read access to the Batch API before anything is reserved."""
        region = f"projects/{self.probe.project}/locations/{self.probe.region}"
        try:
            self.jobs.get(f"{region}/jobs/preflight")
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("Batch API unavailable or denied") from None

    def _job(self, intent: Intent) -> Job:
        try:
            attempt = Attempt(intent, intent.intended_id)
            return recorded(attempt, self.container).bind(self.probe)
        except ValueError:
            raise Hold("request outside the approved probe") from None

    def _named(self, job: Job, name: str) -> bool:
        """The service may name a project by its ID or by its number."""
        project = f"projects/{self.probe.project}/"
        numbered = f"projects/{self.project_number}/"
        return name in (job.resource, job.resource.replace(project, numbered, 1))

    def submit(self, manifest: Manifest, intent: Intent, now: int, until: int) -> str:
        job = self._job(intent)
        parent, _, job_id = job.resource.partition("/jobs/")
        try:
            created = self.jobs.create(
                parent,
                job_id,
                specification(self.probe, job),
                request=str(intent.attempt_id),
                timeout=min(COMMAND_SECONDS, until - now),
            )
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("unconfirmed Batch submission") from None
        if not self._named(job, created):
            raise Hold("unexpected Batch resource")
        return job_id

    def _observe(self, job: Job) -> tuple[Observation, ...]:
        found = self.jobs.get(job.resource)
        if found is None:
            return ()
        effective = _effective(found)
        exact = effective == _effective(specification(self.probe, job))
        state = _STATES.get((found.get("status") or {}).get("state", ""), "unknown")
        uid = found.get("uid") or ""
        staged = None
        if state == "succeeded" and uid:
            lines = self.logs.lines(self.probe.project, uid, found["create_time"])
            staged = _result(lines)
        label = (found.get("labels") or {}).get("attempt")
        actual = Job(
            job.resource if self._named(job, found["name"]) else found["name"],
            job.attempt_id,
            job.request_digest if exact else "different configuration",
            str(effective["worker"]),
            str(effective["containers"][-1]["image_uri"])
            if effective["containers"]
            else "",
        )
        if label != job.attempt_id.hex:
            raise Hold("job identity mismatch")
        log = f"projects/{self.probe.project}/logs/batch_task_logs?job_uid={uid}"
        return (Observation(actual, state, log if uid else "", staged),)

    def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
        """Collect one snapshot. The accountant then checks these same records.

        The job ID embeds the attempt token, so one exact read covers both.
        """
        job = self._job(intent)
        try:
            matches = self._observe(job)
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("Batch inspection unavailable") from None
        # The service denied that this exact job exists. The checkpoint still
        # requires the ledger to show no reservation or a cancellation.
        self.evidence = replace(
            self._snapshot(matches), verified_empty=None if matches else job
        )
        return self.evidence.lookup(intent, job_id)

    def binding(self) -> tuple[BatchTarget, ContainerImage, str, Amount, int]:
        return self.evidence.binding()

    def __call__(self, attempt: Attempt) -> tuple[str, str | None]:
        evidence = self.evidence
        if attempt.state == "cancelled":
            # Reached only after the accountant's final cancellation. An exact
            # empty search must agree with it and cannot replace it.
            evidence = replace(
                evidence, nonexecution=evidence.verified_empty, verified_empty=None
            )
        return evidence(attempt)


class GoogleJobs:
    """Official Batch client. Every call names the explicit project."""

    def __init__(self, credentials: Any) -> None:
        self._api = provider("google.cloud.batch_v1")
        self._errors = provider("google.api_core.exceptions")
        self._client = self._api.BatchServiceClient(
            credentials=credentials,
            client_options={"api_endpoint": "batch.googleapis.com"},
        )

    @contextmanager
    def _enabled(self) -> Iterator[None]:
        try:
            yield
        except self._errors.PermissionDenied as error:
            if error.reason == "SERVICE_DISABLED":
                # Never enable a service from here.
                raise Hold(
                    "Batch API is not enabled in this project. Ask its owner"
                ) from None
            raise

    def create(
        self,
        parent: str,
        job_id: str,
        spec: dict[str, Any],
        *,
        request: str,
        timeout: int,
    ) -> str:
        message = self._api.CreateJobRequest(
            parent=parent,
            job_id=job_id,
            job=self._api.Job.from_json(json.dumps(spec)),
            request_id=request,
        )
        with self._enabled():
            created = self._client.create_job(message, retry=None, timeout=timeout)
        return str(created.name)

    def get(self, name: str) -> Mapping[str, Any] | None:
        try:
            with self._enabled():
                found = self._client.get_job(name=name, timeout=COMMAND_SECONDS)
        except self._errors.NotFound:
            return None
        return self._api.Job.to_dict(found, use_integers_for_enums=False)  # type: ignore[no-any-return]


class GoogleLogs:
    """Official Logging client, limited to one job's task output."""

    def __init__(self, project: str, credentials: Any) -> None:
        self._client = provider("google.cloud.logging").Client(
            project=project,
            credentials=credentials,
            client_options={"api_endpoint": "logging.googleapis.com"},
        )

    def lines(self, project: str, uid: str, since: str) -> Iterable[str]:
        entries = self._client.list_entries(
            resource_names=[f"projects/{project}"],
            filter_=(
                f'logName="projects/{project}/logs/batch_task_logs" '
                f'AND labels.job_uid="{uid}" AND timestamp>="{since}"'
            ),
        )
        for entry in entries:
            if isinstance(entry.payload, str):
                yield from entry.payload.splitlines()
