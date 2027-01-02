"""Submit and inspect the one Union job of the recovery test.

Union runs one pod. Its first container writes the checkpoint and exits before
the second completes it. The official client sits behind a narrow protocol.

Union answers a repeated run name with the first run and ignores the new
request. So an accepted submission proves nothing. The recorded
configuration is compared with the request, never the name alone.
"""

import asyncio
import json
import os
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from math import ceil
from types import SimpleNamespace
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
    QUEUE_SECONDS,
    RUN_SECONDS,
    WALL_SECONDS,
    Job,
    Observation,
    Probe,
    ProbeEvidence,
    Receipt,
    Site,
    recorded,
)
from tools.slurm_probe import COMMAND_SECONDS

_USER = 65532  # of the pinned image
_TASK = "recovery-probe"
_WRITE, _COMPLETE = "write", "complete"
_STATES = {
    "ACTION_PHASE_QUEUED": "pending",
    "ACTION_PHASE_WAITING_FOR_RESOURCES": "pending",
    # The first container already runs in this phase.
    "ACTION_PHASE_INITIALIZING": "running",
    "ACTION_PHASE_RUNNING": "running",
    "ACTION_PHASE_SUCCEEDED": "succeeded",
    "ACTION_PHASE_FAILED": "failed",
    # A stopped job may have run. Its recorded time is charged.
    "ACTION_PHASE_ABORTED": "failed",
    "ACTION_PHASE_TIMED_OUT": "failed",
}
# The client sets these on every run. Anything else could change the program.
_CLIENT_VARIABLES = {
    "LOG_LEVEL",
    "LOG_FORMAT",
    "USER_LOG_LEVEL",
    "_F_SYS_PATH",
    "_U_USE_ACTIONS",
}


class Runs(Protocol):
    def create(self, name: str, spec: Mapping[str, Any], *, timeout: int) -> str:
        """Ask for one named run and return the name of the run that exists."""
        ...

    def get(self, name: str) -> Mapping[str, Any] | None:
        """Return `action`, `spec` and `outputs`, or None only if the run is absent."""
        ...


def specification(probe: Probe) -> dict[str, Any]:
    """Describe the whole request. Equality with the record accepts a run."""
    container = {
        "image": probe.image,
        "volumeMounts": [{"name": "work", "mountPath": "/work"}],
        "resources": {
            key: {"cpu": "1", "memory": "512Mi"} for key in ("requests", "limits")
        },
        "securityContext": {
            "allowPrivilegeEscalation": False,
            "readOnlyRootFilesystem": True,
            "capabilities": {"drop": ["ALL"]},
        },
    }
    return {
        "queue": probe.site.queue,
        "type": "raw-container",
        "timeout": f"{RUN_SECONDS}s",
        "timeouts": {
            "queuedTimeout": f"{QUEUE_SECONDS}s",
            "deadline": f"{WALL_SECONDS}s",
        },
        "retries": 0,
        "interruptible": False,
        "inputs": [],
        "outputs": [{"key": "result", "value": {"type": {"simple": "STRING"}}}],
        "primary": _COMPLETE,
        "collected": "/var/outputs",
        "identity": None,
        "variables": [],
        "pod": {
            # Give the pod no cluster credential file and no service addresses.
            **dict.fromkeys(
                ("automountServiceAccountToken", "enableServiceLinks"), False
            ),
            "restartPolicy": "Never",
            "securityContext": {
                "runAsNonRoot": True,
                "runAsUser": _USER,
                "runAsGroup": _USER,
                # The volume starts empty and belongs to this group.
                "fsGroup": _USER,
            },
            "volumes": [{"name": "work", "emptyDir": {"sizeLimit": "16Mi"}}],
            # Both run the unchanged image command. Kubernetes starts the second
            # only after the first succeeded.
            "initContainers": [{"name": _WRITE, **container}],
            "containers": [{"name": _COMPLETE, **container}],
        },
    }


def _compact(value: Any) -> Any:
    """Drop empty fields, which the service adds and omits freely.

    Keep the two that change a pod when they are present but empty.
    """
    if isinstance(value, Mapping):
        items = {key: _compact(item) for key, item in value.items()}
        return {
            key: item
            for key, item in items.items()
            if item not in (None, "", [], {}) or key in ("emptyDir", "hostPath")
        }
    if isinstance(value, list):
        return [_compact(item) for item in value]
    return value


def _effective(record: Mapping[str, Any]) -> dict[str, Any]:
    """Project what the run executes, where and as whom. Omissions equal defaults."""
    action, run = record["action"], record["spec"]
    template = action["task"]["taskTemplate"]
    metadata = template.get("metadata") or {}
    interface = template.get("interface") or {}
    pod = template.get("k8sPod") or {}
    names = {item["key"] for item in (run.get("envs") or {}).get("values") or []}
    queues = {run.get("queue"), action["metadata"]["task"].get("queue")}
    return {
        "queue": queues.pop() if len(queues) == 1 else None,
        "type": template.get("type"),
        "timeout": metadata.get("timeout"),
        "timeouts": metadata.get("timeouts"),
        "retries": int((metadata.get("retries") or {}).get("retries") or 0),
        "interruptible": bool(
            metadata.get("interruptible") or run.get("interruptible")
        ),
        "inputs": (interface.get("inputs") or {}).get("variables") or [],
        "outputs": (interface.get("outputs") or {}).get("variables") or [],
        "primary": (template.get("config") or {}).get("primary_container_name"),
        "collected": (pod.get("dataConfig") or {}).get("outputPath"),
        # Any named account, here or in the pod, is a different request.
        "identity": run.get("securityContext")
        or template.get("securityContext")
        or None,
        "variables": sorted(names - _CLIENT_VARIABLES),
        "pod": _compact(pod.get("podSpec") or {}),
    }


def _time(value: object) -> datetime | None:
    try:
        return datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None


def _times(container: Mapping[str, Any]) -> tuple[datetime | None, datetime | None]:
    process = container.get("process") or {}
    return _time(process.get("containerStartTime")), _time(
        process.get("containerEndTime")
    )


def _in_order(attempt: Mapping[str, Any]) -> bool:
    """The record must show the first container finished before the second began."""
    pods = (attempt.get("logContext") or {}).get("pods") or []
    if len(pods) != 1:
        return False
    first = [
        _times(c)
        for c in pods[0].get("initContainers") or []
        if c["containerName"] == _WRITE
    ]
    second = [
        _times(c)
        for c in pods[0].get("containers") or []
        if c["containerName"] == _COMPLETE
    ]
    if len(first) != 1 or len(second) != 1:
        return False
    ((begun, done),), ((started, ended),) = first, second
    if begun is None or done is None or started is None or ended is None:
        return False
    return begun <= done <= started <= ended


def _result(record: Mapping[str, Any]) -> bytes | None:
    """Return the stored result only with a complete record of both phases."""
    attempts = record["action"].get("attempts") or []
    if (
        len(attempts) != 1
        or not _in_order(attempts[0])
        or record["outputs"] != {"result": _RESULT.decode()}
    ):
        return None
    return _RESULT


@dataclass
class UnionProbe:
    """Submitter, inspector and accountant adapter over one evidence snapshot."""

    probe: Probe
    container: ContainerImage
    max_seconds: int
    runs: Runs
    evidence: ProbeEvidence = field(init=False)
    # Recorded seconds of the finished job in the same snapshot.
    seconds: int | None = field(init=False, default=None)

    def __post_init__(self) -> None:
        self.evidence = self._snapshot(())

    def _snapshot(self, matches: tuple[Observation, ...]) -> ProbeEvidence:
        return ProbeEvidence(self.probe, self.container, self.max_seconds, matches)

    def ready(self) -> None:
        """Prove read access to Union before anything is reserved."""
        try:
            self.runs.get("preflight")
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("Union unavailable or denied") from None

    def _job(self, intent: Intent) -> Job:
        try:
            attempt = Attempt(intent, intent.intended_id)
            return recorded(attempt, self.container).bind(self.probe)
        except ValueError:
            raise Hold("request outside the approved probe") from None

    def submit(self, manifest: Manifest, intent: Intent, now: int, until: int) -> str:
        name = self._job(intent).resource.rpartition("/")[2]
        try:
            created = self.runs.create(
                name,
                specification(self.probe),
                timeout=min(COMMAND_SECONDS, until - now),
            )
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("unconfirmed Union submission") from None
        if created != name:
            raise Hold("unexpected Union run")
        return name

    def _observe(self, job: Job) -> tuple[Observation, ...]:
        self.seconds = None
        found = self.runs.get(job.resource.rpartition("/")[2])
        if found is None:
            return ()
        action = found["action"]
        identity = action["id"]["run"]
        resource = "/".join(identity[k] for k in ("org", "project", "domain", "name"))
        if resource != job.resource:
            raise Hold("job identity mismatch")
        attempts = action.get("attempts") or []
        clusters = {a.get("cluster") or "" for a in attempts}
        effective = _effective(found)
        exact = (
            effective == specification(self.probe)
            # Unknown until the job is placed. Another cluster has another payer.
            and clusters <= {"", self.probe.site.cluster}
        )
        status = action.get("status") or {}
        state = _STATES.get(status.get("phase", ""), "unknown")
        if state in ("succeeded", "failed"):
            start, end = _time(status.get("startTime")), _time(status.get("endTime"))
            if start is not None and end is not None and start <= end:
                self.seconds = ceil((end - start).total_seconds())
        pod = effective["pod"]
        images = {
            c.get("image")
            for key in ("initContainers", "containers")
            for c in pod.get(key) or []
        }
        actual = replace(
            job,
            request_digest=job.request_digest if exact else "different configuration",
            image=str(images.pop()) if len(images) == 1 else "",
        )
        placed = clusters == {self.probe.site.cluster}
        staged = _result(found) if state == "succeeded" and placed else None
        return (Observation(actual, state, job.resource, staged),)

    def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
        """Collect one snapshot. The accountant then checks these same records.

        The run name embeds the attempt token, so one exact read covers both.
        """
        job = self._job(intent)
        try:
            matches = self._observe(job)
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("Union inspection unavailable") from None
        # The service denied that this exact run exists. The checkpoint still
        # requires the ledger to show no reservation or a cancellation.
        self.evidence = replace(
            self._snapshot(matches), verified_empty=None if matches else job
        )
        return self.evidence.lookup(intent, job_id)

    def receipt(self, attempt: Attempt) -> Receipt:
        """Read the recorded time of a finished job again and bind it."""
        self.lookup(attempt.intent, attempt.job_id)
        if self.seconds is None:
            raise Hold("no final Union record")
        return Receipt(self._job(attempt.intent), self.seconds)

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


def task(spec: Mapping[str, Any]) -> Any:
    """Translate the request for the official client."""
    flyte = provider("flyte")
    client = provider("kubernetes.client").ApiClient()
    pod = client.deserialize(SimpleNamespace(data=json.dumps(spec["pod"])), "V1PodSpec")
    run, queued, deadline = (
        timedelta(seconds=n) for n in (RUN_SECONDS, QUEUE_SECONDS, WALL_SECONDS)
    )
    item = provider("flyte.extras").ContainerTask(
        name=_TASK,
        image=spec["pod"]["containers"][0]["image"],
        command=[],
        outputs={"result": str},
        output_data_dir=spec["collected"],
        pod_template=flyte.PodTemplate(
            pod_spec=pod, primary_container_name=spec["primary"]
        ),
        retries=spec["retries"],
        timeout=flyte.Timeout(
            max_runtime=run, max_queued_time=queued, deadline=deadline
        ),
        interruptible=spec["interruptible"],
        cache="disable",
        queue=spec["queue"],
    )
    flyte.TaskEnvironment.from_task("prima-cell-kg", item)
    return item


class FlyteRuns:
    """Official client, signed in as the operator through a private file."""

    def __init__(self, config: str, site: Site) -> None:
        # An API key or endpoint here silently replaces the operator's sign-in.
        if any(name.startswith(("FLYTE_", "UNION_")) for name in os.environ):
            raise Hold("unset every FLYTE_* and UNION_* variable")
        # The client otherwise sends its error reports to a third party.
        os.environ["DO_NOT_TRACK"] = "1"
        self._config, self._site = config, site
        self._flyte = provider("flyte")
        self._remote = provider("flyte.remote")
        self._errors = provider("connectrpc.errors")
        self._codes = provider("connectrpc.code").Code

    def _call[T](self, action: Callable[[], Awaitable[T]], timeout: int) -> T:
        async def run() -> T:
            await self._flyte.init_from_config.aio(
                self._config,
                org=self._site.org,
                project=self._site.project,
                domain=self._site.domain,
                sync_local_sys_paths=False,
            )
            return await action()

        return asyncio.run(asyncio.wait_for(run(), timeout))

    def create(self, name: str, spec: Mapping[str, Any], *, timeout: int) -> str:
        async def action() -> str:
            # The client may repeat a request that got no answer. The name makes
            # that harmless, because a second run cannot take it.
            context = self._flyte.with_runcontext(
                mode="remote",
                name=name,
                queue=spec["queue"],
                version=name,
                copy_style="none",
                interruptible=False,
            )
            return str((await context.run.aio(task(spec))).name)

        return self._call(action, timeout)

    def get(self, name: str) -> Mapping[str, Any] | None:
        async def action() -> Mapping[str, Any] | None:
            try:
                run = await self._remote.RunDetails.get.aio(name)
            except self._errors.ConnectError as error:
                if error.code == self._codes.NOT_FOUND:
                    return None
                raise
            # A run without this record exists. Never report it as absent.
            found = await self._remote.ActionDetails.get.aio(run_name=name, name="a0")
            outputs = {}
            if found.done() and str(found.phase).endswith("SUCCEEDED"):
                literals = await found.output_literals.aio()
                outputs = {
                    key: value.scalar.primitive.string_value
                    for key, value in literals.items()
                }
            return {
                "action": json.loads(found.to_json()),
                "spec": json.loads(run.to_json())["runSpec"],
                "outputs": outputs,
            }

        return self._call(action, COMMAND_SECONDS)
