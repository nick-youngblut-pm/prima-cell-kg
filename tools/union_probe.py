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
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from pathlib import Path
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
    "_U_USE_ACTIONS",
}
# Recorded fields that change neither the program, its place nor its identity:
# provenance, storage of results and the lookup of a cache that stays off.
_TEMPLATE_NOTES = {"id"}
_METADATA_NOTES = {"runtime", "discoveryVersion", "generatesDeck"}
_RUN_NOTES = {
    "cacheConfig",
    "clusterPool",  # the cluster itself is checked once the job is placed
    "maxActionConcurrency",
    "rawDataStorage",
    "runStartTime",
    "taskSpecSource",
}
_SECOND = 10**9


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

    # Refuse a used volume. Set nothing on the second container, because Union
    # applies its variables to the first one too.
    first = {"env": [{"name": "PROBE_FIRST", "value": "1"}]}
    return {
        "queue": probe.site.queue,
        "type": "raw-container",
        "timeout": f"{RUN_SECONDS}s",
        "timeouts": {
            "queuedTimeout": f"{QUEUE_SECONDS}s",
            "deadline": f"{WALL_SECONDS}s",
        },
        # The platform repeats an attempt that it lost, for example with its
        # node. The deadline above covers all attempts together. A failure of
        # the program itself is final.
        "retries": {},
        "interruptible": False,
        "inputs": [],
        "outputs": [{"key": "result", "value": {"type": {"simple": "STRING"}}}],
        "primary": _COMPLETE,
        "data": {
            "enabled": True,
            "inputPath": "/var/inputs",
            "outputPath": "/var/outputs",
        },
        "submitter": ["user"],
        "variables": [],
        "other": {},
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
            "initContainers": [{"name": _WRITE, **container, **first}],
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


def _rest(value: Mapping[str, Any], known: set[str]) -> dict[str, Any]:
    return {key: item for key, item in _compact(value).items() if key not in known}


def _effective(record: Mapping[str, Any]) -> dict[str, Any]:
    """Project what the run executes, where and as whom. Omissions equal defaults.

    A field that this function does not know lands in `other`, which must stay
    empty. So a new or unusual setting holds instead of passing unnoticed.
    """
    action, run = record["action"], record["spec"]
    template = action["task"]["taskTemplate"]
    metadata = template.get("metadata") or {}
    interface = template.get("interface") or {}
    pod = template.get("k8sPod") or {}
    names = {item["key"] for item in (run.get("envs") or {}).get("values") or []}
    queues = {run.get("queue"), action["metadata"]["task"].get("queue")}
    config = template.get("config") or {}
    other = {
        "template": _rest(
            template,
            _TEMPLATE_NOTES | {"type", "metadata", "interface", "config", "k8sPod"},
        ),
        "metadata": _rest(
            metadata,
            _METADATA_NOTES | {"timeout", "timeouts", "retries", "interruptible"},
        ),
        "interface": _rest(interface, {"inputs", "outputs"}),
        "config": _rest(config, {"primary_container_name"}),
        "pod": _rest(pod, {"podSpec", "dataConfig"}),
        "run": _rest(run, _RUN_NOTES | {"queue", "envs", "interruptible"}),
    }
    return {
        "queue": queues.pop() if len(queues) == 1 else None,
        "type": template.get("type"),
        "timeout": metadata.get("timeout"),
        "timeouts": metadata.get("timeouts"),
        "retries": metadata.get("retries") or {},
        "interruptible": bool(
            metadata.get("interruptible") or run.get("interruptible")
        ),
        "inputs": (interface.get("inputs") or {}).get("variables") or [],
        "outputs": (interface.get("outputs") or {}).get("variables") or [],
        "primary": config.get("primary_container_name"),
        "data": _compact(pod.get("dataConfig") or {}),
        # A person, not an application with its own key.
        "submitter": sorted(action["metadata"].get("executedBy") or {}),
        "variables": sorted(names - _CLIENT_VARIABLES),
        "other": _compact(other),
        "pod": _compact(pod.get("podSpec") or {}),
    }


def _time(value: object) -> int | None:
    """Read UTC nanoseconds, which `datetime` would cut to microseconds."""
    found = re.fullmatch(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z",
        value if isinstance(value, str) else "",
    )
    if found is None:
        return None
    try:
        whole = datetime.fromisoformat(f"{found[1]}+00:00")
    except ValueError:
        return None
    return int(whole.timestamp()) * _SECOND + int((found[2] or "").ljust(9, "0"))


def _times(container: Mapping[str, Any]) -> tuple[int | None, int | None]:
    process = container.get("process") or {}
    return _time(process.get("containerStartTime")), _time(
        process.get("containerEndTime")
    )


def _pods(attempt: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    return (attempt.get("logContext") or {}).get("pods") or []


def _in_order(attempt: Mapping[str, Any]) -> bool:
    """The record must show the first container finished before the second began."""
    pods = _pods(attempt)
    if len(pods) != 1:
        return False
    # The service adds its own container beside the first, never the second.
    first = [
        _times(c)
        for c in pods[0].get("initContainers") or []
        if c.get("containerName") == _WRITE
    ]
    second = pods[0].get("containers") or []
    if len(first) != 1 or [c.get("containerName") for c in second] != [_COMPLETE]:
        return False
    ((begun, done),), (started, ended) = first, _times(second[0])
    if begun is None or done is None or started is None or ended is None:
        return False
    return begun <= done <= started <= ended


def _seconds(action: Mapping[str, Any]) -> int | None:
    """Count from submission to the end, with every attempt and the time between.

    Return None if the record contradicts itself.
    """
    status = action.get("status") or {}
    start, end = _time(status.get("startTime")), _time(status.get("endTime"))
    if start is None or end is None or start >= end:
        return None
    steps = []
    for attempt in action.get("attempts") or []:
        steps += [_time(attempt.get("startTime")), _time(attempt.get("endTime"))]
        for pod in _pods(attempt):
            for key in ("initContainers", "containers"):
                for container in pod.get(key) or []:
                    steps += _times(container)
    # Container times are cut to whole seconds.
    if any(t is not None and not start - _SECOND < t < end + _SECOND for t in steps):
        return None
    return -((start - end) // _SECOND)


def _result(record: Mapping[str, Any]) -> bytes | None:
    """Return the stored result only with a complete record of both phases.

    Each attempt has its own pod and empty volume, so the last one must have
    done all the work. It must also be the only one that succeeded.
    """
    action = record["action"]
    attempts = action.get("attempts") or []
    succeeded = [a for a in attempts if a.get("phase") == "ACTION_PHASE_SUCCEEDED"]
    if (
        len(succeeded) != 1
        or succeeded != attempts[-1:]
        or succeeded[0].get("attempt") != (action.get("status") or {}).get("attempts")
        or not _in_order(succeeded[0])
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
        job = self._job(intent)
        name = job.resource.rpartition("/")[2]
        try:
            created = self.runs.create(
                name,
                specification(self.probe),
                timeout=min(COMMAND_SECONDS, until - now),
            )
            # Success can also mean that an older run has this name.
            found = self._observe(job) if created == name else ()
        except Hold:
            raise
        except Exception:  # noqa: BLE001 - suppress provider diagnostics
            raise Hold("unconfirmed Union submission") from None
        if [item.job for item in found] != [job]:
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
        if resource != job.resource or action["id"]["name"] != "a0":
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
        if state == "pending" and (status.get("attempts") or 1) > 1:
            # Waiting to run again. The job as a whole already started.
            state = "running"
        if state in ("succeeded", "failed"):
            self.seconds = _seconds(action)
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
        placed = bool(attempts) and attempts[-1].get("cluster") == (
            self.probe.site.cluster
        )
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
        input_data_dir=spec["data"]["inputPath"],
        output_data_dir=spec["data"]["outputPath"],
        pod_template=flyte.PodTemplate(
            pod_spec=pod, primary_container_name=spec["primary"]
        ),
        retries=flyte.RetryStrategy(count=0),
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
        # Others change what the client sends with the job.
        if any(n.startswith(("FLYTE_", "UNION_", "_F_", "_U_")) for n in os.environ):
            raise Hold("unset every FLYTE_*, UNION_*, _F_* and _U_* variable")
        # The client otherwise sends its error reports to a third party, and
        # prints its log between the results of this tool.
        os.environ["DO_NOT_TRACK"] = os.environ["DISABLE_RICH_LOGGING"] = "1"
        self._config, self._site = config, site
        self._flyte = provider("flyte")
        self._check_sign_in()
        self._remote = provider("flyte.remote")
        self._errors = provider("connectrpc.errors")
        self._codes = provider("connectrpc.code").Code

    def _check_sign_in(self) -> None:
        """Accept only a person's own sign-in over a verified connection."""
        path = Path(self._config)
        if not path.is_absolute() or not path.is_file():
            raise Hold("union_config must be the absolute path of a file")
        found = provider("flyte.config").Config.auto(str(path)).platform
        if (
            not found.endpoint
            or found.auth_mode not in ("Pkce", "DeviceFlow")
            or found.client_credentials_secret
            or found.command
            or found.proxy_command
            or found.insecure
            or found.insecure_skip_verify
        ):
            raise Hold("union_config must use a person's own sign-in over TLS")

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
                interactive_mode=False,
            )
            return str((await context.run.aio(task(spec))).name)

        return self._call(action, timeout)

    def get(self, name: str) -> Mapping[str, Any] | None:
        async def action() -> Mapping[str, Any] | None:
            # A failed sign-in can also answer "not found". Rule that out first.
            if not (await self._remote.User.get.aio()).subject():
                raise Hold("no Union sign-in")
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
