"""Union request, recorded configuration and result checks on a fake service."""

import asyncio
import json
import os
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import UUID, uuid4

import pytest

from containers.probe import probe as run_probe
from containers.probe import report
from prima_cell_kg.checkpoint import (
    Attempt,
    BatchTarget,
    Hold,
    Intent,
    Manifest,
    Work,
    reconcile,
    run_name,
)
from tests.test_batch_handoff import PROBE, PROJECT, REGION, SITE
from tests.test_checkpoint import NOTES, RUN
from tools.batch_handoff import Site
from tools.union_probe import (
    FlyteRuns,
    UnionProbe,
    _effective,
    specification,
    task,
)


def _process(start: int, end: int) -> dict[str, str]:
    return {
        "containerStartTime": f"2020-01-01T00:00:{start:02}Z",
        "containerEndTime": f"2020-01-01T00:00:{end:02}Z",
    }


def record(name: str, spec: Mapping[str, Any], site: Site = SITE) -> dict[str, Any]:
    """Shape of one real run record, with the fields that the service adds."""
    spec = json.loads(json.dumps(spec))
    (main,) = spec["pod"]["containers"]
    main |= {"command": [], "args": [], "env": []}
    return {
        "action": {
            "id": {
                "run": {
                    "org": site.org,
                    "project": site.project,
                    "domain": site.domain,
                    "name": name,
                },
                "name": "a0",
            },
            "metadata": {
                "executedBy": {"user": {"id": {"subject": "test-operator"}}},
                "task": {"queue": spec["queue"]},
            },
            "status": {
                "phase": "ACTION_PHASE_QUEUED",
                "startTime": "2020-01-01T00:00:00.25Z",
                "attempts": 1,
            },
            "task": {
                "taskTemplate": {
                    "id": {"name": "recovery-probe", "version": name},
                    "type": spec["type"],
                    "metadata": {
                        "runtime": {"type": "FLYTE_SDK", "version": "1"},
                        "discoveryVersion": "1",
                        "generatesDeck": False,
                        "timeout": spec["timeout"],
                        "retries": spec["retries"],
                        "interruptible": False,
                        "timeouts": spec["timeouts"],
                    },
                    "interface": {
                        "inputs": {},
                        "outputs": {"variables": spec["outputs"]},
                    },
                    "config": {
                        "primary_container_name": spec["primary"],
                        "input_order": "",
                    },
                    "k8sPod": {
                        "metadata": {},
                        "podSpec": spec["pod"],
                        "dataConfig": spec["data"],
                    },
                }
            },
        },
        "spec": {
            "queue": spec["queue"],
            "interruptible": False,
            "envs": {"values": [{"key": "LOG_LEVEL", "value": "30"}]},
            "labels": {},
            "rawDataStorage": {"rawDataPrefix": "x"},
            "cacheConfig": {"cacheLookupScope": "CACHE_LOOKUP_SCOPE_GLOBAL"},
            "runStartTime": "2020-01-01T00:00:00Z",
            "maxActionConcurrency": 1000,
            "clusterPool": "x",
            "taskSpecSource": "TASK_SPEC_SOURCE_EPHEMERAL",
            "defaultSettings": {"taskResourceDefaults": {}},
        },
        "outputs": {},
    }


@dataclass
class Service:
    """Synthetic job service. A repeated name returns the first run."""

    site: Site = SITE
    runs: dict[str, dict[str, Any]] = field(default_factory=dict)
    created: int = 0
    lose_ack: bool = False
    refuse: bool = False
    timeout: int = 0
    error: Exception | None = None

    def create(self, name: str, spec: Mapping[str, Any], *, timeout: int) -> str:
        assert 0 < timeout <= 60 and len(name) <= 30
        self.timeout = timeout
        if self.refuse:
            raise PermissionError("diagnostic with private metadata")
        if name not in self.runs:
            self.created += 1
            self.runs[name] = record(name, spec, self.site)
        if self.lose_ack:
            raise TimeoutError("diagnostic with private metadata")
        return name

    def get(self, name: str) -> Mapping[str, Any] | None:
        if self.error is not None:
            raise self.error
        return self.runs.get(name)

    def finish(self, phase: str = "SUCCEEDED", seconds: int = 20) -> None:
        """Place the newest run on its cluster and end it."""
        *_, run = self.runs.values()
        action = run["action"]
        action["status"] |= {
            "phase": f"ACTION_PHASE_{phase}",
            "endTime": f"2020-01-01T00:{seconds // 60:02}:{seconds % 60:02}Z",
        }
        main = {"containerName": "complete", "process": _process(9, 9)}
        action["attempts"] = [
            {
                "attempt": 1,
                "phase": f"ACTION_PHASE_{phase}",
                "startTime": "2020-01-01T00:00:00.5Z",
                "endTime": action["status"]["endTime"],
                "cluster": self.site.cluster,
                "logContext": {
                    "pods": [
                        {
                            "containers": [main],
                            "initContainers": [
                                # The service's own container overlaps both phases.
                                {
                                    "containerName": "uploader",
                                    "process": _process(1, 12),
                                },
                                {"containerName": "write", "process": _process(5, 6)},
                            ],
                        }
                    ]
                },
            }
        ]
        if seconds < 12:
            # Stopped before its containers started.
            action["attempts"][0]["logContext"] = {}
        if phase == "SUCCEEDED":
            run["outputs"] = {"result": "sum=55"}


@dataclass
class Env:
    service: Service = field(default_factory=Service)

    def __post_init__(self) -> None:
        self.backend = UnionProbe(PROBE, PROBE.container, 330, self.service)
        work = Work(
            "probe", "batch", PROBE.request_digest, BatchTarget(PROJECT, REGION)
        )
        self.intent = Intent(work, uuid4())
        self.attempt = Attempt(self.intent, self.intent.intended_id)

    def submit(self) -> str:
        return self.backend.submit(Manifest(RUN, NOTES), self.intent, 1, 100)

    @property
    def run(self) -> dict[str, Any]:
        (run,) = self.service.runs.values()
        return run


@pytest.fixture
def env() -> Env:
    return Env()


def test_run_name_keeps_the_whole_attempt_id() -> None:
    assert run_name(UUID(int=0)) == "job-" + "a" * 26
    assert run_name(UUID(int=2**128 - 1)) == "job-" + "7" * 25 + "4"
    # Neighbours differ only in the last bit.
    assert run_name(UUID(int=1)) != run_name(UUID(int=0))


def test_submit_and_verify(env: Env) -> None:
    env.backend.ready()
    assert env.submit() == env.intent.intended_id
    pending = reconcile(env.attempt, env.backend)
    assert pending.state == "pending"
    # The accountant reads the snapshot just collected, not the service.
    assert env.backend(pending) == ("pending", None)
    with pytest.raises(Hold, match="no final"):
        env.backend.receipt(pending)
    env.service.finish()
    done = reconcile(pending, env.backend)
    assert env.backend(done) == ("succeeded", done.output_digest)
    assert done.output_digest is not None
    # 19.75 recorded seconds round up.
    assert env.backend.receipt(done).seconds == 20


def test_request_is_narrow() -> None:
    spec = specification(PROBE)
    pod = spec["pod"]
    (write,), (complete,) = pod["initContainers"], pod["containers"]
    # Both phases run the unchanged command of the pinned image. Only the first
    # insists on an empty volume.
    assert write.pop("name") == "write" and complete.pop("name") == "complete"
    assert write.pop("env") == [{"name": "PROBE_FIRST", "value": "1"}]
    assert write == complete and not {"command", "args", "env"} & write.keys()
    assert write["image"] == PROBE.image
    assert pod["automountServiceAccountToken"] is False
    assert pod["securityContext"]["runAsNonRoot"] is True
    assert (spec["queue"], spec["retries"]) == (SITE.queue, {})
    assert spec["timeouts"]["deadline"] == "300s"


def test_lost_acknowledgement_finds_the_same_run(env: Env) -> None:
    env.service.lose_ack = True
    with pytest.raises(Hold, match="^unconfirmed Union submission$"):
        env.submit()
    assert reconcile(env.attempt, env.backend).state == "pending"
    assert env.service.created == 1


def test_an_accepted_name_does_not_prove_the_request(env: Env) -> None:
    """Union answers success for a taken name and keeps the older request."""
    other = specification(replace(PROBE, image=PROBE.image.replace("a" * 64, "b" * 64)))
    name = env.intent.intended_id
    assert name is not None
    env.service.create(name, other, timeout=1)
    with pytest.raises(Hold, match="unexpected Union run"):
        env.submit()
    assert env.service.created == 1
    env.service.finish()
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_submission_must_be_readable(env: Env, monkeypatch: pytest.MonkeyPatch) -> None:
    """An accepted request without a record stays unconfirmed until inspected."""
    monkeypatch.setattr(env.service, "get", lambda name: None)
    with pytest.raises(Hold, match="unexpected Union run"):
        env.submit()
    monkeypatch.undo()
    assert reconcile(env.attempt, env.backend).state == "pending"


def test_submission_gives_up_before_the_lease_ends(env: Env) -> None:
    env.backend.submit(Manifest(RUN, NOTES), env.intent, 90, 100)
    assert env.service.timeout == 10


def test_missing_run_is_a_hold(env: Env) -> None:
    # Nothing was looked up yet, so the accountant has no evidence either.
    cancelled = replace(env.attempt, state="cancelled")
    with pytest.raises(ValueError, match="unverified cancellation"):
        env.backend(cancelled)
    with pytest.raises(Hold, match="missing or ambiguous"):
        reconcile(env.attempt, env.backend)
    with pytest.raises(ValueError, match="no verified execution"):
        env.backend(env.attempt)
    # An exact empty search only agrees with a cancellation in the ledger.
    assert env.backend(cancelled) == ("cancelled", None)
    env.submit()
    env.backend.lookup(env.intent, env.intent.intended_id)
    with pytest.raises(ValueError, match="unverified cancellation"):
        env.backend(cancelled)


@pytest.mark.parametrize("phase", ["ABORTED", "TIMED_OUT", "FAILED"])
def test_a_stopped_run_still_costs_its_time(env: Env, phase: str) -> None:
    env.submit()
    env.run["action"]["status"]["phase"] = "ACTION_PHASE_INITIALIZING"
    running = reconcile(env.attempt, env.backend)
    env.service.finish(phase, 61)
    done = reconcile(running, env.backend)
    assert (running.state, done.state) == ("running", "failed")
    assert env.backend(done) == ("failed", None)
    assert env.backend.receipt(done).seconds == 61


def _set(*path: Any, value: Any) -> Any:
    def change(run: dict[str, Any]) -> None:
        target: Any = run
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value

    return change


_ID = ("action", "id", "run")
_TEMPLATE = ("action", "task", "taskTemplate")
_POD = (*_TEMPLATE, "k8sPod", "podSpec")
_WRITE = (*_POD, "initContainers", 0)
_MAIN = (*_POD, "containers", 0)
_ATTEMPT = ("action", "attempts", 0)
_PODS = (*_ATTEMPT, "logContext", "pods")
_ACCOUNT = {"runAs": {"k8sServiceAccount": "other"}}


@pytest.mark.parametrize(
    "change",
    [
        *(_set(*_ID, key, value="other") for key in ("org", "project", "domain")),
        _set(*_ID, "name", value="job-other"),
        _set("action", "id", "name", value="a1"),
        _set("action", "metadata", "executedBy", value={"application": {}}),
        _set("action", "metadata", "executedBy", value={}),
        _set("spec", "queue", value="other"),
        _set("action", "metadata", "task", "queue", value="other"),
        _set("spec", "interruptible", value=True),
        _set("spec", "securityContext", value=_ACCOUNT),
        _set("spec", "envs", "values", value=[{"key": "PYTHONPATH", "value": "/x"}]),
        _set(*_TEMPLATE, "securityContext", value=_ACCOUNT),
        _set(*_TEMPLATE, "type", value="python"),
        _set(*_TEMPLATE, "metadata", "retries", value={"retries": 1}),
        _set(*_TEMPLATE, "metadata", "retries", value={"onSystemError": {}}),
        # Settings that the request never uses.
        _set(*_TEMPLATE, "metadata", "podTemplateName", value="other"),
        _set(*_TEMPLATE, "metadata", "discoverable", value=True),
        _set(*_TEMPLATE, "extendedResources", value={"sharedMemory": {"x": 1}}),
        _set(*_TEMPLATE, "container", value={"image": "other"}),
        _set(*_TEMPLATE, "config", "other", value="x"),
        _set(*_TEMPLATE, "k8sPod", "primaryContainerName", value="write"),
        _set(*_TEMPLATE, "k8sPod", "metadata", value={"annotations": {"a": "b"}}),
        _set("spec", "annotations", value={"a": "b"}),
        _set("spec", "labels", value={"a": "b"}),
        _set("spec", "k8sMetadata", value={"namespace": "other"}),
        _set("spec", "defaultSettings", value={"podTemplateName": "other"}),
        _set(*_TEMPLATE, "metadata", "timeout", value="600s"),
        _set(*_TEMPLATE, "metadata", "timeouts", value={"deadline": "600s"}),
        _set(*_TEMPLATE, "interface", "outputs", value={}),
        _set(*_TEMPLATE, "config", "primary_container_name", value="write"),
        _set(*_TEMPLATE, "k8sPod", "dataConfig", "outputPath", value="/work"),
        _set(*_TEMPLATE, "k8sPod", "dataConfig", "inputPath", value="/work"),
        _set(*_WRITE, "image", value="other"),
        _set(*_WRITE, "command", value=["other"]),
        _set(*_MAIN, "image", value="other"),
        _set(*_MAIN, "args", value=["other"]),
        _set(*_MAIN, "env", value=[{"name": "A", "value": "b"}]),
        _set(*_MAIN, "resources", "limits", "cpu", value="2"),
        _set(*_MAIN, "securityContext", "privileged", value=True),
        _set(*_POD, "initContainers", value=[]),
        _set(*_POD, "serviceAccountName", value="other"),
        _set(*_POD, "hostNetwork", value=True),
        _set(*_POD, "volumes", value=[{"name": "work", "hostPath": {}}]),
        _set(*_ATTEMPT, "cluster", value="other"),
        # A result that another execution may have made.
        _set("action", "status", "attempts", value=2),
        _set(*_ATTEMPT, "attempt", value=2),
        _set(*_ATTEMPT, "phase", value="ACTION_PHASE_FAILED"),
        # A result without the record of where or how it was made.
        _set(*_ATTEMPT, "cluster", value=""),
        _set("action", "attempts", value=[]),
        _set(*_PODS, value=[]),
        _set(*_PODS, 0, "initContainers", value=[]),
        _set(*_PODS, 0, "containers", value=[]),
        _set(*_PODS, 0, "containers", value=[{}, {"containerName": "complete"}]),
        _set(*_PODS, 0, "initContainers", 1, "process", value=_process(5, 10)),
        _set(*_PODS, 0, "initContainers", 1, "process", value={}),
        _set("outputs", value={}),
        _set("outputs", value={"result": "sum=54"}),
        _set("outputs", value={"result": "sum=55", "more": ""}),
    ],
)
def test_recorded_configuration_must_match(env: Env, change: Any) -> None:
    env.submit()
    env.service.finish()
    assert reconcile(env.attempt, env.backend).state == "succeeded"
    change(env.run)
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def _retried(env: Env) -> list[dict[str, Any]]:
    """End the run with a lost first attempt and a successful second one."""
    env.service.finish()
    action = env.run["action"]
    last = action["attempts"][0] | {"attempt": 2, "startTime": "2020-01-01T00:00:04Z"}
    lost = {
        "attempt": 1,
        "phase": "ACTION_PHASE_FAILED",
        "startTime": "2020-01-01T00:00:00.5Z",
        "endTime": "2020-01-01T00:00:03Z",
        "cluster": SITE.cluster,
    }
    action["attempts"], action["status"]["attempts"] = [lost, last], 2
    return [lost, last]


def test_platform_retry_recovers_the_same_job(env: Env) -> None:
    env.submit()
    status = env.run["action"]["status"]
    status["phase"] = "ACTION_PHASE_RUNNING"
    running = reconcile(env.attempt, env.backend)
    # A real run returns to the queue between two attempts.
    for phase in ("QUEUED", "WAITING_FOR_RESOURCES", "INITIALIZING", "RUNNING"):
        status |= {"phase": f"ACTION_PHASE_{phase}", "attempts": 2}
        running = reconcile(running, env.backend)
        assert running.state == "running"
    _retried(env)
    done = reconcile(running, env.backend)
    assert env.backend(done) == ("succeeded", done.output_digest)
    assert env.service.created == 1
    # One charge covers both attempts and the time between them.
    assert env.backend.receipt(done).seconds == 20


def test_a_lost_attempt_may_lack_its_cluster(env: Env) -> None:
    env.submit()
    _retried(env)[0]["cluster"] = ""
    assert reconcile(env.attempt, env.backend).state == "succeeded"


@pytest.mark.parametrize(
    ("index", "change"),
    [
        (0, {"phase": "ACTION_PHASE_SUCCEEDED"}),  # two results
        (0, {"cluster": "other"}),
        (1, {"cluster": ""}),
        (1, {"attempt": 1}),
        (1, {"attempt": 3}),
        (1, {"phase": "ACTION_PHASE_FAILED"}),
        (1, {"logContext": {}}),
    ],
)
def test_retry_with_unclear_record_holds(
    env: Env, index: int, change: dict[str, Any]
) -> None:
    env.submit()
    _retried(env)[index].update(change)
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_successful_attempt_must_be_the_last(env: Env) -> None:
    env.submit()
    _retried(env)
    env.run["action"]["attempts"].reverse()
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_lost_attempts_without_success_still_cost_their_time(env: Env) -> None:
    env.submit()
    _retried(env)[1]["phase"] = "ACTION_PHASE_FAILED"
    env.run["action"]["status"]["phase"] = "ACTION_PHASE_FAILED"
    done = reconcile(env.attempt, env.backend)
    assert done.state == "failed" and env.backend.receipt(done).seconds == 20


@pytest.mark.parametrize(
    ("end", "seconds"),
    [
        ("2020-01-01T00:00:20.25Z", 20),
        # One nanosecond more starts another second.
        ("2020-01-01T00:00:20.250000001Z", 21),
        ("2020-01-01T00:00:20.249999999Z", 20),
    ],
)
def test_every_started_second_is_charged(env: Env, end: str, seconds: int) -> None:
    env.submit()
    env.service.finish()
    env.run["action"]["status"]["endTime"] = end
    done = reconcile(env.attempt, env.backend)
    assert env.backend.receipt(done).seconds == seconds


def test_run_stopped_in_the_queue_has_no_attempts(env: Env) -> None:
    env.submit()
    env.service.finish("ABORTED", 5)
    env.run["action"]["attempts"] = []
    done = reconcile(env.attempt, env.backend)
    assert done.state == "failed" and env.backend.receipt(done).seconds == 5


@pytest.mark.parametrize(
    "end",
    [
        None,
        "",
        "other",
        "2020-02-31T00:00:00Z",
        "2020-01-01T00:00:20",  # no time zone
        "2019-01-01T00:00:00Z",
        "2020-01-01T00:00:00.25Z",  # no time at all
        "2020-01-01T00:00:05Z",  # before its containers ended
    ],
)
def test_no_receipt_without_final_times(env: Env, end: str | None) -> None:
    env.submit()
    env.service.finish()
    done = reconcile(env.attempt, env.backend)
    env.run["action"]["status"]["endTime"] = end
    with pytest.raises(Hold, match="no final"):
        env.backend.receipt(done)


@pytest.mark.parametrize("phase", ["PAUSED", "RECOVERED", "UNSPECIFIED", "OTHER"])
def test_unexpected_phases_are_unknown(env: Env, phase: str) -> None:
    env.submit()
    env.service.finish(phase)
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_provider_problems_stop_without_details(env: Env) -> None:
    env.service.error = RuntimeError("diagnostic with private metadata")
    with pytest.raises(Hold, match="^Union unavailable or denied$"):
        env.backend.ready()
    with pytest.raises(Hold, match="^Union inspection unavailable$"):
        env.backend.lookup(env.intent, env.intent.intended_id)


def test_other_request_is_refused(env: Env) -> None:
    other = replace(env.intent, work=replace(env.intent.work, request_digest="0" * 64))
    with pytest.raises(Hold, match="outside"):
        env.backend.submit(Manifest(RUN, NOTES), other, 1, 100)
    assert not env.service.created


def test_both_phases_on_one_volume(tmp_path: Path) -> None:
    work, outputs = tmp_path / "work", tmp_path / "outputs"
    work.mkdir()
    first = run_probe(work)
    # The first container has no output directory. Nothing is reported.
    report(first, outputs)
    assert first == "checkpoint written" and not outputs.exists()
    outputs.mkdir()
    report(first, outputs)
    assert not list(outputs.iterdir())
    report(run_probe(work), outputs)
    assert (outputs / "result").read_text() == "sum=55"


def test_first_phase_refuses_a_used_volume(tmp_path: Path) -> None:
    """A repeated first container must not complete its own checkpoint."""
    assert run_probe(tmp_path, first=True) == "checkpoint written"
    with pytest.raises(ValueError, match="not empty"):
        run_probe(tmp_path, first=True)
    assert run_probe(tmp_path) == "sum=55"


# The client's own warnings print local paths, which the CI output scan refuses.
@pytest.mark.filterwarnings("ignore:Support for class-based:DeprecationWarning")
def test_official_client_sends_the_exact_request(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serialize with the real client. Runs only with the compute extra."""
    pytest.importorskip("flyte")
    to_dict = pytest.importorskip("google.protobuf.json_format").MessageToDict
    from flyte._internal.runtime.task_serde import translate_task_to_wire
    from flyte.models import SerializationContext

    spec = specification(PROBE)
    context = SerializationContext(
        version="v1", project=SITE.project, domain=SITE.domain, org=SITE.org
    )
    wire = to_dict(translate_task_to_wire(task(spec), context))
    name = env.submit()
    sent = deepcopy(env.service.runs[name])
    sent["action"]["task"] = {"taskTemplate": wire["taskTemplate"]}
    assert _effective(sent) == spec


_SIGN_IN = "admin:\n  endpoint: dns:///example.invalid\n  authType: DeviceFlow\n"


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    pytest.importorskip("flyte")
    for name in list(os.environ):
        if name.startswith(("FLYTE_", "UNION_", "_F_", "_U_")):
            monkeypatch.delenv(name)
    for name in ("DO_NOT_TRACK", "DISABLE_RICH_LOGGING"):
        monkeypatch.setenv(name, "0")
    path = tmp_path / "config.yaml"
    path.write_text(_SIGN_IN)
    return path


def test_client_cannot_be_redirected(
    config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    FlyteRuns(str(config), SITE)
    assert os.environ["DO_NOT_TRACK"] == os.environ["DISABLE_RICH_LOGGING"] == "1"
    for name in ("FLYTE_API_KEY", "UNION_API_KEY", "_F_USE_RUST_CONTROLLER"):
        with monkeypatch.context() as changed:
            changed.setenv(name, "x")
            with pytest.raises(Hold, match="unset every"):
                FlyteRuns(str(config), SITE)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("endpoint", ""),
        ("authType", "ClientSecret"),
        ("authType", "ExternalCommand"),
        ("clientSecretEnvVar", "TEST_VALUE"),
        ("command", "[other]"),
        ("proxyCommand", "[other]"),
        ("insecure", "true"),
        ("insecureSkipVerify", "true"),
    ],
)
def test_only_a_person_may_sign_in(
    config: Path, monkeypatch: pytest.MonkeyPatch, key: str, value: str
) -> None:
    monkeypatch.setenv("TEST_VALUE", "x")
    kept = [x for x in _SIGN_IN.splitlines() if not x.startswith(f"  {key}:")]
    config.write_text("\n".join([*kept, f"  {key}: {value}"]))
    with pytest.raises(Hold, match="own sign-in"):
        FlyteRuns(str(config), SITE)


def test_sign_in_file_is_named_exactly(config: Path) -> None:
    for path in ("config.yaml", str(config.parent / "other.yaml")):
        with pytest.raises(Hold, match="absolute path"):
            FlyteRuns(path, SITE)


def _client(monkeypatch: pytest.MonkeyPatch, **remote: Any) -> FlyteRuns:
    """The adapter with a stand-in for the signed-in client."""
    connect = pytest.importorskip("connectrpc.errors")
    codes = pytest.importorskip("connectrpc.code")
    runs = object.__new__(FlyteRuns)
    calls: list[dict[str, Any]] = []

    async def init(path: str, **options: Any) -> None:
        calls.append({"path": path} | options)

    runs._config, runs._site = "config", SITE
    runs._flyte = SimpleNamespace(init_from_config=SimpleNamespace(aio=init), **remote)
    user = _getter(SimpleNamespace(subject=lambda: "test-operator"))
    runs._remote = SimpleNamespace(**{"User": user} | remote)
    runs._errors, runs._codes = connect, codes.Code
    monkeypatch.setattr(runs, "calls", calls, raising=False)
    return runs


def _getter(answer: Any) -> Any:
    async def get(*_: Any, **__: Any) -> Any:
        if isinstance(answer, Exception):
            raise answer
        return answer

    return SimpleNamespace(get=SimpleNamespace(aio=get))


def test_only_a_denied_run_is_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    errors = pytest.importorskip("connectrpc.errors")
    code = pytest.importorskip("connectrpc.code").Code
    missing = errors.ConnectError(code.NOT_FOUND, "private")
    absent = _client(monkeypatch, RunDetails=_getter(missing))
    assert absent.get("job-x") is None
    assert absent.calls == [  # type: ignore[attr-defined]
        {
            "path": "config",
            "org": SITE.org,
            "project": SITE.project,
            "domain": SITE.domain,
            "sync_local_sys_paths": False,
        }
    ]
    denied = errors.ConnectError(code.PERMISSION_DENIED, "private")
    with pytest.raises(errors.ConnectError):
        _client(monkeypatch, RunDetails=_getter(denied)).get("job-x")
    # The same answer from a failed sign-in says nothing about the run.
    nobody = _getter(SimpleNamespace(subject=lambda: ""))
    for user, problem in ((_getter(missing), errors.ConnectError), (nobody, Hold)):
        with pytest.raises(problem):
            _client(monkeypatch, User=user, RunDetails=_getter(missing)).get("job-x")
    # The run exists, but its details are not there yet.
    early = _client(
        monkeypatch, RunDetails=_getter(object()), ActionDetails=_getter(missing)
    )
    with pytest.raises(errors.ConnectError):
        early.get("job-x")


def test_submission_names_the_run_and_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    """The one request that uses compute, as the official client receives it."""
    sent: list[dict[str, Any]] = []

    async def run(item: Any) -> Any:
        sent[-1]["task"] = item
        return SimpleNamespace(name=sent[-1]["name"])

    def context(**options: Any) -> Any:
        sent.append(options)
        return SimpleNamespace(run=SimpleNamespace(aio=run))

    monkeypatch.setattr("tools.union_probe.task", lambda spec: spec["type"])
    runs = _client(monkeypatch, with_runcontext=context)
    assert runs.create("job-x", specification(PROBE), timeout=5) == "job-x"
    assert sent == [
        {
            "mode": "remote",
            "name": "job-x",
            "queue": SITE.queue,
            "version": "job-x",
            "copy_style": "none",
            "interruptible": False,
            "interactive_mode": False,
            "task": "raw-container",
        }
    ]


def test_result_is_read_only_after_success(monkeypatch: pytest.MonkeyPatch) -> None:
    phases = pytest.importorskip("flyte.models").ActionPhase
    literals = pytest.importorskip("flyteidl2.core.literals_pb2")
    text = literals.Literal(
        scalar=literals.Scalar(primitive=literals.Primitive(string_value="sum=55"))
    )

    async def outputs() -> Any:
        return {"result": text}

    def details(phase: Any, done: bool) -> Any:
        return _getter(
            SimpleNamespace(
                done=lambda: done,
                phase=phase,
                output_literals=SimpleNamespace(aio=outputs),
                to_json=lambda: '{"id": "x"}',
            )
        )

    run = _getter(SimpleNamespace(to_json=lambda: '{"runSpec": {"queue": "q"}}'))
    for phase, done, expected in (
        (phases.RUNNING, False, {}),
        (phases.FAILED, True, {}),
        (phases.SUCCEEDED, True, {"result": "sum=55"}),
    ):
        found = details(phase, done)
        runs = _client(monkeypatch, RunDetails=run, ActionDetails=found)
        assert runs.get("job-x") == {
            "action": {"id": "x"},
            "spec": {"queue": "q"},
            "outputs": expected,
        }


def test_a_silent_service_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    async def wait() -> None:
        await asyncio.sleep(60)

    with pytest.raises(TimeoutError):
        _client(monkeypatch)._call(wait, 0)
