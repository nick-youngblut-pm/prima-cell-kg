"""Batch request, effective configuration and log checks on a fake service."""

import json
import os
import subprocess
import sys
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from prima_cell_kg.checkpoint import (
    Attempt,
    BatchTarget,
    Hold,
    Intent,
    Manifest,
    Work,
    reconcile,
)
from tests.test_batch_handoff import PROBE, PROJECT, REGION
from tests.test_checkpoint import NOTES, RUN
from tools.batch_probe import (
    BatchProbe,
    GoogleJobs,
    GoogleLogs,
    _effective,
    specification,
)

LINE = "prima_cell_kg 3.2.1 sum=55"
FIRST = "prima_cell_kg 3.2.1 checkpoint written"


@dataclass
class Service:
    """Synthetic Batch and log services with server-assigned fields."""

    jobs: dict[str, dict[str, Any]] = field(default_factory=dict)
    output: list[str] = field(default_factory=lambda: [FIRST, LINE])
    created: int = 0
    lose_ack: bool = False
    refuse: bool = False
    error: Exception | None = None

    def create(
        self,
        parent: str,
        job_id: str,
        spec: dict[str, Any],
        *,
        request: str,
        timeout: int,
    ) -> str:
        assert 0 < timeout <= 60 and job_id == f"job-{request.replace('-', '')}"
        name = f"{parent}/jobs/{job_id}"
        assert name not in self.jobs
        if self.refuse:
            raise PermissionError("diagnostic with private metadata")
        self.created += 1
        self.jobs[name] = json.loads(json.dumps(spec)) | {
            "name": name,
            "uid": "uid-1",
            "create_time": "2020-01-01T00:00:00Z",
            "status": {"state": "QUEUED"},
        }
        if self.lose_ack:
            raise TimeoutError("diagnostic with private metadata")
        return name

    def get(self, name: str) -> Mapping[str, Any] | None:
        if self.error is not None:
            raise self.error
        return self.jobs.get(name)

    def lines(self, project: str, uid: str, since: str) -> Iterable[str]:
        assert (project, uid, since) == (PROJECT, "uid-1", "2020-01-01T00:00:00Z")
        return self.output

    def finish(self, state: str = "SUCCEEDED") -> None:
        *_, job = self.jobs.values()
        job["status"]["state"] = state


@dataclass
class Env:
    service: Service = field(default_factory=Service)

    def __post_init__(self) -> None:
        self.backend = BatchProbe(
            PROBE, 42, PROBE.container, 330, self.service, self.service
        )
        work = Work(
            "probe", "batch", PROBE.request_digest, BatchTarget(PROJECT, REGION)
        )
        self.intent = Intent(work, uuid4())
        self.attempt = Attempt(self.intent, self.intent.intended_id)

    def submit(self) -> str:
        return self.backend.submit(Manifest(RUN, NOTES), self.intent, 1, 100)

    @property
    def job(self) -> dict[str, Any]:
        (job,) = self.service.jobs.values()
        return job


@pytest.fixture
def env() -> Env:
    return Env()


def test_submit_and_verify(env: Env) -> None:
    env.backend.ready()
    assert env.submit() == env.intent.intended_id
    pending = reconcile(env.attempt, env.backend)
    assert pending.state == "pending"
    # The accountant reads the snapshot just collected, not the service.
    assert env.backend(pending) == ("pending", None)
    env.service.finish()
    done = reconcile(pending, env.backend)
    assert env.backend(done) == ("succeeded", done.output_digest)
    assert done.output_digest is not None


def test_request_uses_only_the_pinned_image(env: Env) -> None:
    env.submit()
    group = env.job["task_groups"][0]["task_spec"]
    prepare, write, resume = (item["container"] for item in group["runnables"])
    assert prepare["image_uri"] == write["image_uri"] == PROBE.image
    # Both phases run the unchanged image command as the image user.
    assert write == resume
    assert write.keys() == {"image_uri", "volumes", "options"}
    assert write["options"] == "--network=none"
    assert prepare["volumes"] == write["volumes"]
    assert group["max_retry_count"] == 0 and group["max_run_duration"] == "300s"
    policy = env.job["allocation_policy"]
    assert policy["service_account"] == {"email": PROBE.worker}
    (interface,) = policy["network"]["network_interfaces"]
    assert interface == {
        "network": PROBE.network,
        "subnetwork": PROBE.subnetwork,
        "no_external_ip_address": True,
    }


def test_lost_acknowledgement_finds_the_same_job(env: Env) -> None:
    env.service.lose_ack = True
    with pytest.raises(Hold, match="^unconfirmed Batch submission$"):
        env.submit()
    assert reconcile(env.attempt, env.backend).state == "pending"
    assert env.service.created == 1


def test_missing_job_is_a_hold(env: Env) -> None:
    # Nothing was looked up yet, so the accountant has no evidence either.
    cancelled = replace(env.attempt, state="cancelled")
    with pytest.raises(ValueError, match="unverified Batch cancellation"):
        env.backend(cancelled)
    with pytest.raises(Hold, match="missing or ambiguous"):
        reconcile(env.attempt, env.backend)
    with pytest.raises(ValueError, match="no verified execution"):
        env.backend(env.attempt)
    # An exact empty search only agrees with a cancellation in the ledger.
    assert env.backend(cancelled) == ("cancelled", None)
    env.submit()
    env.backend.lookup(env.intent, env.intent.intended_id)
    with pytest.raises(ValueError, match="unverified Batch cancellation"):
        env.backend(cancelled)


def test_service_may_name_the_project_by_number(env: Env) -> None:
    env.submit()
    env.service.finish()
    for project, known in (("42", True), ("43", False)):
        env.job["name"] = env.backend._job(env.intent).resource.replace(
            f"projects/{PROJECT}/", f"projects/{project}/"
        )
        if known:
            assert reconcile(env.attempt, env.backend).state == "succeeded"
            continue
        with pytest.raises(Hold):
            reconcile(env.attempt, env.backend)


def test_owner_cancellation_counts_as_a_failed_run(env: Env) -> None:
    env.submit()
    env.service.finish("CANCELLATION_IN_PROGRESS")
    running = reconcile(env.attempt, env.backend)
    env.service.finish("CANCELLED")
    done = reconcile(running, env.backend)
    assert (running.state, done.state) == ("running", "failed")
    assert env.backend(done) == ("failed", None)


def _set(*path: Any, value: Any) -> Any:
    def change(job: dict[str, Any]) -> None:
        target: Any = job
        for key in path[:-1]:
            target = target[key]
        target[path[-1]] = value

    return change


_TASK = ("task_groups", 0, "task_spec")
_POLICY = ("allocation_policy",)


@pytest.mark.parametrize(
    "change",
    [
        _set("task_groups", 0, "task_count", value=2),
        _set("task_groups", value=[]),
        _set(*_TASK, "runnables", 1, "container", "image_uri", value="other"),
        _set(*_TASK, "runnables", 1, "container", "commands", value=["other"]),
        _set(*_TASK, "runnables", 1, "container", "options", value=""),
        _set(*_TASK, "runnables", 2, "container", "image_uri", value="other"),
        _set(*_TASK, "runnables", 0, "container", "commands", value=["other"]),
        lambda job: job["task_groups"][0]["task_spec"]["runnables"].pop(),
        _set(*_TASK, "runnables", 0, "ignore_exit_status", value=True),
        _set(*_TASK, "environment", value={"variables": {"A": "b"}}),
        _set(*_TASK, "compute_resource", "cpu_milli", value="2000"),
        _set(*_TASK, "max_run_duration", value="600s"),
        _set(*_TASK, "max_retry_count", value=1),
        _set(*_POLICY, "service_account", "email", value="other"),
        _set(*_POLICY, "instances", 0, "policy", "machine_type", value="other"),
        _set(
            *_POLICY,
            "network",
            "network_interfaces",
            0,
            "no_external_ip_address",
            value=False,
        ),
        _set("labels", "attempt", value="other"),
        _set("name", value="other"),
        _set("uid", value=""),
    ],
)
def test_effective_configuration_must_match(env: Env, change: Any) -> None:
    env.submit()
    env.service.finish()
    change(env.job)
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


@pytest.mark.parametrize(
    "output",
    [
        [],
        ["other"],
        [LINE],
        [FIRST],
        [LINE, LINE],
        [FIRST, LINE, LINE],
        [FIRST, FIRST, LINE],
        [FIRST, LINE.replace("55", "54")],
    ],
)
def test_success_needs_the_logged_result(env: Env, output: list[str]) -> None:
    env.submit()
    env.service.finish()
    env.service.output = output
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_log_entries_may_arrive_out_of_order(env: Env) -> None:
    env.submit()
    env.service.finish()
    env.service.output = [LINE, "other", FIRST]
    assert reconcile(env.attempt, env.backend).state == "succeeded"


def test_both_phases_on_one_volume(tmp_path: Path, env: Env) -> None:
    """Run the three commands in the order and form that the job uses."""
    volume = tmp_path / "work"
    volume.mkdir()
    spec = specification(PROBE, env.backend._job(env.intent))
    prepare = spec["task_groups"][0]["task_spec"]["runnables"][0]["container"]
    *flags, command = prepare["commands"]
    assert flags == ["-I", "-B", "-c"] and "65532" in command
    user = f"{os.getuid()}, {os.getgid()}"
    command = command.replace("/work", str(volume)).replace("65532, 65532", user)

    def run(code: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-B", "-c", code],
            check=False,
            cwd=Path(__file__).resolve().parents[1],
            capture_output=True,
            text=True,
        )

    phase = (
        "from pathlib import Path; from containers.probe import probe; "
        f"print('prima_cell_kg', '3.2.1', probe(Path({str(volume)!r})))"
    )
    volume.chmod(0o755)
    assert run(command).returncode == 0
    assert volume.stat().st_mode & 0o777 == 0o700
    lines = [run(phase).stdout.strip(), run(phase).stdout.strip()]
    assert lines == [FIRST, LINE]
    # A volume that is not fresh stops the job before either phase.
    assert run(command).returncode != 0


@pytest.mark.parametrize("state", ["DELETION_IN_PROGRESS", "OTHER"])
def test_unexpected_states_are_unknown(env: Env, state: str) -> None:
    env.submit()
    env.service.finish(state)
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


def test_provider_problems_stop_without_details(env: Env) -> None:
    env.service.error = RuntimeError("diagnostic with private metadata")
    with pytest.raises(Hold, match="^Batch API unavailable or denied$"):
        env.backend.ready()
    with pytest.raises(Hold, match="^Batch inspection unavailable$"):
        env.backend.lookup(env.intent, env.intent.intended_id)
    # The Google adapter explains a disabled service. Keep that message.
    env.service.error = Hold("Batch API is not enabled")
    with pytest.raises(Hold, match="not enabled"):
        env.backend.ready()


def test_other_request_is_refused(env: Env) -> None:
    other = replace(env.intent, work=replace(env.intent.work, request_digest="0" * 64))
    with pytest.raises(Hold, match="outside"):
        env.backend.submit(Manifest(RUN, NOTES), other, 1, 100)
    assert not env.service.created


def test_official_client_round_trip(env: Env) -> None:
    """Runs only with the compute extra installed."""
    api = pytest.importorskip("google.cloud.batch_v1")
    errors = pytest.importorskip("google.api_core.exceptions")
    credentials = pytest.importorskip("google.auth.credentials")
    spec = specification(PROBE, env.backend._job(env.intent))
    parsed = api.Job.from_json(json.dumps(spec))
    returned = api.Job.to_dict(parsed, use_integers_for_enums=False)
    assert _effective(returned) == _effective(deepcopy(spec))

    class Client:
        error: Exception = errors.NotFound("absent")

        def get_job(self, **_: Any) -> Any:
            raise self.error

    google = object.__new__(GoogleJobs)
    google._api, google._errors, google._client = api, errors, Client()
    assert google.get("missing") is None
    info = pytest.importorskip("google.rpc.error_details_pb2").ErrorInfo(
        reason="SERVICE_DISABLED"
    )
    google._client.error = errors.PermissionDenied("private", error_info=info)
    with pytest.raises(Hold, match="not enabled"):
        google.get("missing")
    google._client.error = errors.PermissionDenied("private")
    with pytest.raises(errors.PermissionDenied):
        google.get("missing")
    # The adapter's own construction, without any request.
    adapter = GoogleJobs(credentials.AnonymousCredentials())
    assert adapter._client.api_endpoint == "batch.googleapis.com"


def test_official_create_request(env: Env) -> None:
    """The one request that spends money, as the official client receives it."""
    api = pytest.importorskip("google.cloud.batch_v1")
    errors = pytest.importorskip("google.api_core.exceptions")
    calls: list[tuple[Any, dict[str, Any]]] = []

    class Client:
        def create_job(self, request: Any, **options: Any) -> Any:
            calls.append((request, options))
            return SimpleNamespace(name=f"{request.parent}/jobs/{request.job_id}")

    google = object.__new__(GoogleJobs)
    google._api, google._errors, google._client = api, errors, Client()
    env.backend.jobs = google
    job = env.backend._job(env.intent)
    assert env.submit() == env.intent.intended_id
    ((request, options),) = calls
    assert type(request) is api.CreateJobRequest
    assert request.parent == f"projects/{PROJECT}/locations/{REGION}"
    assert request.job_id == f"job-{env.intent.attempt_id.hex}"
    assert request.request_id == str(env.intent.attempt_id)
    # None turns off the client's own retries. The task has none either.
    assert options == {"retry": None, "timeout": 60}
    sent = api.Job.to_dict(request.job, use_integers_for_enums=False)
    assert _effective(sent) == _effective(specification(PROBE, job))
    assert sent["labels"] == {"attempt": env.intent.attempt_id.hex}
    assert sent["task_groups"][0]["task_spec"]["max_retry_count"] == 0
    # A lease that ends sooner shortens the request.
    env.backend.submit(Manifest(RUN, NOTES), env.intent, 90, 100)
    assert calls[-1][1]["timeout"] == 10


def test_log_filter_reads_one_job_only() -> None:
    calls: list[dict[str, Any]] = []

    class Client:
        def list_entries(self, **options: Any) -> list[Any]:
            calls.append(options)
            return [
                SimpleNamespace(payload=f"first\n{LINE}"),
                SimpleNamespace(payload={"other": 1}),
            ]

    google = object.__new__(GoogleLogs)
    google._client = Client()
    since = "2020-01-01T00:00:00Z"
    assert list(google.lines(PROJECT, "uid-1", since)) == ["first", LINE]
    assert calls == [
        {
            "resource_names": [f"projects/{PROJECT}"],
            "filter_": f'logName="projects/{PROJECT}/logs/batch_task_logs"'
            f' AND labels.job_uid="uid-1" AND timestamp>="{since}"',
        }
    ]
