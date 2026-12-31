"""Batch request, effective configuration and log checks on a fake service."""

import json
from collections.abc import Iterable, Mapping
from copy import deepcopy
from dataclasses import dataclass, field, replace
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
from tests.test_batch_handoff import PROBE, PROJECT, REGION, SLURM
from tests.test_checkpoint import NOTES, RUN
from tools.batch_probe import BatchProbe, GoogleJobs, _effective, specification

LINE = "prima_cell_kg 3.2.1 sum=55"


@dataclass
class Service:
    """Synthetic Batch and log services with server-assigned fields."""

    jobs: dict[str, dict[str, Any]] = field(default_factory=dict)
    output: list[str] = field(default_factory=lambda: [LINE])
    created: int = 0
    lose_ack: bool = False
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
        (job,) = self.jobs.values()
        job["status"]["state"] = state


@dataclass
class Env:
    service: Service = field(default_factory=Service)

    def __post_init__(self) -> None:
        self.backend = BatchProbe(
            PROBE, PROBE.container, 330, SLURM, self.service, self.service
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
    seed, main = (item["container"] for item in group["runnables"])
    assert seed["image_uri"] == main["image_uri"] == PROBE.image
    assert main.keys() == {"image_uri", "volumes", "options"}
    assert "--network=none" in main["options"]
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
    with pytest.raises(Hold, match="unverified"):
        reconcile(env.attempt, env.backend)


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
    "output", [[], ["other"], [LINE, LINE], [LINE.replace("55", "54")]]
)
def test_success_needs_the_logged_result(env: Env, output: list[str]) -> None:
    env.submit()
    env.service.finish()
    env.service.output = output
    with pytest.raises(Hold):
        reconcile(env.attempt, env.backend)


@pytest.mark.parametrize("state", ["CANCELLED", "DELETION_IN_PROGRESS", "OTHER"])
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
    assert api.BatchServiceClient(
        credentials=credentials.AnonymousCredentials(),
        client_options={"quota_project_id": PROJECT},
    )
