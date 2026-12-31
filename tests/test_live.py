"""Operator command contract without a database or provider."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

import msgspec
import psycopg
import pytest

from prima_cell_kg import cloudsql, drill, duties, live
from prima_cell_kg.cloudsql import AccessDenied, Deployment
from prima_cell_kg.inventory import Inventory, discrepancies
from prima_cell_kg.provision import Target, plan_digest
from prima_cell_kg.release_storage import (
    ObjectPin,
    ReleasePin,
    read_denied,
    read_pins,
)
from tests import test_development as dev
from tests.fixture_storage import Store

settings = dev.settings
pin = dev.pin
ADMIN = f"test-admin@{dev.PROJECT}.iam"
READER = f"test-reader@{dev.PROJECT}.iam"
MARKER = "cloudsqliamserviceaccount"


@pytest.fixture(autouse=True)
def offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """No test here may look up credentials."""

    def fail(account: str) -> None:
        raise AssertionError("Credential lookup")

    monkeypatch.setattr(cloudsql, "impersonate", fail)
    monkeypatch.setattr(live, "impersonate", fail)


@pytest.fixture
def evidence(tmp_path: Path) -> Path:
    path = tmp_path / "evidence"
    path.mkdir(mode=0o700)
    return path


def run(settings: Path, pin: Path, evidence: Path, command: str, *rest: str) -> int:
    plan = dev.plan(settings, pin)
    return live.main(
        [
            *("--settings", str(settings), "--owner-pin", str(pin)),
            *("--project", dev.PROJECT, command),
            *("--approved-digest", plan_digest(plan)),
            *("--instance", plan["sql"]["connection_name"]),
            *("--evidence", str(evidence), *rest),
        ]
    )


def records(evidence: Path) -> list[list[dict[str, Any]]]:
    """Return calls in order. Names start with the time."""
    paths = sorted(evidence.iterdir(), key=lambda path: path.stat().st_mtime_ns)
    return [
        [json.loads(line) for line in path.read_text().splitlines()] for path in paths
    ]


STEPS = {
    "check-maintenance": ("verify_bootstrap", "postgres"),
    "create": ("create_empty", "postgres"),
    "check": ("verify_bootstrap", "private"),
    "prepare": ("prepare", "private"),
    "migrate": ("migrate", "private"),
    "seal": ("seal_private", "private"),
    "stage": ("stage_working", "private"),
    "enroll": ("enroll", "private"),
    "grant": ("grant_authority", "private"),
    "restore": ("restore_and_grant", "private"),
}


@pytest.mark.parametrize("step", live.STEPS)
def test_one_step_per_call(
    settings: Path,
    pin: Path,
    evidence: Path,
    step: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    sessions = []

    @contextmanager
    def session(
        self: Deployment, duty: str, database: str, *, autocommit: bool = False
    ) -> Iterator[object]:
        # The intent is durable before the connection opens.
        assert [row["event"] for row in records(evidence)[-1]] == ["started"]
        sessions.append((duty, database, autocommit))
        yield object()

    monkeypatch.setattr(Deployment, "session", session)
    for name in {method for method, _ in STEPS.values()}:

        def method(*args: object, _name: str = name, **kwargs: object) -> None:
            calls.append(_name)

        monkeypatch.setattr(Target, name, method)
    rest = ["--directory", "release"] if step == "restore" else []
    args = ("provision", step, "--tier", "working", *rest)
    assert run(settings, pin, evidence, *args) == 0
    expected, database = STEPS[step]
    assert calls == [expected]
    assert sessions == [("administrator", database, step == "create")]
    started, finished = records(evidence)[-1]
    assert (started["step"], started["tier"]) == (step, "working")
    assert finished["event"] == "finished" and finished["login"] == ADMIN
    assert finished["effective_roles"] == {
        "check": [],
        "check-maintenance": [],
        "create": ["app_provisioner"],
        "prepare": ["app_provisioner"],
        "seal": ["app_provisioner"],
        "restore": ["app_working", "app_provisioner"],
    }.get(step, ["app_working"])

    # A wrong approval or an unexpected directory opens nothing.
    good = dev.plan(settings, pin)
    monkeypatch.setattr(dev, "plan", lambda *args: {**good, "changed": True})
    assert run(settings, pin, evidence, *args) == 2
    monkeypatch.undo()


def test_failed_step_keeps_diagnostics_private(
    settings: Path,
    pin: Path,
    evidence: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def refuse(*args: object, **kwargs: object) -> None:
        raise PermissionError("private detail")

    monkeypatch.setattr(Deployment, "session", refuse)
    assert run(settings, pin, evidence, "provision", "create", "--tier", "working") == 2
    assert (
        run(settings, pin, evidence, "provision", "restore", "--tier", "working") == 2
    )
    output = capsys.readouterr()
    assert "private detail" not in output.out + output.err
    first, second = records(evidence)
    assert {path.stat().st_mode & 0o777 for path in evidence.iterdir()} == {0o600}
    assert first[1]["event"] == "failed" and first[1]["message"] == "private detail"
    assert second[1]["error"] == "ValueError"


def test_evidence_must_be_private(settings: Path, pin: Path, evidence: Path) -> None:
    args = ("provision", "create", "--tier", "working")
    evidence.chmod(0o750)
    assert run(settings, pin, evidence, *args) == 2
    evidence.chmod(0o700)
    (evidence.parent / ".git").mkdir()
    assert run(settings, pin, evidence, *args) == 2
    assert not list(evidence.iterdir())


def test_plan_is_offline(
    settings: Path, pin: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    base = ["--settings", str(settings), "--owner-pin", str(pin), "--project"]
    assert live.main([*base, dev.PROJECT, "plan"]) == 0
    plan = dev.plan(settings, pin)
    assert json.loads(capsys.readouterr().out)["sha256"] == plan_digest(plan)
    with pytest.raises(ValueError):
        live.main([*base, "other-project", "plan"])


def _inventory() -> Inventory:
    """A synthetic instance that meets every assumption."""
    plain = (True, False, False, False, False, False)
    group = (False,) * 6
    return Inventory(
        160004,
        "",
        [],
        [
            ("provider", 10, True, True, True, True, True, True),
            ("postgres", 20, True, False, True, True, False, False),
            ("cloudsqlsuperuser", 21, *group),
            (MARKER, 22, *group),
            (ADMIN, 23, *plain),
            (READER, 24, *plain),
        ],
        [
            ("cloudsqlsuperuser", "postgres", 10, False, True, True),
            (MARKER, ADMIN, 10, False, True, True),
            (MARKER, READER, 10, False, True, True),
        ],
        0,
        [
            ("cloudsqladmin", "provider", "PUBLIC", "CONNECT"),
            ("postgres", "cloudsqlsuperuser", "cloudsqlsuperuser", "CREATE"),
            ("postgres", "cloudsqlsuperuser", ADMIN, "CONNECT"),
        ],
    )


def test_inventory_reports_everything(settings: Path, pin: Path) -> None:
    dev.opt_in(pin)
    config = dev.plan(settings, pin)["sql"]
    workloads = [READER, f"test-worker@{dev.PROJECT}.iam"]
    good = _inventory()
    assert discrepancies(good, config, workloads) == []

    # The shape the audit expects from a managed provider, plus other drift.
    changed = replace(
        good,
        server_version=170000,
        self_grant=None,
        self_grant_overrides=[
            ("postgres", "all databases", "createrole_self_grant=set")
        ],
        roles=[
            ("provider", 10, True, False, True, True, True, True),
            ("postgres", 20, True, False, True, True, False, False),
            ("cloudsqlsuperuser", 21, False, False, True, True, False, False),
            (ADMIN, 23, True, False, False, True, False, False),
            ("app_working", 25, False, False, False, False, False, False),
        ],
        memberships=[
            ("cloudsqlsuperuser", "postgres", 11, False, True, True),
            ("pg_monitor", "cloudsqlsuperuser", 10, False, True, True),
        ],
        marker_dependencies=2,
        databases=[
            ("postgres", "cloudsqlsuperuser", "PUBLIC", "TEMPORARY"),
            ("private", ADMIN, None, None),
        ],
    )
    found = discrepancies(changed, config, workloads)
    for expected in (
        "Server: expected PostgreSQL 16",
        "createrole_self_grant: expected empty",
        "createrole_self_grant override: postgres",
        "Bootstrap: expected a superuser",
        "Role cloudsqlsuperuser: CREATEDB is True",
        "Role cloudsqlsuperuser: CREATEROLE is True",
        f"Role {MARKER}: missing",
        f"Role {ADMIN}: CREATEROLE is True",
        "Role app_working: owner role already exists",
        "Unexpected membership: pg_monitor to cloudsqlsuperuser",
        "Unexpected membership: cloudsqlsuperuser to postgres by OID 11",
        "Missing membership: cloudsqlsuperuser to postgres by OID 10",
        f"Missing membership: {MARKER} to {ADMIN}",
        f"Role {MARKER}: 2 object dependencies",
        "Database private: already exists",
        "Database private: owned by",
        "Database postgres: TEMPORARY granted to PUBLIC",
    ):
        assert sum(line.startswith(expected) for line in found) == 1, expected
    assert len(found) == 17


def test_receipt_authentication() -> None:
    row = {
        "attempt_id": str(uuid4()),
        "source_id": "meter",
        "receipt_id": "one",
        "observed_at": "2026-01-01T00:00:00+00:00",
        "used_units": 1,
        "used_gpu_seconds": 0,
        "cancelled": False,
    }

    def read(value: dict[str, object]) -> duties.Receipt:
        data = json.dumps(value).encode()
        return duties.read_receipt(data, sha256(data).hexdigest())

    assert read(row).receipt_id == "one"
    with pytest.raises(ValueError, match="Unauthenticated"):
        duties.read_receipt(json.dumps(row).encode(), "0" * 64)
    with pytest.raises(ValueError, match="zone"):
        read({**row, "observed_at": "2026-01-01T00:00:00"})
    for bad in ({**row, "extra": 1}, {**row, "used_units": "1"}):
        with pytest.raises(msgspec.ValidationError):
            read(bad)


def test_refusal_needs_explicit_evidence() -> None:
    def outcome(duty: str, error: Exception | None) -> str:
        @contextmanager
        def connect(duty: str, database: str) -> Iterator[Any]:
            if error:
                raise error
            yield None

        return drill._refusal(connect, duty, "private")

    denied = psycopg.OperationalError('FATAL: permission denied for database "x"')
    login = psycopg.OperationalError(
        "FATAL: Cloud SQL IAM service account authentication failed for user"
    )
    for duty in ("reader", "producer", "worker"):
        assert outcome(duty, None) == "connected"
        assert outcome(duty, denied) == "denied"
        for error in (
            TimeoutError(),
            psycopg.OperationalError('database "x" does not exist'),
        ):
            assert outcome(duty, error).startswith("inconclusive")
    for refusal in (login, AccessDenied()):
        assert outcome("worker", refusal) == "denied"
        assert outcome("reader", refusal) == "inconclusive"


def test_release_pins_and_denials() -> None:
    item = ObjectPin("example-archive", "closed/item", 10, 3, "a" * 64)
    release = ReleasePin("example", (item,))
    data = msgspec.json.encode(release)
    assert read_pins(data) == release
    for bad in (data + b" ", data.replace(b'"objects"', b'"extra":1,"objects"')):
        with pytest.raises(ValueError):
            read_pins(bad)

    store = Store(objects={item.name: (10, b"abc")})
    assert read_denied(store, item) == "allowed"
    assert read_denied(store, replace(item, generation=11)) == "inconclusive"

    class Forbidden(Exception):
        code = 403

    class Closed(Store):
        def blob(self, blob_name: str) -> Any:
            raise Forbidden

    assert read_denied(Closed(), item) == "denied"
