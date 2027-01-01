"""Operator command contract without a database or provider."""

import json
import os
import signal
from collections.abc import Iterator
from contextlib import closing, contextmanager, nullcontext
from dataclasses import replace
from hashlib import sha256
from multiprocessing import get_context
from pathlib import Path
from time import sleep
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import msgspec
import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from prima_cell_kg import cloudsql, drill, duties, inventory, live, release_storage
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
from tests.fixture_reader import RELEASE
from tests.fixture_storage import Store
from tools import seal_fixture

settings = dev.settings
pin = dev.pin
ADMIN = f"test-admin@{dev.PROJECT}.iam"
READER = f"test-reader@{dev.PROJECT}.iam"
MARKER = "cloudsqliamserviceaccount"
OBJECT = ("cloudsqladmin", 10, "pg_class", "o")
CLOSED = psycopg.OperationalError(
    'FATAL: pg_hba.conf rejects connection for host "[local]", user "test", '
    'database "cloudsqladmin", no encryption'
)
OPERATOR = "one@example.org"


@pytest.fixture(autouse=True)
def offline(monkeypatch: pytest.MonkeyPatch) -> None:
    """No test here may look up credentials."""
    monkeypatch.setattr(cloudsql, "operator", lambda project: (None, OPERATOR))

    def fail(account: str, project: str) -> None:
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
        started, identified = records(evidence)[-1]
        assert started["event"] == "started"
        assert identified["event"] == "identified"
        assert identified["operator"] == OPERATOR
        sessions.append((duty, database, autocommit))
        if database == "cloudsqladmin":
            raise CLOSED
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
    attempts = [("administrator", "cloudsqladmin", False)]
    assert sessions == [
        ("administrator", database, step == "create"),
        *(attempts if database == "postgres" else []),
    ]
    started, _, finished = records(evidence)[-1]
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
    assert first[-1]["event"] == "failed" and first[-1]["message"] == "private detail"
    assert first[-1]["operator"] == OPERATOR
    assert second[-1]["error"] == "ValueError"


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
            ("cloudsqlsuperuser", 21, True, False, True, True, False, False),
            (MARKER, 22, *group),
            (ADMIN, 23, *plain),
            (READER, 24, *plain),
        ],
        [
            ("cloudsqlsuperuser", "cloudsqlagent", 10, False, True, True),
            ("cloudsqlsuperuser", "cloudsqlimportexport", 10, False, True, True),
            ("cloudsqlsuperuser", "cloudsqllogical", 10, False, True, True),
            ("cloudsqlsuperuser", "postgres", 10, False, True, True),
            ("pg_checkpoint", "cloudsqlsuperuser", 10, True, True, True),
            ("pg_monitor", "cloudsqlsuperuser", 10, False, True, True),
            ("pg_signal_backend", "cloudsqlsuperuser", 10, False, True, True),
            ("pg_read_all_settings", "pg_monitor", 10, False, True, True),
            ("pg_read_all_stats", "pg_monitor", 10, False, True, True),
            ("pg_stat_scan_tables", "pg_monitor", 10, False, True, True),
            (MARKER, ADMIN, 10, False, True, True),
            (MARKER, READER, 10, False, True, True),
        ],
        [OBJECT],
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
            ("cloudsqlsuperuser", 21, False, False, True, True, True, False),
            (ADMIN, 23, True, False, False, True, False, False),
            ("app_working", 25, False, False, False, False, False, False),
        ],
        memberships=[
            *(
                row
                for row in good.memberships
                if {"cloudsqlsuperuser", "pg_monitor"} & set(row[:2])
                and row[1] != "postgres"
                and row[0] != "pg_stat_scan_tables"
            ),
            ("pg_read_all_data", "pg_checkpoint", 10, False, True, True),
            ("cloudsqlsuperuser", "postgres", 11, False, True, True),
            ("pg_read_all_data", "cloudsqlsuperuser", 10, False, True, True),
        ],
        marker_objects=[OBJECT, OBJECT],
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
        "Role cloudsqlsuperuser: LOGIN is False",
        "Role cloudsqlsuperuser: REPLICATION is True",
        f"Role {MARKER}: missing",
        f"Role {ADMIN}: CREATEROLE is True",
        "Role app_working: owner role already exists",
        "Unexpected membership: pg_read_all_data to cloudsqlsuperuser",
        "Unexpected membership: pg_read_all_data to pg_checkpoint",
        "Missing membership: pg_stat_scan_tables to pg_monitor",
        "Unexpected membership: cloudsqlsuperuser to postgres by OID 11",
        "Missing membership: cloudsqlsuperuser to postgres by OID 10",
        f"Missing membership: {MARKER} to {ADMIN}",
        f"Role {MARKER}: unexpected objects",
        "Database private: already exists",
        "Database private: owned by",
        "Database postgres: TEMPORARY granted to PUBLIC",
    ):
        assert sum(line.startswith(expected) for line in found) == 1, expected
    assert len(found) == 19
    assert discrepancies(replace(good, marker_objects=[]), config, workloads) == []
    for index, value in enumerate(("other", 11, "pg_proc", "a")):
        odd = (*OBJECT[:index], value, *OBJECT[index + 1 :])
        found = discrepancies(replace(good, marker_objects=[odd]), config, workloads)
        assert len(found) == 1 and found[0].startswith(f"Role {MARKER}: unexpected")


@pytest.mark.parametrize("outcome", ["denied", "connected", "inconclusive"])
def test_setup_needs_provider_refusal(
    settings: Path,
    pin: Path,
    evidence: Path,
    outcome: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The administrator owns the provider's object too, so it must be shut out."""
    dev.opt_in(pin)
    refused = outcome == "denied"
    created = []

    @contextmanager
    def session(
        self: Deployment, duty: str, database: str, *, autocommit: bool = False
    ) -> Iterator[object]:
        if database == "cloudsqladmin" and outcome != "connected":
            raise CLOSED if refused else psycopg.OperationalError("timeout expired")
        yield object()

    monkeypatch.setattr(Deployment, "session", session)
    monkeypatch.setattr(Target, "create_empty", lambda *args: created.append(1))
    monkeypatch.setattr(inventory, "observe", lambda *args: _inventory())
    create = ("provision", "create", "--tier", "working")
    assert run(settings, pin, evidence, *create) == (0 if refused else 2)
    assert created == ([1] if refused else [])
    last = records(evidence)[-1][-1]
    assert last["provider_database"] == outcome
    assert run(settings, pin, evidence, "inventory") == (0 if refused else 1)
    last = records(evidence)[-1][-1]
    assert last["discrepancies"] == (
        []
        if refused
        else [f"Database cloudsqladmin: expected administrator denied, found {outcome}"]
    )


def test_drill_covers_the_provider_database(settings: Path, pin: Path) -> None:
    plan = dev.plan(settings, pin)
    workloads = plan["service_accounts"].keys() - {"administrator"}

    def drilled(admitted: str | None) -> set[str]:
        @contextmanager
        def connect(duty: str, database: str) -> Iterator[Any]:
            assert database == "cloudsqladmin"
            if duty != admitted:
                raise CLOSED
            yield None

        report = drill.Report(lambda scope: None)
        drill.run(connect, plan, "cloudsqladmin", report)
        assert {check.identity for check in report.checks} == workloads
        return {check.identity for check in report.checks if not check.passed}

    assert drilled(None) == set()
    assert drilled("reader") == {"reader"}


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


def test_interrupted_drill_keeps_its_record(
    settings: Path, pin: Path, evidence: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def stop(connect: object, plan: object, target: str, report: drill.Report) -> None:
        report.scope = "drill-one"
        report.checks.append(drill.Check("reader", "connect", "denied", "connected"))
        raise KeyboardInterrupt

    monkeypatch.setattr(drill, "run", stop)
    with pytest.raises(KeyboardInterrupt):
        run(settings, pin, evidence, "drill", "private")
    last = records(evidence)[-1][-1]
    assert (last["event"], last["scope"]) == ("failed", "drill-one")
    assert [row["identity"] for row in last["failures"]] == ["reader"]


def local_session(dsn: str) -> Any:
    """Replace only the transport, on a disposable cluster with real logins."""

    @contextmanager
    def session(
        self: Deployment, duty: str, database: str, *, autocommit: bool = False
    ) -> Iterator[Any]:
        account = self.plan()["service_accounts"][duty]
        login = account.removesuffix(".gserviceaccount.com")
        with closing(
            psycopg.connect(dsn, dbname=database, user=login, autocommit=autocommit)
        ) as db:
            yield db

    return session


def _drill(
    ready: Any, paths: tuple[Path, Path, Path], moment: str, nohup: bool, dsn: str
) -> None:
    """Run one drill in a fresh process and pause it at the given moment."""
    patch = pytest.MonkeyPatch()
    patch.setattr(cloudsql, "operator", lambda project: (None, OPERATOR))
    if nohup:
        signal.signal(signal.SIGHUP, signal.SIG_IGN)
    holds: list[str] = []

    def pause(name: str) -> None:
        if name == moment and len(holds) < 2:
            ready.set()
            sleep(60)

    def race(connect: object, database: str, scope: str, checks: object) -> None:
        # The record already names the scope that is about to be approved.
        last = records(paths[2])[-1][-1]
        assert (last["event"], last["scope"]) == ("approving", scope)
        pause("race")

    def hold(connect: object, database: str, scope: str) -> str:
        holds.append(scope)
        pause("hold")
        return "held"

    if dsn:
        patch.setattr(Deployment, "session", local_session(dsn))
        patch.setattr(drill, "_together", lambda count, contend: pause("race"))
    else:
        patch.setattr(Deployment, "session", lambda *args, **_: nullcontext())
        patch.setattr(drill, "_require_synthetic", lambda *args: None)
        patch.setattr(drill, "_refusal", lambda *args: "denied")
        patch.setattr(drill, "_matrix", lambda *args: None)
        patch.setattr(drill, "_race", race)
        patch.setattr(drill, "_hold", hold)
    run(*paths, "drill", "private")


def interrupt(
    paths: tuple[Path, Path, Path],
    *signals: signal.Signals,
    moment: str = "race",
    nohup: bool = False,
    dsn: str = "",
) -> list[dict[str, Any]]:
    """Send real signals to a drill once it is paused and return its record."""
    context = get_context("spawn")
    ready = context.Event()
    child = context.Process(target=_drill, args=(ready, paths, moment, nohup, dsn))
    child.start()
    try:
        assert ready.wait(60) and child.pid is not None
        for number in signals:
            os.kill(child.pid, number)
        child.join(60)
        assert child.exitcode == 1
    finally:
        # Only this child, and only if it is still running
        child.kill()
        child.join()
    return records(paths[2])[-1]


@pytest.mark.parametrize("moment", ["race", "hold"])
@pytest.mark.parametrize(
    ("nohup", "signals"),
    [
        (False, (signal.SIGHUP,)),
        (False, (signal.SIGTERM,)),
        (False, (signal.SIGHUP, signal.SIGTERM)),
        (True, (signal.SIGHUP, signal.SIGTERM)),
    ],
)
def test_signal_still_holds_the_scope(
    settings: Path,
    pin: Path,
    evidence: Path,
    moment: str,
    nohup: bool,
    signals: tuple[signal.Signals, ...],
) -> None:
    paths = (settings, pin, evidence)
    rows = interrupt(paths, *signals, moment=moment, nohup=nohup)
    assert [row["event"] for row in rows] == [
        *("started", "identified", "approving", "failed")
    ]
    assert rows[-1]["error"] == "Interrupted"
    assert rows[-1]["message"] == signals[nohup].name
    assert rows[-1]["scope"] == rows[-2]["scope"]
    assert rows[-1]["checks"][-1]["action"] == "hold the drill scope"
    assert rows[-1]["checks"][-1]["observed"] == "held"


def test_refusal_needs_explicit_evidence() -> None:
    def outcome(duty: str, error: Exception | None, database: str = "private") -> str:
        @contextmanager
        def connect(duty: str, database: str) -> Iterator[Any]:
            if error:
                raise error
            yield None

        return drill._refusal(connect, duty, database)

    denied = psycopg.OperationalError('FATAL: permission denied for database "x"')
    login = psycopg.OperationalError(
        "FATAL: Cloud SQL IAM service account authentication failed for user"
    )
    for duty in ("reader", "producer", "worker"):
        assert outcome(duty, None) == "connected"
        assert outcome(duty, denied) == "denied"
        for error in (
            TimeoutError(),
            # The instance record was denied, but a certificate was not.
            PermissionError(),
            psycopg.OperationalError('database "x" does not exist'),
        ):
            assert outcome(duty, error).startswith("inconclusive")
    for refusal in (login, AccessDenied()):
        assert outcome("worker", refusal) == "denied"
        for duty in ("reader", "administrator"):
            assert outcome(duty, refusal) == "inconclusive"
    # Only the provider's own database is closed before authentication.
    for duty in ("reader", "producer", "administrator"):
        assert outcome(duty, CLOSED, "cloudsqladmin") == "denied"
        assert outcome(duty, CLOSED) == "inconclusive"
        ours = psycopg.OperationalError(str(CLOSED).replace("cloudsqladmin", "private"))
        assert outcome(duty, ours) == "inconclusive"
        assert outcome(duty, ours, "cloudsqladmin") == "inconclusive"
        # Other wording was never observed there, so it proves nothing.
        other = psycopg.OperationalError(
            str(CLOSED).replace(
                "pg_hba.conf rejects connection", "no pg_hba.conf entry"
            )
        )
        assert outcome(duty, other, "cloudsqladmin") == "inconclusive"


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


class Forbidden(Exception):
    code = 403


@pytest.fixture
def buckets(monkeypatch: pytest.MonkeyPatch) -> dict[str, Store]:
    """One bucket seen by each duty, with a stubbed sealed release."""
    objects: dict[str, tuple[int, bytes]] = {}
    seen: dict[str, Store] = {}

    def open_bucket(credentials: str, *, project: str, name: str) -> Store:
        assert project == dev.PROJECT
        duty = credentials.partition("@")[0].removeprefix("test-")
        return seen.setdefault(duty, Store(name=name, objects=objects))

    def archive(writer: Store, release: Any, **target: Any) -> ReleasePin:
        name = target["prefix"] + "item"
        writer.blob(name).upload_from_string(
            b"abc", if_generation_match=0, content_type=""
        )
        item = ObjectPin(target["bucket"], name, 10, 3, sha256(b"abc").hexdigest())
        target["verify"](item)
        return ReleasePin(release.release_id, (item,))

    monkeypatch.setattr(live, "impersonate", lambda account, project: account)
    monkeypatch.setattr(release_storage, "open_bucket", open_bucket)
    monkeypatch.setattr(release_storage, "archive", archive)
    monkeypatch.setattr(release_storage, "verify_object", lambda *args, **kwargs: "")
    monkeypatch.setattr(
        release_storage, "sealed", lambda *args: SimpleNamespace(release_id=RELEASE)
    )
    return seen


def test_archive_checks_before_upload(
    settings: Path,
    pin: Path,
    evidence: Path,
    tmp_path: Path,
    buckets: dict[str, Store],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pins = tmp_path / "pins.json"
    args = (
        *("archive", "--directory", "release", "--manifest-sha256", "a" * 64),
        *("--pins", str(pins)),
    )

    def uploads() -> int:
        return sum(len(store.objects) for store in buckets.values())

    # A path that cannot be written, or that holds an earlier receipt
    assert run(settings, pin, evidence, *args[:-1], str(tmp_path / "no" / "pins")) == 2
    pins.write_text("earlier")
    assert run(settings, pin, evidence, *args) == 2
    assert pins.read_text() == "earlier" and not uploads()
    pins.unlink()

    for message, code in (
        ("no storage.objects.get access", 2),
        ("no storage.objects.get or storage.objects.list access", 2),
        ("timeout", 2),
        ("no storage.objects.list access", 0),
    ):

        def refuse(self: Store, name: str, message: str = message) -> None:
            raise Forbidden(message)

        with monkeypatch.context() as patch:
            patch.setattr(Store, "get_blob", refuse)
            assert run(settings, pin, evidence, *args) == code
        assert pins.exists() == bool(uploads()) == (code == 0)

    # The receipt is private and the record names every upload.
    assert pins.stat().st_mode & 0o777 == 0o600
    receipt = read_pins(pins.read_bytes())
    assert [row["name"] for row in records(evidence)[-1][-1]["uploaded"]] == [
        item.name for item in receipt.objects
    ]


def test_failed_archive_keeps_uploads_on_record(
    settings: Path,
    pin: Path,
    evidence: Path,
    tmp_path: Path,
    buckets: dict[str, Store],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail(*args: object, **kwargs: object) -> str:
        raise ValueError

    monkeypatch.setattr(release_storage, "verify_object", fail)
    pins = tmp_path / "pins.json"
    args = ("archive", "--directory", "release", "--manifest-sha256", "a" * 64)
    assert run(settings, pin, evidence, *args, "--pins", str(pins)) == 2
    last = records(evidence)[-1][-1]
    assert last["event"] == "failed" and len(last["uploaded"]) == 1
    assert not pins.exists()


def test_only_the_synthetic_release_moves(
    settings: Path,
    pin: Path,
    evidence: Path,
    tmp_path: Path,
    buckets: dict[str, Store],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert drill.SYNTHETIC_RELEASE == RELEASE
    monkeypatch.setattr(
        release_storage, "sealed", lambda *args: SimpleNamespace(release_id="other")
    )
    pins = tmp_path / "pins.json"
    digest = ("--manifest-sha256", "a" * 64, "--pins", str(pins))
    assert run(settings, pin, evidence, "archive", "--directory", "x", *digest) == 2
    fetched = []

    def fetch(*args: object, **kwargs: object) -> str:
        fetched.append(args)
        return "directory"

    monkeypatch.setattr(release_storage, "fetch", fetch)
    for name, code in (("other", 2), (RELEASE, 0)):
        pins.write_bytes(msgspec.json.encode(ReleasePin(name, ())))
        output = ("--output", str(tmp_path))
        assert run(settings, pin, evidence, "fetch", *digest, *output) == code
        assert len(fetched) == (code == 0)
        assert bool(buckets) == (code == 0)


@pytest.mark.parametrize("result", ["denied", "allowed", "inconclusive"])
def test_storage_denials_need_every_refusal(
    settings: Path,
    pin: Path,
    evidence: Path,
    tmp_path: Path,
    buckets: dict[str, Store],
    result: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scope = dev.plan(settings, pin)["storage"]["release"]
    item = ObjectPin(scope["bucket"], "item", 10, 3, sha256(b"abc").hexdigest())
    pins = tmp_path / "pins.json"
    pins.write_bytes(msgspec.json.encode(ReleasePin(RELEASE, (item,))))
    builder = buckets["builder"] = Store(name=scope["bucket"])
    builder.objects["item"] = 10, b"abc"
    calls = []

    def read_denied(reader: Store, pin: ObjectPin) -> str:
        calls.append(reader)
        return result if len(calls) == 2 else "denied"

    monkeypatch.setattr(release_storage, "read_denied", read_denied)
    code = run(settings, pin, evidence, "storage-denials", "--pins", str(pins))
    assert code == (result != "denied")
    assert len(calls) == len(dev.plan(settings, pin)["service_accounts"]) - 1
    assert builder not in calls


EMPTY: tuple[object, ...] = (True, [], [], 0)


@pytest.mark.parametrize(
    ("change", "row", "refusal"),
    [
        ({}, EMPTY, None),
        ({"host": "/run/postgresql", "hostaddr": ""}, EMPTY, None),
        ({"hostaddr": "192.0.2.1"}, EMPTY, "Loopback"),
        ({"host": "/x", "hostaddr": "192.0.2.1"}, EMPTY, "Loopback"),
        ({"hostaddr": ""}, EMPTY, "Loopback"),
        ({"server_version": 170000}, EMPTY, "PostgreSQL 16"),
        ({"dbname": "other"}, EMPTY, "PostgreSQL 16"),
        ({}, (False, [], [], 0), "not empty"),
        ({}, (True, ["cloudsqlsuperuser"], [], 0), "not empty"),
        ({}, (True, [], ["cloudsqladmin"], 0), "not empty"),
        ({}, (True, [], [], 1), "not empty"),
    ],
)
def test_fixture_needs_a_disposable_cluster(
    change: dict[str, Any], row: tuple[object, ...], refusal: str | None
) -> None:
    info = {
        "host": "localhost",
        "hostaddr": "127.0.0.1",
        "server_version": 160004,
        "dbname": "postgres",
    }
    db: Any = SimpleNamespace(
        info=SimpleNamespace(**(info | change)),
        execute=lambda query: SimpleNamespace(fetchone=lambda: row),
    )
    if refusal is None:
        seal_fixture.require_disposable(db)
    else:
        with pytest.raises(ValueError, match=refusal):
            seal_fixture.require_disposable(db)


@pytest.mark.parametrize(
    "url",
    [
        "postgresql://user@127.0.0.1,192.0.2.1/postgres",
        "postgresql://user@127.0.0.1:1,127.0.0.1:2/postgres",
        "host=127.0.0.1 port=1,2",
        "host=x hostaddr=127.0.0.1,192.0.2.1",
        "host=127.0.0.1 load_balance_hosts=random",
        "host=127.0.0.1 service=other",
    ],
)
def test_fixture_refuses_a_choice_of_servers(
    url: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(psycopg, "connect", lambda *a, **k: pytest.fail("Connected"))
    output = tmp_path / "sealed"
    with pytest.raises(ValueError, match="Give"):
        seal_fixture.main(["--url", url, "--output", str(output)])
    assert not output.exists()


@pytest.mark.parametrize(
    ("host", "address"), [("localhost", "127.0.0.1"), ("/run/postgresql", "")]
)
def test_fixture_reuses_the_checked_server(
    host: str, address: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    info = SimpleNamespace(
        host=host, hostaddr=address, port=5433, server_version=160004, dbname="postgres"
    )
    db = SimpleNamespace(
        info=info, execute=lambda query: SimpleNamespace(fetchone=lambda: EMPTY)
    )
    monkeypatch.setattr(psycopg, "connect", lambda **params: nullcontext(db))
    monkeypatch.setenv("TEST_DATABASE_URL", "")

    def stop(name: str) -> None:
        raise InterruptedError

    monkeypatch.setattr(seal_fixture, "enrolled", stop)
    url = "postgresql://user@localhost/postgres"
    with pytest.raises(InterruptedError):
        seal_fixture.main(["--url", url, "--output", str(tmp_path / "sealed")])
    later = conninfo_to_dict(os.environ["TEST_DATABASE_URL"])
    assert later.pop("hostaddr", "") == address
    assert later == {"user": "user", "dbname": "postgres", "host": host, "port": "5433"}
