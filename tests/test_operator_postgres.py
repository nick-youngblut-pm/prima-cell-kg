"""The operator commands end to end on the disposable CI clusters.

Only the transport is replaced. Every step, duty and denial uses real logins.
"""

import json
import os
import signal
from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg import cloudsql, drill, duties, inventory, live, release_storage
from prima_cell_kg.cloudsql import Deployment
from prima_cell_kg.export import SERVING
from prima_cell_kg.provision import PROTECTED, WORKING, Target, plan_digest
from prima_cell_kg.schema import Database
from tests import test_authority
from tests import test_development as dev
from tests import test_operator as unit
from tests.fixture_storage import Store
from tools import seal_fixture

pytestmark = test_authority.pytestmark
settings = dev.settings
pin = dev.pin
evidence = unit.evidence


class Cluster:
    """Run commands as an operator against one empty synthetic deployment."""

    def __init__(
        self, root: Database, settings: Path, pin: Path, evidence: Path, record: Path
    ) -> None:
        self.root, self.settings, self.pin = root, settings, pin
        self.evidence, self.record = evidence, record

    def __call__(self, command: str, *rest: str) -> int:
        return unit.run(self.settings, self.pin, self.evidence, command, *rest)

    def step(self, name: str, tier: str, *rest: str) -> int:
        if self.record.exists():
            rest = (*rest, "--creator-record", str(self.record))
        return self("provision", name, "--tier", tier, *rest)

    def last(self) -> dict[str, Any]:
        return unit.records(self.evidence)[-1][-1]

    def build(self, tier: str) -> None:
        """Create and prepare one database, closing maintenance access after."""
        login = sql.Identifier(unit.ADMIN)
        grant = sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(login)
        revoke = sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(login)
        self.root.execute(grant)
        try:
            assert self.step("check-maintenance", tier) == 0
            assert self.step("create", tier) == 0
        finally:
            self.root.execute(revoke)
        assert self.step("check", tier) == 0
        assert self.step("prepare", tier) == 0


@contextmanager
def _cluster(
    settings: Path,
    pin: Path,
    evidence: Path,
    dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Cluster]:
    monkeypatch.setenv("TEST_DATABASE_URL", dsn)
    for key in ("private", "snapshot", "sibling"):
        text = settings.read_text()
        settings.write_text(
            text.replace(f'{key} = "{key}"', f'{key} = "test_{uuid4().hex}"')
        )
    plan = dev.plan(settings, pin)
    config = plan["sql"]

    monkeypatch.setattr(Deployment, "session", unit.local_session(dsn))
    monkeypatch.setattr(cloudsql, "operator", lambda project: (None, unit.OPERATOR))
    with psycopg.connect(dsn, autocommit=True) as root, ExitStack() as cleanup:
        root.execute("CREATE ROLE cloudsqliamserviceaccount NOLOGIN")
        cleanup.callback(root.execute, "DROP ROLE cloudsqliamserviceaccount")
        for login in [*dev.expected_logins(settings).values(), unit.ADMIN]:
            role = sql.Identifier(login)
            root.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
            cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(role))
            root.execute(sql.SQL("GRANT cloudsqliamserviceaccount TO {}").format(role))
        dev.provider_database(root, cleanup, dsn)
        target = dev._owners(
            root,
            cleanup,
            Target(
                settings,
                pin,
                plan_digest(plan),
                dev.PROJECT,
                dev.PROJECT,
                config["connection_name"],
                "working",
            ),
            config,
        )
        record = evidence.parent / "creator.toml"
        if creator := target.verified_postgres:
            record.write_text(
                f'connection_name = "{creator.connection_name}"\n'
                f'approved_digest = "{creator.approved_digest}"\n'
                f"postgres_oid = {creator.postgres_oid}\n"
                f'bootstrap_name = "{creator.bootstrap_name}"\n'
                f"administrator_oid = {creator.administrator_oid}\n[role_oids]\n"
                + "".join(f"{key} = {oid}\n" for key, oid in creator.role_oids.items())
            )
        for name, rights in (("postgres", "CONNECT, TEMP"), ("template1", "CONNECT")):
            database = sql.Identifier(name)
            root.execute(
                sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(database)
            )
            cleanup.callback(
                root.execute,
                sql.SQL("GRANT {} ON DATABASE {} TO PUBLIC").format(
                    sql.SQL(rights), database
                ),
            )
        for name in config["databases"].values():
            cleanup.callback(
                root.execute,
                sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(name)),
            )
        yield Cluster(root, settings, pin, evidence, record)


@pytest.mark.parametrize("creator", [False, True])
def test_private_deployment(
    settings: Path,
    pin: Path,
    evidence: Path,
    creator: bool,
    creator_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pin.write_text(
        pin.read_text()
        .replace("w001_base", WORKING)
        .replace("p001_authority", PROTECTED)
    )
    dsn = creator_dsn if creator else os.environ["TEST_DATABASE_URL"]
    if creator:
        dev.opt_in(pin)
    with _cluster(settings, pin, evidence, dsn, monkeypatch) as run:
        run.build("working")
        assert run.step("stage", "working") == 2
        assert run.step("migrate", "working") == 0
        assert run.last()["result"] == WORKING
        assert run.step("migrate", "authority") == 0
        assert run.step("seal", "working") == 0
        assert run.step("stage", "working") == 0
        assert run.step("grant", "authority") == 2
        assert run.step("enroll", "authority") == 0
        # Enrollment does not open the database by itself.
        assert run("drill", "private") == 2
        assert run.step("grant", "authority") == 0
        assert run.last()["effective_roles"] == ["app_protected"]

        # Ownership through the marker must not open the provider's database.
        assert run("drill", "cloudsqladmin") == 0, run.last()["failures"]
        run.root.execute("GRANT CONNECT ON DATABASE cloudsqladmin TO PUBLIC")
        assert run("drill", "cloudsqladmin") == 1
        admin = sql.Identifier(unit.ADMIN)
        grant = sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(admin)
        run.root.execute(grant)
        assert run.step("check-maintenance", "working") == 2
        assert run.last()["provider_database"] == "connected"
        run.root.execute("REVOKE CONNECT ON DATABASE cloudsqladmin FROM PUBLIC")
        assert run.step("check-maintenance", "working") == 0
        revoke = sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(admin)
        run.root.execute(revoke)

        _duties(run, evidence.parent)

        for target in ("private", "postgres", "template1"):
            assert run("drill", target) == 0, run.last()["failures"]
            assert run.last()["untested"] == [f"administrator: connect to {target}"]
        checks = {
            (row["identity"], row["action"])
            for path in unit.records(evidence)
            for row in path[-1].get("checks", [])
        }
        for expected in (
            ("reader", "connect"),
            ("producer", "connect"),
            ("reviewer", "EXECUTE authority.reserve"),
            ("approver", "EXECUTE authority.record_verdict"),
            ("accountant", "UPDATE authority.receipt"),
            # Nobody can release a reservation it made.
            ("accountant", "EXECUTE authority.reserve"),
            ("broker", "EXECUTE authority.settle"),
            ("publication", "INSERT kg.evidence"),
            # Automatic promotion stays withheld.
            ("publication", "SELECT rehearsal.calibration"),
            ("publication", "EXECUTE rehearsal.authorize"),
            ("admission", "assume app_protected"),
            ("accountant", "settle one receipt twice at once"),
            ("accountant", "hold the drill scope"),
        ):
            assert expected in checks

        database = dev.plan(settings, pin)["sql"]["databases"]["private"]
        _interruptions(run, database, dsn, monkeypatch)
        _drift(run, database, dsn)


def _duties(run: Cluster, private: Path) -> None:
    deadline = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
    scope = ("--scope", "drill-manual")
    policy = ("--policy", "v1")
    attempt = str(uuid4())
    assert run("approve-scope", *scope, *policy, "--expires-at", deadline) == 0
    assert run.last()["duty"] == "approver"
    route = (*scope, "--route", "slurm", "--source-id", "test-source-id")
    limits = ("--gpu-seconds", "0", "--max-age-seconds", "10")
    assert run("allow-route", *route, *limits, "--ceiling", "11") == 2
    assert run("allow-route", *route, *limits, "--ceiling", "10") == 0
    assert run("approve-candidate", *scope, "--candidate", "a" * 64) == 0
    reserve = (
        *(*scope, *policy, "--route", "slurm", "--attempt", attempt),
        *("--request-digest", "b" * 64, "--units", "10", "--gpu-seconds", "0"),
    )
    assert run("reserve", *reserve) == 0
    assert run.last()["duty"] == "broker"
    assert run("reserve", *reserve) == 1
    assert run.last()["result"] == "replay"
    receipt = private / "receipt.json"
    receipt.write_text(
        json.dumps(
            {
                "attempt_id": attempt,
                "source_id": "test-source-id",
                "receipt_id": "drill-manual",
                "observed_at": datetime.now(UTC).isoformat(),
                "used_units": 4,
                "used_gpu_seconds": 0,
                "cancelled": False,
            }
        )
    )
    digest = sha256(receipt.read_bytes()).hexdigest()
    settle = ("--receipt", str(receipt), "--receipt-sha256")
    assert run("settle", *settle, "0" * 64) == 2
    for result in ("settled", "replay"):
        assert run("settle", *settle, digest) == 0
        assert run.last()["result"] == result


def _interruptions(
    run: Cluster, database: str, dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Whatever stops the drill, its scope ends held and stays on record."""

    def stop(*args: object, **kwargs: object) -> Any:
        raise KeyboardInterrupt

    def lose(count: int, race: object) -> list[str]:
        return ["reserved"] * count

    def once(function: Any) -> Any:
        """Interrupt the first call only, so the cleanup can still finish."""
        first = [True]

        def call(*args: Any) -> Any:
            if first:
                first.clear()
                raise KeyboardInterrupt
            return function(*args)

        return call

    with psycopg.connect(dsn, dbname=database, autocommit=True) as root:
        for module, name, change, interrupted in (
            # After approval, with no route yet
            (drill, "_allow", once(drill._allow), True),
            # With a route and no reservation
            (drill, "_together", stop, True),
            # With a pending reservation
            (duties, "Receipt", once(duties.Receipt), True),
            # A race that gives the wrong answer
            (drill, "_together", lose, False),
        ):
            with monkeypatch.context() as patch:
                patch.setattr(module, name, change)
                if interrupted:
                    with pytest.raises(KeyboardInterrupt):
                        run("drill", "private")
                else:
                    assert run("drill", "private") == 1
            last = run.last()
            assert last["event"] == ("failed" if interrupted else "finished")
            assert len(last["checks"]) > 100
            assert last["checks"][-1]["action"] == "hold the drill scope"
            assert last["checks"][-1]["observed"] == "held"
            assert root.execute(
                "SELECT held FROM authority.scope WHERE scope_id=%s", (last["scope"],)
            ).fetchone() == (True,)

    for number in (signal.SIGHUP, signal.SIGTERM):
        paths = (run.settings, run.pin, run.evidence)
        last = unit.interrupt(paths, number, dsn=dsn)[-1]
        assert (last["event"], last["message"]) == ("failed", number.name)
        assert last["checks"][-1]["observed"] == "held"
        with psycopg.connect(dsn, dbname=database) as root:
            assert root.execute(
                "SELECT held FROM authority.scope WHERE scope_id=%s", (last["scope"],)
            ).fetchone() == (True,)


def _drift(run: Cluster, database: str, dsn: str) -> None:
    """Every deliberate defect must fail the drill or stop it."""
    logins = dev.expected_logins(run.settings)
    with psycopg.connect(dsn, dbname=database, autocommit=True) as root:
        for right, name, duty, failure in (
            ("DELETE", "authority.scope", "accountant", "DELETE authority.scope"),
            (
                "EXECUTE",
                "FUNCTION authority.reserve",
                "reviewer",
                "EXECUTE authority.reserve",
            ),
            ("SELECT (enabled)", "authority.principal", "approver", None),
            *(
                (
                    "EXECUTE",
                    f"FUNCTION authority.{name}",
                    duty,
                    f"EXECUTE authority.{name}",
                )
                for duty, name in (("accountant", "reserve"), ("broker", "settle"))
            ),
            ("REFERENCES", "kg.study", "reviewer", "REFERENCES kg.study"),
            ("TRIGGER", "kg.study", "reviewer", "TRIGGER kg.study"),
            (
                "USAGE",
                "SEQUENCE kg.study_id_seq",
                "reviewer",
                "USAGE kg.study_id_seq",
            ),
            ("CONNECT", f"DATABASE {database}", "reader", "connect"),
        ):
            values = sql.SQL(right), sql.SQL(name), sql.Identifier(logins[duty])
            root.execute(sql.SQL("GRANT {} ON {} TO {}").format(*values))
            assert run("drill", "private") == 1
            assert [
                (row["identity"], row["action"]) for row in run.last()["failures"]
            ] == [(duty, failure or "SELECT authority.principal")]
            root.execute(sql.SQL("REVOKE {} ON {} FROM {}").format(*values))

        # Rights the duty already holds, made transferable
        for right, name, failure in (
            ("SELECT", "authority.scope", "GRANT authority.scope"),
            ("USAGE", "SCHEMA authority", "GRANT authority"),
            ("EXECUTE", "FUNCTION authority.settle", "GRANT authority.settle"),
            ("CONNECT", f"DATABASE {database}", "GRANT database"),
        ):
            values = sql.SQL(right), sql.SQL(name), sql.Identifier(logins["accountant"])
            root.execute(
                sql.SQL("GRANT {} ON {} TO {} WITH GRANT OPTION").format(*values)
            )
            assert run("drill", "private") == 1
            assert [
                (row["identity"], row["action"]) for row in run.last()["failures"]
            ] == [("accountant", failure)]
            root.execute(
                sql.SQL("REVOKE GRANT OPTION FOR {} ON {} FROM {}").format(*values)
            )

        before = root.execute("SELECT count(*) FROM authority.scope").fetchone()
        root.execute(
            """INSERT INTO authority.scope (scope_id, policy_version, approver, expires_at)
               VALUES ('operational', 'v1', %s, clock_timestamp() + interval '1 day')""",
            (logins["approver"],),
        )
        assert run("drill", "private") == 2
        root.execute("DELETE FROM authority.scope WHERE scope_id='operational'")
        assert run("drill", "private") == 0
        after = root.execute("SELECT count(*) FROM authority.scope").fetchone()
        root.execute("INSERT INTO kg.study (stable_id, accession) VALUES ('one','one')")
        assert run("drill", "private") == 2
        assert root.execute("SELECT count(*) FROM authority.scope").fetchone() == after
        assert before != after


def test_serving_deployment(
    settings: Path,
    pin: Path,
    evidence: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dsn = os.environ["TEST_DATABASE_URL"]
    root = tmp_path / "sealed"
    # The fixture command sets this variable for its own process.
    monkeypatch.setenv("TEST_DATABASE_URL", dsn)
    seal = ["--url", dsn, "--output", str(root)]
    with psycopg.connect(dsn, autocommit=True) as db:
        db.execute("CREATE ROLE test_occupant")
        try:
            with pytest.raises(ValueError, match="not empty"):
                seal_fixture.main(seal)
        finally:
            db.execute("DROP ROLE test_occupant")
    assert not root.exists()
    assert seal_fixture.main(seal) == 0
    release = json.loads(capsys.readouterr().out)
    digest = release["manifest_sha256"]
    assert Path(release["directory"]).parent == root
    pin.write_text(
        pin.read_text()
        .replace("s000_base", SERVING)
        .replace('snapshot = ""', f'snapshot = "{digest}"')
    )
    store = Store(name="test-release-bucket")
    monkeypatch.setattr(live, "impersonate", lambda account, project: account)
    monkeypatch.setattr(
        release_storage,
        "open_bucket",
        lambda credentials, project, name: Store(name=name, objects=store.objects),
    )
    pins, output = tmp_path / "pins.json", tmp_path / "fetched"
    output.mkdir()
    with _cluster(settings, pin, evidence, dsn, monkeypatch) as run:
        archive = (
            *("--directory", release["directory"], "--pins", str(pins)),
            *("--manifest-sha256", digest),
        )
        assert run("archive", *archive) == 0
        pins.rename(tmp_path / "first.json")
        assert run("archive", *archive) == 2 and not pins.exists()
        (tmp_path / "first.json").rename(pins)
        fetch = ("--pins", str(pins), "--output", str(output), "--manifest-sha256")
        assert run("fetch", *fetch, "0" * 64) == 2
        assert run("fetch", *fetch, digest) == 0
        directory = run.last()["directory"]
        # The in-memory bucket enforces no IAM, so the check must fail here.
        assert run("storage-denials", "--pins", str(pins)) == 1

        run.build("snapshot")
        assert run.step("restore", "snapshot", "--directory", directory) == 0
        for target in ("snapshot", "postgres"):
            assert run("drill", target) == 0, run.last()["failures"]
        capsys.readouterr()
        read = (
            *("--tier", "snapshot", "--snapshot", release["snapshot_id"]),
            *("--audience", "team"),
            *("--source", "alpha", "--scope", "rest", "--release"),
        )
        assert run("read", *read, release["release_id"]) == 0
        answers = json.loads(capsys.readouterr().out)
        keys = [(row["target_id"], row["sign"], row["assertion_id"]) for row in answers]
        assert ("beta", 1, "up") in keys and keys == sorted(keys)
        assert all(row["lineage"] for row in answers)
        assert run("read", *read, "other") == 2
        monkeypatch.setattr(drill, "SYNTHETIC_RELEASE", "other")
        assert run("drill", "snapshot") == 2


def test_inventory_before_creation(settings: Path, pin: Path, creator_dsn: str) -> None:
    """Compare real catalogs in the state that precedes role creation."""
    dev.opt_in(pin)
    config = dev.plan(settings, pin)["sql"]
    reader = dev.expected_logins(settings)["reader"]
    workloads = list(dev.expected_logins(settings).values())
    with psycopg.connect(creator_dsn, autocommit=True) as root, ExitStack() as cleanup:

        def apply(query: str, undo: str | None) -> None:
            names = {
                "admin": sql.Identifier(unit.ADMIN),
                "reader": sql.Identifier(reader),
            }
            root.execute(sql.SQL(query).format(**names))
            if undo is not None:
                cleanup.callback(root.execute, sql.SQL(undo).format(**names))

        for query, undo in (
            *dev.PROVIDER,
            (
                "CREATE ROLE cloudsqliamserviceaccount",
                "DROP ROLE cloudsqliamserviceaccount",
            ),
            ("CREATE ROLE {admin} LOGIN", "DROP ROLE {admin}"),
            ("CREATE ROLE {reader} LOGIN", "DROP ROLE {reader}"),
            ("GRANT cloudsqliamserviceaccount TO {admin}, {reader}", None),
            (
                "REVOKE ALL ON DATABASE postgres FROM PUBLIC",
                "GRANT CONNECT, TEMP ON DATABASE postgres TO PUBLIC",
            ),
            (
                "REVOKE ALL ON DATABASE template1 FROM PUBLIC",
                "GRANT CONNECT ON DATABASE template1 TO PUBLIC",
            ),
            (
                "GRANT CONNECT ON DATABASE postgres TO {admin}",
                "REVOKE CONNECT ON DATABASE postgres FROM {admin}",
            ),
        ):
            apply(query, undo)
        dev.provider_database(root, cleanup, creator_dsn)

        def found() -> list[str]:
            with closing(psycopg.connect(creator_dsn, user=unit.ADMIN)) as db:
                return inventory.discrepancies(
                    inventory.observe(db, config, workloads), config, workloads
                )

        assert found() == []
        for query, undo in (
            ("ALTER ROLE cloudsqlsuperuser NOLOGIN REPLICATION", None),
            ("GRANT pg_read_all_data TO cloudsqlsuperuser", None),
            (
                "GRANT pg_read_all_data TO pg_checkpoint, pg_signal_backend",
                "REVOKE pg_read_all_data FROM pg_checkpoint, pg_signal_backend",
            ),
            (
                "GRANT cloudsqlsuperuser TO cloudsqlagent WITH SET FALSE, INHERIT FALSE",
                None,
            ),
            ("ALTER ROLE postgres SET createrole_self_grant='set'", None),
            ("CREATE ROLE app_working", "DROP ROLE app_working"),
            ("GRANT TEMP ON DATABASE postgres TO PUBLIC", None),
            ("CREATE ROLE stranger", "DROP ROLE stranger"),
            ("GRANT cloudsqlsuperuser TO stranger", None),
            ("GRANT cloudsqliamserviceaccount TO stranger", None),
            (
                "CREATE DATABASE private ALLOW_CONNECTIONS false",
                "DROP DATABASE private",
            ),
            ("REVOKE ALL ON DATABASE private FROM PUBLIC", None),
        ):
            apply(query, undo)
        lines = found()
        for expected in (
            "Role cloudsqlsuperuser: LOGIN",
            "Role cloudsqlsuperuser: REPLICATION",
            "Unexpected membership: pg_read_all_data to cloudsqlsuperuser",
            "Unexpected membership: pg_read_all_data to pg_checkpoint",
            "Unexpected membership: pg_read_all_data to pg_signal_backend",
            "Unexpected membership: cloudsqlsuperuser to cloudsqlagent",
            "Missing membership: cloudsqlsuperuser to cloudsqlagent",
            "createrole_self_grant override: postgres",
            "Role app_working: owner role already exists",
            "Database postgres: TEMPORARY granted to PUBLIC",
            "Unexpected membership: cloudsqlsuperuser to stranger",
            "Unexpected membership: cloudsqliamserviceaccount to stranger",
            "Database private: already exists",
        ):
            assert sum(line.startswith(expected) for line in lines) == 1
        assert len(lines) == 13
