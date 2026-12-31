"""One disposable transaction domain, separate owners and restricted sessions."""

import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from time import monotonic, sleep
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.admission import admit
from prima_cell_kg.promotion import Request, Reviews, derive_profile
from prima_cell_kg.provision import PROTECTED, WORKING, Target
from prima_cell_kg.schema import Database
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests import test_development as dev
from tests import test_promotion_postgres as promotion
from tests.test_adapter_validation_postgres import approve_rules
from tests.test_evidence_review_postgres import Sessions

pytestmark = ledger.pytestmark
settings = dev.settings
pin = dev.pin


@contextmanager
def _closed(settings: Path, pin: Path) -> Iterator[tuple[Target, Database]]:
    pin.write_text(
        pin.read_text()
        .replace("w001_base", WORKING)
        .replace("p001_authority", PROTECTED)
        .replace("model-a", "original")
        .replace("model-b", "independent")
        .replace('"v1"', '"1"')
        .replace('"v2"', '"1"')
    )
    login = dev.plan(settings, pin)["sql"]["administrator"]
    with dev._database(settings, pin, "working", "working") as (working, db):
        name = db.info.dbname
        protected = replace(working, tier="authority")
        assert working.migrate(db) == WORKING
        with pytest.raises(PermissionError, match="Sealed"):
            working.stage_working(db)
        dev.assert_reset(db)
        db.close()
        with ledger.connect(name, login) as owner:
            assert protected.migrate(owner) == PROTECTED
            dev.assert_reset(owner)
            with (
                pytest.raises(errors.InsufficientPrivilege),
                protected._selected(owner),
            ):
                owner.execute("SELECT * FROM kg.evidence")
            dev.assert_reset(owner)
        with ledger.connect(name, login) as admin:
            with pytest.raises(PermissionError, match="Fresh"):
                working.prepare(admin)
            working.seal_private(admin)
        with ledger.connect(name, login) as writer:
            working.stage_working(writer)
            with pytest.raises(errors.InsufficientPrivilege), working._selected(writer):
                writer.execute("UPDATE authority.principal SET enabled=false")
            dev.assert_reset(writer)
        with ledger.connect(name, login) as owner:
            yield protected, owner


def _as_protected(target: Target, db: Database, query: str | sql.Composed) -> None:
    with target._selected(db):
        db.execute(query)


@pytest.mark.parametrize("creator", [False, True])
def test_closed_until_exact_grants(
    settings: Path,
    pin: Path,
    creator: bool,
    creator_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    if creator:
        monkeypatch.setenv("TEST_DATABASE_URL", creator_dsn)
        dev.opt_in(pin)
    logins = dev.expected_logins(settings)
    admins = dev.plan(settings, pin)["sql"]["roles"]
    with _closed(settings, pin) as (target, owner):
        with pytest.raises(PermissionError, match="enrollment"):
            target.grant_authority(owner)
        target.enroll(owner)
        dev.assert_closed(owner, logins)
        _as_protected(
            target,
            owner,
            "UPDATE authority.principal SET model_version='wrong' WHERE duty='producer'",
        )
        with pytest.raises(PermissionError, match="enrollment"):
            target.grant_authority(owner)
        _as_protected(
            target,
            owner,
            "UPDATE authority.principal SET model_version='1' WHERE duty='producer'",
        )
        # Reject privilege inheritance, role assumption and onward marker memberships.
        with psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True) as root:
            for role, member in (
                ("pg_read_all_data", logins["publication"]),
                (admins["protected"], logins["admission"]),
                (logins["approver"], logins["producer"]),
                ("pg_read_all_data", "cloudsqliamserviceaccount"),
            ):
                args = sql.Identifier(role), sql.Identifier(member)
                root.execute(sql.SQL("GRANT {} TO {}").format(*args))
                try:
                    with pytest.raises(PermissionError, match="membership"):
                        target.grant_authority(owner)
                finally:
                    root.execute(sql.SQL("REVOKE {} FROM {}").format(*args))
        for privilege, grantee in (
            (
                "EXECUTE ON FUNCTION authority.reserve",
                sql.Identifier(logins["reviewer"]),
            ),
            (
                "UPDATE(enabled) ON authority.principal",
                sql.Identifier(logins["admission"]),
            ),
            ("SELECT ON authority.principal", sql.SQL("PUBLIC")),
            ("SELECT ON authority.verdict", sql.Identifier(admins["working"])),
        ):
            _as_protected(
                target,
                owner,
                sql.SQL("GRANT {} TO {}").format(sql.SQL(privilege), grantee),
            )
            with pytest.raises(PermissionError, match="privileges"):
                target.grant_authority(owner)
            dev.assert_closed(owner, logins)
            with target._selected(owner):
                assert not owner.execute("SELECT * FROM rehearsal.publisher").fetchall()
            _as_protected(
                target,
                owner,
                sql.SQL("REVOKE {} FROM {}").format(sql.SQL(privilege), grantee),
            )
        assert target.grant_authority(owner) == PROTECTED
        dev.assert_reset(owner)
        with pytest.raises(errors.InsufficientPrivilege):
            owner.execute("SELECT * FROM authority.principal")
        dev.check_access(
            owner, logins, "protected", PROTECTED, set(dev.PROTECTED_FUNCTIONS)
        )
        for duty in dev.PROTECTED_FUNCTIONS:
            with ledger.connect(owner.info.dbname, logins[duty]) as db:
                for query in (
                    "UPDATE authority.principal SET enabled=false",
                    "DELETE FROM authority.verdict",
                    "DELETE FROM authority.reservation",
                    "DELETE FROM authority.promotion",
                    "INSERT INTO rehearsal.history DEFAULT VALUES",
                ):
                    with pytest.raises(errors.InsufficientPrivilege):
                        db.execute(query)
                for other in ("approver", "admission", "publication"):
                    if other != duty:
                        with pytest.raises(errors.InsufficientPrivilege):
                            db.execute(
                                sql.SQL("SET ROLE {}").format(
                                    sql.Identifier(logins[other])
                                )
                            )
                assert db.execute(
                    "SELECT has_table_privilege(c.oid,'INSERT') FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname='kg' AND c.relname='evidence'"
                ).fetchone() == (duty == "admission",)
                with pytest.raises(errors.InsufficientPrivilege):
                    db.execute("DELETE FROM kg.admission_batch")


def test_broker_cannot_release_its_reservation(settings: Path, pin: Path) -> None:
    logins = dev.expected_logins(settings)
    with _closed(settings, pin) as (target, owner), ExitStack() as stack:
        target.enroll(owner)
        target.grant_authority(owner)
        name = owner.info.dbname
        approver, broker, accountant = (
            stack.enter_context(ledger.connect(name, logins[duty]))
            for duty in ("approver", "broker", "accountant")
        )
        approver.execute(ledger.APPROVE, ("scope",))
        approver.execute(ledger.ALLOW, ("scope", "slurm", 10, 0))
        attempt = uuid4()
        request = ("scope", "v1", attempt, "slurm", ledger.HASH, 10, 0)
        for other in (accountant, approver):
            with pytest.raises(errors.InsufficientPrivilege):
                other.execute(ledger.RESERVE, request)
        assert broker.execute(ledger.RESERVE, request).fetchone() == (True,)
        (observed,) = broker.execute("SELECT clock_timestamp()").fetchall()

        def settle(db: Database, units: int, cancelled: bool) -> object:
            receipt = (attempt, "meter", "receipt", *observed, units, 0, cancelled)
            return db.execute(ledger.SETTLE, receipt).fetchone()

        for units, cancelled in ((5, False), (0, True)):
            with pytest.raises(errors.InsufficientPrivilege):
                settle(broker, units, cancelled)
        # No login can write the tables that decide what is still charged.
        for db in (broker, accountant, approver):
            for table in ("reservation", "receipt", "receipt_claim", "route", "scope"):
                for privilege in ("INSERT", "UPDATE", "DELETE", "TRUNCATE"):
                    assert db.execute(
                        "SELECT has_table_privilege(%s, %s)",
                        ("authority." + table, privilege),
                    ).fetchone() == (False,)
        # Of all installed functions only these two write either table.
        with psycopg.connect(os.environ["TEST_DATABASE_URL"], dbname=name) as root:
            assert root.execute(
                r"""SELECT pronamespace::regnamespace::text || '.' || proname FROM pg_proc
                    WHERE pronamespace NOT IN ('pg_catalog'::regnamespace,
                                               'information_schema'::regnamespace)
                      AND prosrc ~* '(insert\s+into|update|delete\s+from|truncate)\s+(only\s+|table\s+)*(authority\.)?(reservation|receipt)\M'
                    ORDER BY 1"""
            ).fetchall() == [("authority.reserve",), ("authority.settle",)]
        assert broker.execute(ledger.BALANCE, ("scope", "slurm")).fetchone() == (
            10,
            0,
            1,
        )
        assert settle(accountant, 0, True) == ("settled",)
        assert broker.execute(ledger.BALANCE, ("scope", "slurm")).fetchone() == (
            0,
            0,
            0,
        )


def _race(
    service: Database,
    revoker: Database,
    barrier: Database,
    run: Callable[[], int],
    table: str,
    pause: str,
) -> None:
    # Observe actual backend waits in both orders. Always release blockers
    # before joining the pool, even when an assertion fails.
    revoke = "UPDATE authority.principal SET enabled=false WHERE duty='reviewer'"
    with ThreadPoolExecutor(max_workers=2) as pool:
        with revoker.transaction():
            revoker.execute(revoke)
            denied = pool.submit(run)
            ledger.wait_for_lock(revoker, service)
        with pytest.raises(PermissionError):
            denied.result()
        assert barrier.execute(
            sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(*table.split(".")))
        ).fetchone() == (0,)
        revoker.execute(
            "UPDATE authority.principal SET enabled=true WHERE duty='reviewer'"
        )
        with barrier.transaction():
            barrier.execute(
                sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(
                    sql.Identifier(*pause.split("."))
                )
            )
            success = pool.submit(run)
            ledger.wait_for_lock(barrier, service)
            blocked = pool.submit(revoker.execute, revoke)
            until = monotonic() + 3
            while barrier.execute(
                "SELECT %s=ANY(pg_blocking_pids(%s))",
                (service.info.backend_pid, revoker.info.backend_pid),
            ).fetchone() != (True,):
                if monotonic() > until:
                    pytest.fail("Revocation did not wait on the service")
                sleep(0.01)
        assert success.result() == 1
        assert blocked.result().rowcount == 1
        assert revoker.execute(
            "SELECT enabled FROM authority.principal WHERE duty='reviewer'"
        ).fetchone() == (False,)


def test_commit_order(
    settings: Path, pin: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    logins = dev.expected_logins(settings)
    with _closed(settings, pin) as (target, owner), ExitStack() as stack:
        target.enroll(owner)
        target.grant_authority(owner)
        name = owner.info.dbname
        # Simulate the protected owner revoking enrollment across transactions.
        owner.execute("SET ROLE app_protected")
        # The CI administrator seeds synthetic inputs and holds test barriers.
        # Only the two service sessions run the operations under test.
        seed = stack.enter_context(
            psycopg.connect(
                os.environ["TEST_DATABASE_URL"], dbname=name, autocommit=True
            )
        )
        graph = {
            key: stack.enter_context(ledger.connect(name, logins[key]))
            for key in (
                "approver",
                "accountant",
                "broker",
                "reviewer",
                "admission",
                "publication",
            )
        }
        graph["owner"] = seed
        admission.seed_admission(seed)

        def reserve(sessions: Sessions, adapter: Adapter) -> None:
            approve_rules(sessions, adapter)
            # Under these grants only the broker can reserve.
            promotion.reserve(
                sessions | {"accountant": sessions["broker"]},
                adapter.run.scope_id,
                adapter.run.policy_version,
                10,
            )

        monkeypatch.setattr(admission, "approve_rules", reserve)
        attempt = promotion.prepare_pair(graph, monkeypatch, logins["producer"])
        writer = graph["admission"]
        _race(
            writer,
            owner,
            seed,
            lambda: admit(writer, *attempt),
            "kg.evidence",
            "kg.evidence",
        )
        assert seed.execute("SELECT count(*) FROM kg.admission_batch").fetchone() == (
            1,
        )
        assert seed.execute("SELECT count(*) FROM kg.evidence").fetchone() == (2,)
        assert seed.execute("SELECT reason FROM kg.admission_rejection").fetchall() == [
            ("ineligible",)
        ]
        owner.execute(
            "UPDATE authority.principal SET enabled=true WHERE duty='reviewer'"
        )
        reviews = (Reviews(*attempt[1:]),)
        scope = attempt[0].access.scope_id
        release = promotion.release(seed, tmp_path, "one")
        request = Request(release.manifest_sha256, 0)
        validation = promotion.validate(
            seed, release, reviews, request, derive_profile(seed, "one", uuid4())
        )
        # Development withholds the unattended permission from every login, so an
        # automatic request can only be refused under the provisioned grants.
        automatic = Request(release.manifest_sha256, 0, automatic=True)
        unapproved = promotion.validate(
            seed, release, reviews, automatic, derive_profile(seed, "one", uuid4())
        )
        for db in graph.values():
            if db is not seed:
                with pytest.raises(errors.InsufficientPrivilege):
                    db.execute(
                        "SELECT rehearsal.authorize(%s,%s,0,1,%s,%s,now()+interval '1 hour')",
                        (scope, automatic.digest, "a" * 64, "a" * 64),
                    )
        promotion.confirm(graph, scope, automatic.digest)
        with pytest.raises(errors.RaiseException, match="Missing approval"):
            promotion.publish(graph["publication"], release, unapproved, reviews)
        graph["approver"].execute(ledger.PROMOTE, (scope, request.digest))
        promotion.confirm(graph, scope, request.digest)
        publisher = graph["publication"]
        _race(
            publisher,
            owner,
            seed,
            lambda: promotion.publish(publisher, release, validation, reviews),
            "rehearsal.history",
            "snapshot_catalog.manifest",
        )
        assert owner.execute(
            "SELECT generation, snapshot_id FROM rehearsal.active"
        ).fetchall() == [(1, "one")]
