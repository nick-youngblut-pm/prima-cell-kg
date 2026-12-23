"""One disposable transaction domain, independent owners and restricted sessions."""

import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from time import monotonic, sleep

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.admission import admit
from prima_cell_kg.promotion import Request, Reviews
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
    admins = dev.expected_logins(pin, "administrators")
    with dev._database(settings, pin, "working", "working") as (working, db):
        name = db.info.dbname
        protected = replace(working, tier="authority")
        assert working.migrate(db) == WORKING
        with pytest.raises(PermissionError, match="Sealed"):
            working.stage_working(db)
        db.close()
        with ledger.connect(name, admins["protected"]) as owner:
            assert protected.migrate(owner) == PROTECTED
            with pytest.raises(errors.InsufficientPrivilege):
                owner.execute("SELECT * FROM kg.evidence")
        with ledger.connect(name, admins["provisioner"]) as admin:
            with pytest.raises(PermissionError, match="Fresh"):
                working.prepare(admin)
            working.seal_private(admin)
        with ledger.connect(name, admins["working"]) as writer:
            working.stage_working(writer)
            with pytest.raises(errors.InsufficientPrivilege):
                writer.execute("UPDATE authority.principal SET enabled=false")
        with ledger.connect(name, admins["protected"]) as owner:
            yield protected, owner


def _enroll(target: Target, owner: Database) -> None:
    config = dev.plan(target.settings, target.owner_pin)["sql"]
    for duty, login in config["principals"].items():
        model = config["models"].get(duty, {})
        owner.execute(
            "SELECT authority.enroll(%s,%s,%s,%s)",
            (login, duty, model.get("name"), model.get("version")),
        )


def test_closed_until_exact_grants(settings: Path, pin: Path) -> None:
    logins = dev.expected_logins(settings)
    admins = dev.expected_logins(pin, "administrators")
    with _closed(settings, pin) as (target, owner):
        with pytest.raises(PermissionError, match="enrollment"):
            target.grant_authority(owner)
        _enroll(target, owner)
        owner.execute(
            "UPDATE authority.principal SET model_version='wrong' WHERE duty='producer'"
        )
        with pytest.raises(PermissionError, match="enrollment"):
            target.grant_authority(owner)
        owner.execute(
            "UPDATE authority.principal SET model_version='1' WHERE duty='producer'"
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
            owner.execute(sql.SQL("GRANT {} TO {}").format(sql.SQL(privilege), grantee))
            with pytest.raises(PermissionError, match="privileges"):
                target.grant_authority(owner)
            dev.assert_closed(owner, logins)
            assert not owner.execute("SELECT * FROM rehearsal.publisher").fetchall()
            owner.execute(
                sql.SQL("REVOKE {} FROM {}").format(sql.SQL(privilege), grantee)
            )
        assert target.grant_authority(owner) == PROTECTED
        dev.check_access(
            owner,
            {k: v for k, v in logins.items() if k not in {"admission", "publication"}},
            "protected",
            PROTECTED,
            {"approver", "reviewer", "accountant"},
        )
        for duty in (
            "admission",
            "publication",
            "approver",
            "reviewer",
            "accountant",
            "working",
        ):
            with ledger.connect(owner.info.dbname, (logins | admins)[duty]) as db:
                for query in (
                    "UPDATE authority.principal SET enabled=false",
                    "DELETE FROM authority.verdict",
                    "DELETE FROM authority.reservation",
                    "DELETE FROM authority.promotion",
                    "INSERT INTO rehearsal.history DEFAULT VALUES",
                    "CREATE TABLE public.extra (id int)",
                    "CREATE TEMP TABLE extra (id int)",
                    "CREATE SCHEMA extra",
                ):
                    with pytest.raises(errors.InsufficientPrivilege):
                        db.execute(query)
                for other in (
                    "protected",
                    "working",
                    "provisioner",
                    "approver",
                    "admission",
                    "publication",
                ):
                    if other != duty:
                        with pytest.raises(errors.InsufficientPrivilege):
                            db.execute(
                                sql.SQL("SET ROLE {}").format(
                                    sql.Identifier((logins | admins)[other])
                                )
                            )
                if duty != "working":
                    assert db.execute(
                        "SELECT has_table_privilege(c.oid,'INSERT') FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname='kg' AND c.relname='evidence'"
                    ).fetchone() == (duty == "admission",)
                    with pytest.raises(errors.InsufficientPrivilege):
                        db.execute("DELETE FROM kg.admission_batch")
                if duty in ("admission", "publication"):
                    for function in (
                        "approve_scope",
                        "reserve",
                        "settle",
                        "record_verdict",
                        "approve_candidate",
                        "enroll",
                    ):
                        assert db.execute(
                            "SELECT has_function_privilege(%s::regproc::oid,'EXECUTE')",
                            ("authority." + function,),
                        ).fetchone() == (False,)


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
        _enroll(target, owner)
        target.grant_authority(owner)
        name = owner.info.dbname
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
                "reviewer",
                "admission",
                "publication",
            )
        }
        graph["owner"] = seed
        admission.seed_admission(seed)

        def reserve(sessions: Sessions, adapter: Adapter) -> None:
            approve_rules(sessions, adapter)
            promotion.reserve(
                sessions, adapter.run.scope_id, adapter.run.policy_version, 10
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
            seed, release, reviews, request, promotion.profile()
        )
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
