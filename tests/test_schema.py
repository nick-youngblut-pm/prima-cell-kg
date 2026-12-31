"""Fresh databases, forward upgrades and verification on PostgreSQL 16."""

import os
from collections.abc import Iterator
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg import rights
from prima_cell_kg.authority import AUTHORITY_REVISION
from prima_cell_kg.schema import (
    Database,
    Target,
    head_revision,
    upgrade,
    verify_ledger,
    verify_revision,
)
from tests.test_rights_postgres import ROOT, USE, decide, source, terms


@pytest.fixture
def empty_db() -> Iterator[Database]:
    """Only the disposable test cluster's setup role needs CREATEDB."""
    name = "empty_" + uuid4().hex
    dsn = os.environ["TEST_DATABASE_URL"]
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with psycopg.connect(dsn, dbname=name) as connection:
                yield connection
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


def test_histories_packaged() -> None:
    assert head_revision("working").startswith("w")
    assert head_revision("protected") == AUTHORITY_REVISION
    assert head_revision("serving").startswith("s")


@pytest.mark.postgres
@pytest.mark.parametrize("target", ["working", "protected", "serving"])
def test_empty_target(empty_db: Database, target: Target) -> None:
    db = empty_db
    with pytest.raises(RuntimeError):
        verify_revision(db, target)
    admin = db.info.user if target == "protected" else None
    if admin:
        with pytest.raises(PermissionError):
            upgrade(db, target, protected_admin="wrong-role")
    actual = upgrade(db, target, protected_admin=admin)
    db.commit()
    assert verify_revision(db, target) == head_revision(target) == actual
    assert upgrade(db, target, protected_admin=admin) == actual
    assert db.execute("""SELECT relname FROM pg_class WHERE relname IN
        ('alembic_working','alembic_protected','alembic_serving')""").fetchall() == [
        (f"alembic_{target}",)
    ]
    with pytest.raises(RuntimeError, match="separate"):
        upgrade(db, "working" if target == "serving" else "serving")
    with pytest.raises(RuntimeError):
        verify_revision(db, target, "unknown")


@pytest.mark.postgres
def test_seeded_upgrade(empty_db: Database) -> None:
    db = empty_db
    upgrade(db, "working", "w001_base")
    source(db, "root")
    terms(db, "root")
    decide(db, "root")
    snapshot = """SELECT s.*, t.*, d.* FROM source_release s
        JOIN terms_observation t USING (artifact_id)
        JOIN license_decision d USING (artifact_id, terms_version)"""
    before = db.execute(snapshot).fetchall()
    db.commit()
    assert verify_revision(db, "working", "w001_base") == "w001_base"
    with pytest.raises(RuntimeError):
        verify_revision(db, "working")
    assert db.execute("SELECT to_regclass('source_release_upstream')").fetchone() == (
        None,
    )
    upgrade(db, "working")
    db.commit()
    verify_revision(db, "working")
    assert db.execute(snapshot).fetchall() == before
    assert rights.assess_rights(db, ROOT, USE).allowed
    assert db.execute(
        "SELECT to_regclass('source_release_upstream') IS NOT NULL"
    ).fetchone() == (True,)
    with pytest.raises(psycopg.errors.UniqueViolation), db.transaction():
        source(db, "root")
    with pytest.raises(RuntimeError):
        upgrade(db, "working", "w001_base")
    db.execute("UPDATE public.alembic_working SET version_num=''")
    with pytest.raises(RuntimeError, match="Unsupported revision"):
        upgrade(db, "working")
    db.execute("UPDATE public.alembic_working SET version_num='future'")
    with pytest.raises(RuntimeError):
        upgrade(db, "working")
    with pytest.raises(RuntimeError):
        verify_revision(db, "working")


@pytest.mark.postgres
def test_protected_requires_both_roles(db: Database) -> None:
    with pytest.raises(PermissionError):
        upgrade(db, "protected")
    login = db.info.user
    db.execute("CREATE ROLE schema_test_alternate NOLOGIN")
    db.execute("SET LOCAL ROLE schema_test_alternate")
    for claimed in (login, "schema_test_alternate"):
        with pytest.raises(PermissionError):
            upgrade(db, "protected", protected_admin=claimed)


@pytest.mark.postgres
def test_stale_snapshot_cannot_mix_histories(empty_db: Database) -> None:
    db = empty_db
    db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
    db.execute("SELECT 1 FROM pg_catalog.pg_class LIMIT 1")
    with psycopg.connect(
        os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
    ) as other:
        upgrade(other, "serving")
    with pytest.raises(RuntimeError, match="READ COMMITTED"):
        upgrade(db, "working")
    db.rollback()
    verify_revision(db, "serving")
    with pytest.raises(RuntimeError, match="separate"):
        upgrade(db, "working")


@pytest.mark.postgres
@pytest.mark.parametrize(
    "change",
    [
        "UPDATE alembic_working SET version_num='future'",
        "INSERT INTO alembic_working VALUES ('future')",
        "DELETE FROM alembic_working",
    ],
)
def test_revision_changes_between_preflight_and_assessment(
    empty_db: Database,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    db = empty_db
    upgrade(db, "working", "w002_rights")
    source(db, "root")
    terms(db, "root")
    decide(db, "root")
    db.commit()
    assert rights.assess_rights(db, ROOT, USE).allowed

    def change_after_verify(connection: Database, namespace: str) -> str:
        checked = verify_ledger(connection, namespace)
        with psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
        ) as other:
            other.execute(sql.SQL(change))
        return checked

    monkeypatch.setattr(rights, "verify_ledger", change_after_verify)
    with pytest.raises(RuntimeError, match="ledger revision"):
        rights.assess_rights(db, ROOT, USE)


@pytest.mark.postgres
@pytest.mark.parametrize("visible", [True, False])
def test_revision_security_is_a_hold(db: Database, visible: bool) -> None:
    upgrade(db, "working", "w002_rights")
    source(db, "root")
    terms(db, "root")
    decide(db, "root")
    db.execute("INSERT INTO alembic_working VALUES ('future')")
    db.execute("CREATE ROLE revision_reader NOLOGIN")
    db.execute(
        "GRANT SELECT ON alembic_working, source_release, terms_observation, license_decision TO revision_reader"
    )
    db.execute("ALTER TABLE alembic_working ENABLE ROW LEVEL SECURITY")
    if visible:
        db.execute(
            "CREATE POLICY expected_only ON alembic_working USING (version_num='w002_rights')"
        )
    db.execute("SET LOCAL ROLE revision_reader")
    assert len(db.execute("SELECT * FROM alembic_working").fetchall()) == int(visible)
    with pytest.raises(RuntimeError, match="row security"):
        verify_revision(db, "working", "w002_rights")
    result = rights.assess_rights(db, ROOT, USE)
    assert not result.allowed
    assert result.findings[0].reasons == ("ledger_visibility_unverified",)


@pytest.mark.postgres
def test_search_path_must_match_requested_namespace(db: Database) -> None:
    db.execute('CREATE SCHEMA "$user"')
    db.execute(
        sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(db.info.user))
    )
    with pytest.raises(RuntimeError, match="search path"):
        upgrade(db, "working", "w002_rights", namespace="$user")
    assert db.execute(
        "SELECT count(*) FROM pg_class WHERE relname IN ('source_release', 'alembic_working')"
    ).fetchone() == (0,)
