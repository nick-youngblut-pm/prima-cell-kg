from dataclasses import replace
from importlib.resources import files

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights

pytestmark = pytest.mark.postgres
type Database = psycopg.Connection[tuple[object, ...]]
ROOT = Artifact("root", "v1", "a" * 64)
USE = Use("team", frozenset({Operation.STORAGE}), notices=frozenset({"credit"}))


@pytest.fixture
def ledger(db: Database) -> Database:
    migration = files("prima_cell_kg").joinpath("migrations/002_rights.sql")
    db.execute(sql.SQL(migration.read_text()))
    return db


def source(db: Database, name: str, *parents: str, complete: bool = True) -> None:
    db.execute(
        """
        INSERT INTO source_release
        (artifact_id, resource, release_version, file_sha256, file_url,
         file_retrieved_at, partition_name, upstream_ids, lineage_complete)
        VALUES (%s, %s, 'v1', %s, 'https://example.org/file', now(), 'public', %s, %s)
        """,
        (name, name, ROOT.file_sha256, list(parents), complete),
    )


def terms(db: Database, name: str, version: int = 1) -> None:
    db.execute(
        """
        INSERT INTO terms_observation
        (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
        VALUES (%s, %s, %s, 'https://example.org/terms', now())
        """,
        (name, version, str(version) * 64),
    )


def decide(
    db: Database,
    name: str,
    *,
    revision: int = 1,
    version: int = 1,
    status: str = "approved",
    paid: bool = False,
    controls: tuple[str, ...] = (),
    providers: tuple[str, ...] = (),
) -> None:
    db.execute(
        """
        INSERT INTO license_decision
        (artifact_id, terms_version, decision_version, evaluator, status, audience,
         effective_at, cost, entitlement, permissions, providers, notices, required_controls)
        VALUES (%s, %s, %s, 'tester', %s, 'team', now(), %s, %s,
                ARRAY['commercial','storage','model_use','model_transfer'], %s, ARRAY['credit'], %s)
        """,
        (
            name,
            version,
            revision,
            status,
            "paid" if paid else "free",
            "plan" if paid else None,
            list(providers),
            list(controls),
        ),
    )


def test_current_rights_in_diamond(ledger: Database) -> None:
    for name, parents in (
        ("base", ()),
        ("left", ("base",)),
        ("right", ("base",)),
        ("root", ("left", "right")),
    ):
        source(ledger, name, *parents)
        terms(ledger, name)
        decide(ledger, name)
    result = assess_rights(ledger, ROOT, USE)
    assert result.allowed
    assert [row.artifact.artifact_id for row in result.findings] == [
        "base",
        "left",
        "right",
        "root",
    ]
    assert result.findings[0].notices == ("credit",)
    decide(ledger, "base", revision=2, status="denied")
    conflict = assess_rights(ledger, ROOT, USE)
    assert not conflict.allowed
    assert conflict.findings[0].reasons == ("status:denied",)

    terms(ledger, "base", 2)
    decide(ledger, "base", revision=3)
    stale = assess_rights(ledger, ROOT, USE)
    assert not stale.allowed
    assert stale.findings[0].terms_sha256 == "2" * 64
    assert stale.findings[0].reasons == ("missing_decision",)
    decide(ledger, "base", version=2, controls=("audit",))
    assert assess_rights(ledger, ROOT, USE).findings[0].reasons == ("unmet_controls",)
    assert assess_rights(
        ledger, ROOT, replace(USE, controls=frozenset({"audit"}))
    ).allowed


def test_pin_and_unresolved_conditions(ledger: Database) -> None:
    source(ledger, "root", complete=False)
    for pin in (
        replace(ROOT, release_version="v2"),
        replace(ROOT, file_sha256="b" * 64),
    ):
        assert assess_rights(ledger, pin, USE).findings[0].reasons == (
            "unknown_artifact",
        )
    assert "missing_terms" in assess_rights(ledger, ROOT, USE).findings[0].reasons
    terms(ledger, "root")
    decide(ledger, "root", paid=True)
    assert assess_rights(ledger, ROOT, replace(USE, notices=frozenset())).findings[
        0
    ].reasons == (
        "incomplete_lineage",
        "not_free",
        "missing_notice",
    )


def test_provider_must_be_permitted_by_every_input(ledger: Database) -> None:
    source(ledger, "base")
    source(ledger, "root", "base")
    terms(ledger, "base")
    terms(ledger, "root")
    decide(ledger, "base", providers=("alpha",))
    decide(ledger, "root", providers=("alpha", "beta"))
    use = replace(
        USE, provider="beta", operations=frozenset({Operation.MODEL_TRANSFER})
    )
    assert assess_rights(ledger, ROOT, use).findings[0].reasons == (
        "forbidden_provider",
    )
    assert assess_rights(ledger, ROOT, replace(use, provider="alpha")).allowed


def test_integrity(ledger: Database) -> None:
    for parent in ("missing", "root"):
        with pytest.raises(psycopg.errors.ForeignKeyViolation), ledger.transaction():
            source(ledger, "root", parent)
    source(ledger, "root")
    with pytest.raises(psycopg.errors.ForeignKeyViolation), ledger.transaction():
        terms(ledger, "root", 2)
    terms(ledger, "root")
    with pytest.raises(psycopg.errors.CheckViolation), ledger.transaction():
        decide(ledger, "root", controls=(" ",))
    decide(ledger, "root")
    with pytest.raises(psycopg.errors.CheckViolation), ledger.transaction():
        ledger.execute("DELETE FROM terms_observation")
    with pytest.raises(psycopg.errors.CheckViolation), ledger.transaction():
        ledger.execute("UPDATE license_decision SET status = 'denied'")
    with pytest.raises(psycopg.errors.CheckViolation), ledger.transaction():
        ledger.execute("TRUNCATE source_release CASCADE")
