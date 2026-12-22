from dataclasses import replace
from datetime import UTC

import psycopg
import pytest

from prima_cell_kg import rights
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import upgrade

pytestmark = pytest.mark.postgres
type Database = psycopg.Connection[tuple[object, ...]]
ROOT = Artifact("root", "v1", "a" * 64)
USE = Use("team", frozenset({Operation.STORAGE}), notices=frozenset({"credit"}))


@pytest.fixture
def ledger(db: Database) -> Database:
    upgrade(db, "working", "w002_rights")
    return db


def source(
    db: Database,
    name: str,
    *parents: str,
    complete: bool = True,
    partition: str = "public",
) -> None:
    db.execute(
        """
        INSERT INTO source_release
        (artifact_id, resource, release_version, file_sha256, file_url,
         file_retrieved_at, partition_name, upstream_ids, lineage_complete)
        VALUES (%s, %s, 'v1', %s, 'https://example.org/file', now(), %s, %s, %s)
        """,
        (name, name, ROOT.file_sha256, partition, list(parents), complete),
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
    audience: str = "team",
    controls: tuple[str, ...] = (),
    providers: tuple[str, ...] = (),
) -> None:
    db.execute(
        """
        INSERT INTO license_decision
        (artifact_id, terms_version, decision_version, evaluator, status, audience,
         effective_at, cost, entitlement, permissions, providers, notices, required_controls)
        VALUES (%s, %s, %s, 'tester', %s, %s, now(), %s, %s,
                ARRAY['commercial','storage','model_use','model_transfer'], %s, ARRAY['credit'], %s)
        """,
        (
            name,
            version,
            revision,
            status,
            audience,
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
    assert result.checked_at is not None and result.checked_at.tzinfo is UTC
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


def test_replacement_changes_audience_for_all_dependents(ledger: Database) -> None:
    source(ledger, "base", partition="proprietary")
    source(ledger, "root", "base")
    for name in ("base", "root"):
        terms(ledger, name)
        decide(ledger, name)
    assert assess_rights(ledger, ROOT, USE).findings[0].reasons == (
        "restricted_partition",
    )
    use = replace(USE, include_proprietary=True)
    assert assess_rights(ledger, ROOT, use).allowed
    decide(ledger, "base", revision=2, audience="other")
    assert assess_rights(ledger, ROOT, use).findings[0].reasons == ("wrong_audience",)


def test_filtered_ledger_cannot_reveal_stale_grant(ledger: Database) -> None:
    source(ledger, "root")
    terms(ledger, "root")
    decide(ledger, "root")
    decide(ledger, "root", revision=2, status="suspended")
    ledger.execute("CREATE ROLE rights_test_reader NOLOGIN")
    ledger.execute(
        "GRANT SELECT ON source_release, terms_observation, license_decision, alembic_working TO rights_test_reader"
    )
    ledger.execute("ALTER TABLE license_decision ENABLE ROW LEVEL SECURITY")
    ledger.execute(
        "CREATE POLICY old_only ON license_decision FOR SELECT USING (decision_version = 1)"
    )
    ledger.execute("SET LOCAL ROLE rights_test_reader")
    assert ledger.execute(
        "SELECT decision_version FROM license_decision"
    ).fetchall() == [(1,)]
    for allow_all in (False, True):
        if allow_all:
            ledger.execute("RESET ROLE")
            ledger.execute("ALTER POLICY old_only ON license_decision USING (true)")
            ledger.execute("SET LOCAL ROLE rights_test_reader")
        result = assess_rights(ledger, ROOT, USE)
        assert not result.allowed
        assert result.findings[0].reasons == ("ledger_visibility_unverified",)


def test_overflow_never_returns_a_partial_approval(
    ledger: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    source(ledger, "base")
    source(ledger, "root", "base")
    for name in ("base", "root"):
        terms(ledger, name)
        decide(ledger, name)
    monkeypatch.setattr(rights, "MAX_ARTIFACTS", 2)
    assert assess_rights(ledger, ROOT, USE).allowed
    monkeypatch.setattr(rights, "MAX_ARTIFACTS", 1)
    result = assess_rights(ledger, ROOT, USE)
    assert not result.allowed
    assert result.findings[0].reasons == ("closure_too_large",)


def test_staging_parent_cannot_satisfy_ledger_reference(ledger: Database) -> None:
    ledger.execute("CREATE TEMP TABLE source_release (artifact_id text)")
    ledger.execute("INSERT INTO source_release VALUES ('staged')")
    with pytest.raises(psycopg.errors.ForeignKeyViolation), ledger.transaction():
        ledger.execute(
            """
            INSERT INTO public.source_release
            (artifact_id, resource, release_version, file_sha256, file_url,
             file_retrieved_at, partition_name, upstream_ids, lineage_complete)
            VALUES ('root', 'root', 'v1', %s, 'https://example.org/file', now(),
                    'public', ARRAY['staged'], true)
            """,
            (ROOT.file_sha256,),
        )


def test_dangling_parent_after_partial_restore_denies_use(ledger: Database) -> None:
    ledger.execute("ALTER TABLE source_release DISABLE TRIGGER check_rights_parents")
    source(ledger, "root", "missing")
    ledger.execute("ALTER TABLE source_release ENABLE TRIGGER check_rights_parents")
    terms(ledger, "root")
    decide(ledger, "root")
    result = assess_rights(ledger, ROOT, USE)
    assert not result.allowed
    assert result.findings[0].reasons == ("missing_input:missing",)


def test_staging_tables_do_not_replace_authoritative_reads(ledger: Database) -> None:
    source(ledger, "root")
    terms(ledger, "root")
    decide(ledger, "root")
    decide(ledger, "root", revision=2, status="suspended")
    ledger.execute(
        "CREATE TEMP TABLE license_decision AS SELECT * FROM public.license_decision WHERE decision_version = 1"
    )
    assert assess_rights(ledger, ROOT, USE).findings[0].reasons == ("status:suspended",)


def test_custom_ledger_is_independent_of_public(ledger: Database) -> None:
    source(ledger, "base")
    source(ledger, "root")
    terms(ledger, "root")
    decide(ledger, "root")

    ledger.execute('CREATE SCHEMA "Ledger"')
    ledger.execute('SET LOCAL search_path TO "Ledger"')
    upgrade(ledger, "working", "w002_rights", namespace="Ledger")
    with pytest.raises(psycopg.errors.ForeignKeyViolation), ledger.transaction():
        source(ledger, "root", "base")
    source(ledger, "root")
    terms(ledger, "root")
    decide(ledger, "root", status="suspended")

    assert assess_rights(ledger, ROOT, USE).allowed
    ledger.execute("CREATE ROLE custom_reader NOLOGIN")
    ledger.execute('GRANT USAGE ON SCHEMA "Ledger" TO custom_reader')
    ledger.execute(
        "GRANT SELECT ON source_release, terms_observation, license_decision, alembic_working TO custom_reader"
    )
    ledger.execute("SET LOCAL ROLE custom_reader")
    result = assess_rights(ledger, ROOT, USE, schema="Ledger")
    assert result.findings[0].reasons == ("status:suspended",)


@pytest.mark.parametrize("custom", [False, True])
def test_unversioned_or_future_ledger_cannot_approve(
    ledger: Database, custom: bool
) -> None:
    namespace = "public"
    if custom:
        namespace = "Ledger"
        ledger.execute('CREATE SCHEMA "Ledger"')
        upgrade(ledger, "working", "w002_rights", namespace=namespace)
        ledger.execute('SET LOCAL search_path TO "Ledger"')
    source(ledger, "root")
    terms(ledger, "root")
    decide(ledger, "root")
    assert assess_rights(ledger, ROOT, USE, schema=namespace).allowed
    ledger.execute("UPDATE alembic_working SET version_num='future'")
    with pytest.raises(RuntimeError, match="ledger revision"):
        assess_rights(ledger, ROOT, USE, schema=namespace)
    ledger.execute("DROP TABLE alembic_working")
    with pytest.raises(RuntimeError, match="ledger revision"):
        assess_rights(ledger, ROOT, USE, schema=namespace)
