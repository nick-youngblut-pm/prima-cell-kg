"""Use the authority suite's isolated multi-login database in disposable CI."""

import os
from dataclasses import replace
from uuid import uuid4

import pytest
from psycopg import errors

from prima_cell_kg.evidence_review import (
    Access,
    Agent,
    Batch,
    Claim,
    Problem,
    Readers,
    Review,
    check_access,
    record_review,
    review_rights,
    simulate_review,
    verify_review,
)
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import upgrade, verify_revision
from tests import test_authority
from tests.test_evidence_review import (
    BATCH,
    SOURCE,
    batch_for,
    inspect,
    reconstruct,
    reversed_mapping,
    unavailable,
)

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only"),
]
database = test_authority.database
logins = test_authority.logins
type Sessions = dict[str, test_authority.Connection]


@pytest.fixture(scope="module")
def sessions(logins: Sessions) -> Sessions:
    owner = logins["owner"]
    upgrade(owner, "protected", protected_admin=owner.info.user)
    verify_revision(owner, "protected")
    return logins


@pytest.fixture
def readers(sessions: Sessions, db: test_authority.Connection) -> Readers:
    upgrade(db, "working")
    verify_revision(db, "working")
    db.execute(
        """
        INSERT INTO source_release
        (artifact_id, resource, release_version, file_sha256, file_url,
         file_retrieved_at, partition_name, upstream_ids, lineage_complete)
        VALUES ('atlas', 'atlas', '1', %s, 'https://example.org/file', now(),
                'public', '{}', true)
        """,
        (SOURCE.file_sha256,),
    )
    db.execute("""
        INSERT INTO terms_observation
        (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
        VALUES ('atlas', 1, repeat('a',64), 'https://example.org/terms', now())
        """)
    db.execute("""
        INSERT INTO license_decision
        (artifact_id, terms_version, decision_version, evaluator, status, audience,
         effective_at, cost, permissions, providers, notices, required_controls)
        VALUES ('atlas', 1, 1, 'tester', 'approved', 'team', now(), 'free',
                ARRAY['commercial','model_use','model_transfer'], ARRAY['offline'], '{}', '{}')
        """)
    return Readers(db, sessions["owner"])


def approve(sessions: Sessions, readers: Readers, *, route: bool = True) -> Batch:
    access = Access(
        uuid4().hex,
        Agent(sessions["producer"].info.user, "original", "1", "a" * 64),
        Agent(sessions["reviewer"].info.user, "independent", "1", "b" * 64),
        "team",
        "offline",
        "synthetic",
        review_rights(readers.working, SOURCE, "team", "offline")[0],
        BATCH.access.seed,
    )
    sessions["approver"].execute(
        "SELECT authority.approve_scope(%s, %s, clock_timestamp() + interval '1 day')",
        (access.scope_id, access.policy_version),
    )
    if route:
        sessions["approver"].execute(
            "SELECT authority.allow_route(%s, 'model', 10, 0, 'meter', 60)",
            (access.scope_id,),
        )
    return replace(batch_for("agree", "link", "shift"), access=access)


def test_authenticated_complete_verdicts(sessions: Sessions, readers: Readers) -> None:
    owner = sessions["owner"]
    batch = approve(sessions, readers)
    check_access(readers, batch)
    record = simulate_review(batch, reconstruct, inspect)
    with pytest.raises(PermissionError, match="login"):
        record_review(sessions["producer"], readers, record)
    with pytest.raises(errors.InsufficientPrivilege):
        sessions["producer"].execute(
            "SELECT authority.record_verdict(%s, %s, 'batch', %s, 'accept', %s)",
            (
                batch.access.scope_id,
                batch.digest,
                batch.access.producer.login,
                record.digest,
            ),
        )
    with pytest.raises(PermissionError, match="Missing"):
        verify_review(readers, batch, record)
    record_review(sessions["reviewer"], readers, record)
    assert verify_review(readers, batch, record).individual == ("link", "shift")
    with pytest.raises(ValueError, match="staging"):
        verify_review(readers, replace(batch, staged_sha256="b" * 64), record)
    with pytest.raises(ValueError, match="staging"):
        verify_review(readers, approve(sessions, readers), record)
    with pytest.raises(PermissionError, match="conflicting"):
        record_review(sessions["reviewer"], readers, record)
    with owner.transaction(force_rollback=True):
        owner.execute(
            "UPDATE authority.principal SET enabled = false WHERE login = %s",
            (batch.access.reviewer.login,),
        )
        with pytest.raises(PermissionError, match="unavailable"):
            verify_review(readers, batch, record)
    with readers.working.transaction(force_rollback=True):
        readers.working.execute("""
            INSERT INTO terms_observation
            (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
            VALUES ('atlas', 2, repeat('b',64), 'https://example.org/new', now())
        """)
        with pytest.raises(PermissionError, match="Source"):
            verify_review(readers, batch, record)
    with owner.transaction(force_rollback=True):
        owner.execute(
            "UPDATE authority.scope SET held=true WHERE scope_id=%s",
            (batch.access.scope_id,),
        )
        with pytest.raises(PermissionError, match="unavailable"):
            verify_review(readers, batch, record)
    with owner.transaction(force_rollback=True):
        owner.execute(
            "UPDATE authority.scope SET approved_at=now()-interval '2 days', expires_at=now()-interval '1 day' WHERE scope_id=%s",
            (batch.access.scope_id,),
        )
        with pytest.raises(PermissionError, match="unavailable"):
            verify_review(readers, batch, record)
    with owner.transaction(force_rollback=True):
        owner.execute(
            "UPDATE authority.principal SET enabled=false WHERE duty='approver'"
        )
        with pytest.raises(PermissionError, match="unavailable"):
            verify_review(readers, batch, record)
    with owner.transaction(force_rollback=True):
        owner.execute("ALTER TABLE authority.verdict ENABLE ROW LEVEL SECURITY")
        owner.execute("ALTER TABLE authority.verdict FORCE ROW LEVEL SECURITY")
        with pytest.raises(PermissionError, match="unavailable"):
            verify_review(readers, batch, record)
    with readers.working.transaction(force_rollback=True):
        readers.working.execute("""
            INSERT INTO license_decision
            (artifact_id, terms_version, decision_version, evaluator, status, audience,
             effective_at, cost, permissions, providers, notices, required_controls)
            VALUES ('atlas', 1, 2, 'tester', 'approved', 'team', now(), 'free',
                    ARRAY['commercial','model_use','model_transfer'], ARRAY['offline'], '{}', '{}')
        """)
        with pytest.raises(PermissionError, match="Changed rights"):
            verify_review(readers, batch, record)
    # An additional conflicting decision must not be hidden by selecting accepts.
    sessions["reviewer"].execute(
        "SELECT authority.record_verdict(%s, %s, 'individual', %s, 'quarantine', %s)",
        (
            batch.access.scope_id,
            "e" * 64,
            batch.access.producer.login,
            record.digest,
        ),
    )
    with pytest.raises(PermissionError, match="conflicting"):
        verify_review(readers, batch, record)


def test_access_and_registered_signs(sessions: Sessions, readers: Readers) -> None:
    with pytest.raises(PermissionError):
        check_access(readers, approve(sessions, readers, route=False))
    batch = approve(sessions, readers)
    access = batch.access
    with pytest.raises(PermissionError, match="Source"):
        check_access(
            readers, replace(batch, access=replace(access, provider="another"))
        )
    with pytest.raises(PermissionError, match="unavailable"):
        check_access(
            readers,
            replace(
                batch,
                access=replace(
                    access, reviewer=replace(access.reviewer, prompt_sha256="0" * 64)
                ),
            ),
        )
    with pytest.raises(ValueError, match="sign rule"):
        check_access(
            readers,
            replace(batch, rows=(replace(batch.rows[0], sign_rule="optional"),)),
        )
    unsigned = replace(batch_for("missing"), access=access)
    record = simulate_review(unsigned, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, record)
    with pytest.raises(ValueError, match="Sign"):
        verify_review(readers, unsigned, record)


def test_partial_or_fabricated_record(sessions: Sessions, readers: Readers) -> None:
    owner = sessions["owner"]
    batch = approve(sessions, readers)
    record = simulate_review(batch, reconstruct, inspect)
    individual = record.verdicts()[-1][0]
    sessions["reviewer"].execute(
        "SELECT authority.record_verdict(%s, %s, 'individual', %s, 'accept', %s)",
        (batch.access.scope_id, individual, batch.access.producer.login, "f" * 64),
    )
    with pytest.raises(PermissionError, match="conflicting"):
        record_review(sessions["reviewer"], readers, record)
    assert owner.execute(
        "SELECT subject FROM authority.verdict WHERE scope_id = %s",
        (batch.access.scope_id,),
    ).fetchall() == [(individual,)]
    with pytest.raises(PermissionError, match="Missing"):
        verify_review(readers, batch, record)

    for subject, kind, decision in record.verdicts()[:-1]:
        sessions["reviewer"].execute(
            "SELECT authority.record_verdict(%s, %s, %s, %s, %s, %s)",
            (
                batch.access.scope_id,
                subject,
                kind,
                batch.access.producer.login,
                decision,
                record.digest,
            ),
        )
    # Every subject has an acceptance, but one pins a different external record.
    with pytest.raises(PermissionError, match="conflicting"):
        verify_review(readers, batch, record)


def test_quarantine_unsampled_ambiguity(sessions: Sessions, readers: Readers) -> None:
    batch = replace(BATCH, access=approve(sessions, readers).access)

    def disagree(source: Artifact, locator: str) -> Claim:
        claim = reconstruct(source, locator)
        if locator == "alias":
            return replace(claim, source_id="gamma")
        return claim

    record = simulate_review(batch, disagree, inspect)
    assert "alias" not in record.sample.selected
    record_review(sessions["reviewer"], readers, record)
    with pytest.raises(PermissionError, match="quarantined"):
        verify_review(readers, batch, record)

    removed = replace(
        batch,
        rows=tuple(row for row in batch.rows if row.row_id != "alias"),
        previous_records=(record.digest,),
    )
    renamed = replace(
        batch,
        staged_sha256="e" * 64,
        previous_records=(record.digest,),
        rows=tuple(
            replace(row, row_id="alias_2") if row.row_id == "alias" else row
            for row in batch.rows
        ),
    )
    for invalid in (removed, renamed):
        with pytest.raises(ValueError, match="Uncorrected disputed claims"):
            record_review(
                sessions["reviewer"],
                readers,
                simulate_review(invalid, reconstruct, inspect),
                previous=(record,),
            )
    corrected = replace(removed, staged_sha256="d" * 64)
    retry = simulate_review(corrected, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, retry, previous=(record,))
    assert verify_review(readers, corrected, retry, previous=(record,)) == retry.sample


def test_rejections_stay_on_record(sessions: Sessions, readers: Readers) -> None:
    original = replace(
        batch_for("agree", "contrary", "second", "original"),
        access=approve(sessions, readers).access,
    )
    batch = reversed_mapping(original)
    failed = simulate_review(batch, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, failed)
    with pytest.raises(PermissionError, match="Rejected"):
        verify_review(readers, batch, failed)
    history = (Review.decode(failed.encode(), failed.digest),)
    fixed = replace(original, previous_records=(failed.digest,))
    retry = simulate_review(fixed, reconstruct, inspect)
    with pytest.raises(ValueError, match="history"):
        verify_review(readers, fixed, retry)
    with pytest.raises(PermissionError, match="conflicting"):
        record_review(
            sessions["reviewer"],
            readers,
            simulate_review(original, reconstruct, inspect),
        )
    with pytest.raises(ValueError, match="Uncorrected review component"):
        record_review(
            sessions["reviewer"],
            readers,
            simulate_review(
                replace(batch, previous_records=(failed.digest,)), reconstruct, inspect
            ),
            previous=history,
        )
    with pytest.raises(PermissionError, match="access unavailable"):
        check_access(readers, replace(fixed, access=replace(fixed.access, seed="new")))
    with pytest.raises(ValueError, match="history"):
        record_review(
            sessions["reviewer"],
            readers,
            simulate_review(
                replace(fixed, previous_records=("a" * 64,)), reconstruct, inspect
            ),
            previous=history,
        )
    with pytest.raises(PermissionError, match="Missing"):
        verify_review(readers, fixed, retry, previous=history)
    record_review(sessions["reviewer"], readers, retry, previous=history)
    loaded = Review.decode(retry.encode(), retry.digest)
    assert verify_review(readers, fixed, loaded, previous=history) == retry.sample
    beyond = replace(fixed, previous_records=(failed.digest, retry.digest))
    with pytest.raises(ValueError, match="Cannot supersede"):
        record_review(
            sessions["reviewer"],
            readers,
            simulate_review(beyond, reconstruct, inspect),
            previous=(*history, retry),
        )


def test_component_and_source_rejections(sessions: Sessions, readers: Readers) -> None:
    batch = approve(sessions, readers)
    checked = simulate_review(batch, unavailable, inspect)
    issue = Problem(None, "systematic", "Adapter drops unmapped rows", "adapter")
    record = replace(checked, inspection=replace(checked.inspection, problems=(issue,)))
    assert record.verdicts()[0][2] == "reject"
    assert record.verdicts()[1][2] == "quarantine"
    assert Review.decode(record.encode(), record.digest) == record
    record_review(sessions["reviewer"], readers, record)
    with pytest.raises(PermissionError, match="Rejected"):
        verify_review(readers, batch, record)


def test_stale_reader_revision(sessions: Sessions, readers: Readers) -> None:
    batch = approve(sessions, readers)
    with readers.working.transaction(force_rollback=True):
        readers.working.execute(
            "UPDATE public.alembic_working SET version_num = 'w002_rights'"
        )
        with pytest.raises(RuntimeError):
            check_access(readers, batch)
    with readers.protected.transaction(force_rollback=True):
        readers.protected.execute(
            "UPDATE public.alembic_protected SET version_num = 'p000_base'"
        )
        with pytest.raises(RuntimeError):
            check_access(readers, batch)


def test_partial_patch_cannot_clear_systematic_error(
    sessions: Sessions, readers: Readers
) -> None:
    original = replace(BATCH, access=approve(sessions, readers).access)
    batch = reversed_mapping(original)
    failed = simulate_review(batch, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, failed)
    assert "agree" not in failed.sample.selected + failed.sample.individual
    partial = replace(
        batch,
        staged_sha256="e" * 64,
        previous_records=(failed.digest,),
        rows=(batch.rows[0], *original.rows[1:]),
    )
    retry = simulate_review(partial, reconstruct, inspect)
    assert retry.sample.selected == tuple(row.row_id for row in partial.rows)
    assert [p.row_id for p in retry.inspection.problems] == ["agree"]
    with pytest.raises(ValueError, match="Uncorrected review component"):
        record_review(sessions["reviewer"], readers, retry, previous=(failed,))
    # Even a new mapping digest does not clear a remaining source discrepancy.
    updated = replace(partial, mapping_sha256=original.mapping_sha256)
    still_wrong = simulate_review(updated, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, still_wrong, previous=(failed,))
    with pytest.raises(PermissionError, match="Rejected"):
        verify_review(readers, updated, still_wrong, previous=(failed,))


def direct_write(sessions: Sessions, record: Review) -> None:
    access = record.batch.access
    for subject, kind, decision in record.verdicts():
        sessions["reviewer"].execute(
            "SELECT authority.record_verdict(%s, %s, %s, %s, %s, %s)",
            (
                access.scope_id,
                subject,
                kind,
                access.producer.login,
                decision,
                record.digest,
            ),
        )


def test_retroactive_route(sessions: Sessions, readers: Readers) -> None:
    batch = approve(sessions, readers, route=False)
    record = simulate_review(batch, reconstruct, inspect)
    direct_write(sessions, record)
    sessions["approver"].execute(
        "SELECT authority.allow_route(%s, 'model', 10, 0, 'meter', 60)",
        (batch.access.scope_id,),
    )
    with pytest.raises(PermissionError, match="conflicting"):
        verify_review(readers, batch, record)


def test_invalid_intermediate_retry(sessions: Sessions, readers: Readers) -> None:
    fixed = approve(sessions, readers)
    broken = reversed_mapping(fixed)
    first = simulate_review(broken, reconstruct, inspect)
    middle = simulate_review(
        replace(broken, previous_records=(first.digest,)), reconstruct, inspect
    )
    final = simulate_review(
        replace(fixed, previous_records=(first.digest, middle.digest)),
        reconstruct,
        inspect,
    )
    for record in (first, middle, final):
        direct_write(sessions, record)
    with pytest.raises(ValueError, match="Uncorrected review component"):
        verify_review(readers, final.batch, final, previous=(first, middle))


def test_adapter_correction(sessions: Sessions, readers: Readers) -> None:
    initial = approve(sessions, readers)
    checked = simulate_review(initial, reconstruct, inspect)
    issue = Problem(None, "systematic", "Adapter drops rows", "adapter")
    failed = replace(checked, inspection=replace(checked.inspection, problems=(issue,)))
    record_review(sessions["reviewer"], readers, failed)
    same = replace(initial, previous_records=(failed.digest,))
    with pytest.raises(ValueError, match="Uncorrected review component"):
        record_review(
            sessions["reviewer"],
            readers,
            simulate_review(same, reconstruct, inspect),
            previous=(failed,),
        )
    fixed = replace(same, adapter_sha256="e" * 64)
    retry = simulate_review(fixed, reconstruct, inspect)
    record_review(sessions["reviewer"], readers, retry, previous=(failed,))
    assert verify_review(readers, fixed, retry, previous=(failed,)) == retry.sample


@pytest.mark.parametrize("changed_source", [True, False])
def test_unapproved_predecessor(
    sessions: Sessions, readers: Readers, changed_source: bool
) -> None:
    fixed = approve(sessions, readers)
    broken = reversed_mapping(fixed)
    failed = simulate_review(broken, reconstruct, inspect)
    if changed_source:
        invalid = replace(broken, source=replace(SOURCE, artifact_id="different"))
        message = "Changed source"
    else:
        invalid = replace(
            broken,
            rows=(replace(broken.rows[0], sign_rule="optional"), *broken.rows[1:]),
        )
        message = "Unregistered predicate"
    prior = replace(failed, batch=invalid)
    direct_write(sessions, prior)
    retry = simulate_review(
        replace(fixed, previous_records=(prior.digest,)), reconstruct, inspect
    )
    with pytest.raises(ValueError, match=message):
        record_review(sessions["reviewer"], readers, retry, previous=(prior,))
    direct_write(sessions, retry)
    with pytest.raises(ValueError, match=message):
        verify_review(readers, retry.batch, retry, previous=(prior,))


def test_reversed_verdict_order(sessions: Sessions, readers: Readers) -> None:
    original = approve(sessions, readers)
    failed = simulate_review(reversed_mapping(original), reconstruct, inspect)
    retry = simulate_review(
        replace(original, previous_records=(failed.digest,)), reconstruct, inspect
    )
    direct_write(sessions, retry)
    direct_write(sessions, failed)
    with pytest.raises(PermissionError, match="chronology"):
        verify_review(readers, retry.batch, retry, previous=(failed,))
