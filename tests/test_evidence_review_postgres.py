"""Use the authority suite's isolated multi-login database in disposable CI."""

import os
from collections.abc import Callable
from dataclasses import replace
from functools import wraps
from pathlib import Path
from traceback import extract_tb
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
    check_access,
    record_review,
    review_rights,
    simulate_review,
    verify_review,
)
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import upgrade, verify_revision
from tests import test_authority
from tests.test_evidence_review import BATCH, SOURCE, batch_for, inspect, reconstruct
from tools.public_check import violation

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only"),
]
logins = test_authority.logins
type Sessions = dict[str, test_authority.Connection]


def diagnostic[**P, R](function: Callable[P, R]) -> Callable[P, R]:
    @wraps(function)
    def run(*args: P.args, **kwargs: P.kwargs) -> R:
        try:
            return function(*args, **kwargs)
        except Exception as error:
            summary = os.getenv("GITHUB_STEP_SUMMARY")
            if summary:
                with Path(summary).open("a") as output:
                    for frame in extract_tb(error.__traceback__):
                        name = Path(frame.filename).name
                        if name in {
                            "test_evidence_review_postgres.py",
                            "evidence_review.py",
                            "test_evidence_review.py",
                        }:
                            label = f"{name} assertion number {frame.lineno}"
                            if not violation(label.encode()):
                                print(label, file=output)
            raise

    return run


@pytest.fixture(scope="module")
@diagnostic
def sessions(logins: Sessions) -> Sessions:
    owner = logins["owner"]
    upgrade(owner, "protected", protected_admin=owner.info.user)
    verify_revision(owner, "protected")
    return logins


@pytest.fixture
@diagnostic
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
        review_rights(readers.working, SOURCE, "team", "offline"),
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


@diagnostic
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
    with pytest.raises(errors.UniqueViolation):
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
    # An additional conflicting decision must not be hidden by selecting accepts.
    sessions["reviewer"].execute(
        "SELECT authority.record_verdict(%s, %s, 'individual', %s, 'reject', %s)",
        (
            batch.access.scope_id,
            batch.digest,
            batch.access.producer.login,
            record.digest,
        ),
    )
    with pytest.raises(PermissionError, match="conflicting"):
        verify_review(readers, batch, record)


@diagnostic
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


@diagnostic
def test_partial_or_fabricated_record(sessions: Sessions, readers: Readers) -> None:
    owner = sessions["owner"]
    batch = approve(sessions, readers)
    record = simulate_review(batch, reconstruct, inspect)
    individual = record.verdicts()[-1][0]
    sessions["reviewer"].execute(
        "SELECT authority.record_verdict(%s, %s, 'individual', %s, 'accept', %s)",
        (batch.access.scope_id, individual, batch.access.producer.login, "f" * 64),
    )
    with pytest.raises(errors.UniqueViolation):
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


@diagnostic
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


@diagnostic
def test_rejections_stay_on_record(sessions: Sessions, readers: Readers) -> None:
    batch = approve(sessions, readers)
    record = simulate_review(batch, reconstruct, inspect)
    error = Problem(
        record.sample.selected[0], "systematic", "Mapping reverses all pairs"
    )
    failed = replace(record, inspection=replace(record.inspection, problems=(error,)))
    record_review(sessions["reviewer"], readers, failed)
    with pytest.raises(PermissionError, match="Rejected"):
        verify_review(readers, batch, failed)
    with pytest.raises(PermissionError, match="conflicting"):
        verify_review(readers, batch, record)
    fixed = replace(batch, mapping_sha256="a" * 64, previous_records=(failed.digest,))
    retry = simulate_review(fixed, reconstruct, inspect)
    with pytest.raises(PermissionError, match="Missing"):
        verify_review(readers, fixed, retry)
    record_review(sessions["reviewer"], readers, retry)
    assert verify_review(readers, fixed, retry) == retry.sample


@diagnostic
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
