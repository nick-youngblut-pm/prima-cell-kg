"""Exercise both reviewer records and the independent rules pin in disposable CI."""

from dataclasses import replace
from inspect import getsource

import pytest
from psycopg import errors

from prima_cell_kg.adapter_validation import (
    Adapter,
    CodeReview,
    KnownAnswer,
    record_adapter_evidence,
    record_code_review,
    verify_adapter,
)
from prima_cell_kg.checkpoint import Manifest, Notes
from prima_cell_kg.evidence_review import (
    Problem,
    Readers,
    Review,
    record_review,
    simulate_review,
)
from prima_cell_kg.schema import verify_revision
from tests import test_authority
from tests import test_evidence_review_postgres as ledger
from tests.test_adapter_validation import broken, evaluate, implementation, stage
from tests.test_evidence_review import inspect, reconstruct

pytestmark = ledger.pytestmark
database = test_authority.database
logins = test_authority.logins
sessions = ledger.sessions
readers = ledger.readers


@pytest.fixture(autouse=True)
def verify_approver(sessions: ledger.Sessions) -> None:
    verify_revision(sessions["approver"], "protected")


def approve_rules(db: ledger.Sessions, adapter: Adapter) -> None:
    db["approver"].execute(
        "SELECT authority.approve_scope(%s, %s, clock_timestamp() + interval '1 day')",
        (adapter.rules_scope, adapter.rules_policy),
    )


def checkpoint(code: CodeReview, evidence: Review) -> Manifest:
    return Manifest(code.adapter.run, Notes(reviews=(code.digest, evidence.digest)))


def test_same_run_requires_both_reviews(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    batch = stage(batch, adapter)
    code = evaluate(adapter, batch)
    evidence = simulate_review(batch, reconstruct, inspect)
    manifest = checkpoint(code, evidence)
    with pytest.raises(PermissionError, match="login"):
        record_code_review(sessions["producer"], readers, batch, code)
    record_adapter_evidence(reviewer, readers, adapter, evidence)
    with pytest.raises(PermissionError, match="code"):
        verify_adapter(readers, manifest, adapter, batch, code, evidence)
    record_code_review(reviewer, readers, batch, code, recorded_evidence=evidence)
    assert (
        verify_adapter(readers, manifest, adapter, batch, code, evidence)
        == evidence.sample
    )
    for reviews in ((code.digest,), (evidence.digest,)):
        with pytest.raises(ValueError, match="run record"):
            verify_adapter(
                readers,
                replace(manifest, notes=Notes(reviews=reviews)),
                adapter,
                batch,
                code,
                evidence,
            )
    for changed in (
        replace(adapter, source=adapter.source + b"\n"),
        replace(adapter, run=replace(adapter.run, image_digest="b" * 64)),
    ):
        with pytest.raises(ValueError, match="Stale"):
            verify_adapter(readers, manifest, changed, batch, code, evidence)
    forged = replace(code, reason="Different rationale")
    with pytest.raises(PermissionError, match="code"):
        verify_adapter(
            readers, checkpoint(forged, evidence), adapter, batch, forged, evidence
        )
    with pytest.raises(ValueError, match="staging"):
        verify_adapter(
            readers,
            manifest,
            adapter,
            replace(batch, staged_sha256="c" * 64),
            code,
            evidence,
        )
    reviewer.execute(
        "SELECT authority.record_verdict(%s, %s, 'batch', %s, 'reject', %s)",
        (adapter.rules_scope, code.subject, code.access.producer.login, code.digest),
    )
    with pytest.raises(PermissionError, match="conflicting"):
        verify_adapter(readers, manifest, adapter, batch, code, evidence)


def test_evidence_first_requires_corrected_source(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    corrected = implementation(batch)
    original = replace(corrected, source=getsource(broken).encode())
    approve_rules(sessions, original)
    batch = stage(batch, original)
    first = simulate_review(batch, reconstruct, inspect)
    problem = Problem(None, "systematic", "Adapter drops inhibition", "adapter")
    failed = replace(first, inspection=replace(first.inspection, problems=(problem,)))
    record_adapter_evidence(reviewer, readers, original, failed)
    conflicting = replace(
        evaluate(original, batch),
        result=KnownAnswer(original.digest, original.expected_output),
    )
    with pytest.raises(PermissionError, match="Evidence rejected"):
        record_code_review(
            reviewer, readers, batch, conflicting, recorded_evidence=failed
        )

    easier = replace(original, known_input=b"activate", expected_output=b"1")
    omitted = stage(batch, easier)
    with pytest.raises(PermissionError, match="Omitted"):
        record_code_review(reviewer, readers, omitted, evaluate(easier, omitted))
    retry = replace(omitted, previous_records=(failed.digest,))
    code = evaluate(easier, retry)
    assert code.verdict == "accept"
    attempt = simulate_review(retry, reconstruct, inspect)
    with pytest.raises(ValueError, match="Uncorrected"):
        record_adapter_evidence(
            reviewer,
            readers,
            easier,
            attempt,
            previous=(failed,),
            previous_adapters=(original,),
        )
    with pytest.raises(ValueError, match="Uncorrected"):
        record_code_review(
            reviewer,
            readers,
            retry,
            code,
            previous=(failed,),
            previous_adapters=(original,),
        )
    assert (
        readers.protected.execute(
            "SELECT 1 FROM authority.verdict WHERE scope_id = %s",
            (original.rules_scope,),
        ).fetchall()
        == []
    )
    assert readers.protected.execute(
        "SELECT DISTINCT record_digest FROM authority.verdict WHERE scope_id = %s",
        (original.run.scope_id,),
    ).fetchall() == [(failed.digest,)]

    changed = corrected
    batch = stage(retry, changed)
    code = evaluate(changed, batch)
    evidence = simulate_review(batch, reconstruct, inspect)
    manifest = Manifest(
        original.run, Notes(reviews=(failed.digest, code.digest, evidence.digest))
    )
    with pytest.raises(PermissionError, match="code"):
        record_adapter_evidence(
            reviewer,
            readers,
            changed,
            evidence,
            previous=(failed,),
            previous_adapters=(original,),
        )
    with pytest.raises(PermissionError, match="code"):
        record_adapter_evidence(
            reviewer,
            readers,
            changed,
            evidence,
            code=code,
            previous=(failed,),
            previous_adapters=(original,),
        )
    record_code_review(
        reviewer,
        readers,
        batch,
        code,
        previous=(failed,),
        previous_adapters=(original,),
    )
    with pytest.raises(PermissionError):
        verify_adapter(
            readers,
            manifest,
            changed,
            batch,
            code,
            evidence,
            previous=(failed,),
            previous_adapters=(original,),
        )
    record_adapter_evidence(
        reviewer,
        readers,
        changed,
        evidence,
        code=code,
        previous=(failed,),
        previous_adapters=(original,),
    )
    for prior in ((), (changed,)):
        with pytest.raises(ValueError, match="history"):
            verify_adapter(
                readers,
                manifest,
                changed,
                batch,
                code,
                evidence,
                previous=(failed,),
                previous_adapters=prior,
            )
    assert (
        verify_adapter(
            readers,
            manifest,
            changed,
            batch,
            code,
            evidence,
            previous=(failed,),
            previous_adapters=(original,),
        )
        == evidence.sample
    )


def test_retain_rejected_code_when_corrected(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    original = replace(adapter, source=getsource(broken).encode())
    failed = evaluate(original, batch)
    assert failed.verdict == "reject"
    record_code_review(reviewer, readers, stage(batch, original), failed)
    easier = replace(original, known_input=b"activate", expected_output=b"1")
    with pytest.raises(PermissionError, match="already final"):
        record_code_review(
            reviewer, readers, stage(batch, easier), evaluate(easier, batch)
        )

    batch = stage(batch, adapter)
    code = evaluate(adapter, batch)
    evidence = simulate_review(batch, reconstruct, inspect)
    record_code_review(reviewer, readers, batch, code)
    record_adapter_evidence(reviewer, readers, adapter, evidence, code=code)
    with pytest.raises(PermissionError, match="history"):
        verify_adapter(
            readers, checkpoint(code, evidence), adapter, batch, code, evidence
        )
    manifest = Manifest(
        adapter.run, Notes(reviews=(failed.digest, code.digest, evidence.digest))
    )
    assert (
        verify_adapter(readers, manifest, adapter, batch, code, evidence)
        == evidence.sample
    )


@pytest.mark.parametrize("failure", ["test", "code", "evidence"])
def test_failed_checks_block_admission(
    sessions: ledger.Sessions, readers: Readers, failure: str
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    batch = stage(batch, adapter)
    code = evaluate(adapter, batch)
    if failure == "test":
        code = replace(code, result=KnownAnswer(adapter.digest, b"wrong"))
    if failure == "code":
        code = replace(code, decision="reject", reason="Wrong mapping")
    evidence = simulate_review(batch, reconstruct, inspect)
    if failure == "evidence":
        evidence = simulate_review(
            batch,
            lambda source, loc: replace(reconstruct(source, loc), scope="other"),
            inspect,
        )
    record_code_review(reviewer, readers, batch, code)
    if failure == "evidence":
        record_adapter_evidence(reviewer, readers, adapter, evidence, code=code)
    else:
        with pytest.raises(PermissionError, match="code"):
            record_adapter_evidence(reviewer, readers, adapter, evidence, code=code)
        assert not readers.protected.execute(
            "SELECT 1 FROM authority.verdict WHERE scope_id = %s",
            (adapter.run.scope_id,),
        ).fetchall()
    with pytest.raises(PermissionError):
        verify_adapter(
            readers, checkpoint(code, evidence), adapter, batch, code, evidence
        )


def test_admission_policy_is_separately_frozen(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    batch = stage(batch, adapter)
    code = evaluate(adapter, batch)
    with pytest.raises(PermissionError, match="rules"):
        record_code_review(reviewer, readers, batch, code)
    approve_rules(sessions, adapter)
    changed = replace(adapter, run=replace(adapter.run, image_digest="c" * 64))
    with pytest.raises(PermissionError, match="rules"):
        record_code_review(
            reviewer, readers, stage(batch, changed), evaluate(changed, batch)
        )
    weakened = replace(adapter, rules_sha256="d" * 64)
    with pytest.raises(errors.UniqueViolation):
        approve_rules(sessions, weakened)
    with pytest.raises(PermissionError, match="rules"):
        record_code_review(
            reviewer, readers, stage(batch, weakened), evaluate(weakened, batch)
        )
    record_code_review(reviewer, readers, batch, code)
    evidence = simulate_review(batch, reconstruct, inspect)
    record_adapter_evidence(reviewer, readers, adapter, evidence, code=code)
    readers.protected.execute(
        "UPDATE authority.scope SET held = true WHERE scope_id = %s",
        (adapter.rules_scope,),
    )
    with pytest.raises(PermissionError, match="rules"):
        verify_adapter(
            readers, checkpoint(code, evidence), adapter, batch, code, evidence
        )


def test_rules_cannot_be_approved_retroactively(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    batch = stage(batch, adapter)
    record_review(reviewer, readers, simulate_review(batch, reconstruct, inspect))
    approve_rules(sessions, adapter)
    with pytest.raises(PermissionError, match="rules"):
        record_code_review(reviewer, readers, batch, evaluate(adapter, batch))


def test_no_budget_on_rules_scope(sessions: ledger.Sessions, readers: Readers) -> None:
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    sessions["approver"].execute(
        "SELECT authority.allow_route(%s, 'model', 10, 0, 'meter', 60)",
        (adapter.rules_scope,),
    )
    with pytest.raises(PermissionError, match="rules"):
        record_code_review(
            sessions["reviewer"],
            readers,
            stage(batch, adapter),
            evaluate(adapter, batch),
        )


def test_mapping_retry_reuses_existing_code(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    batch = stage(batch, adapter)
    code = evaluate(adapter, batch)
    record_code_review(reviewer, readers, batch, code)
    original = simulate_review(batch, reconstruct, inspect)
    problem = Problem(None, "systematic", "Mapping omits states", "mapping")
    failed = replace(
        original, inspection=replace(original.inspection, problems=(problem,))
    )
    record_adapter_evidence(reviewer, readers, adapter, failed, code=code)
    batch = replace(batch, mapping_sha256="b" * 64, previous_records=(failed.digest,))
    evidence = simulate_review(batch, reconstruct, inspect)
    record_adapter_evidence(
        reviewer,
        readers,
        adapter,
        evidence,
        code=code,
        previous=(failed,),
        previous_adapters=(adapter,),
    )
    manifest = Manifest(
        adapter.run, Notes(reviews=(failed.digest, code.digest, evidence.digest))
    )
    assert (
        verify_adapter(
            readers,
            manifest,
            adapter,
            batch,
            code,
            evidence,
            previous=(failed,),
            previous_adapters=(adapter,),
        )
        == evidence.sample
    )


def test_reversed_or_missing_history_cannot_write_code(
    sessions: ledger.Sessions, readers: Readers
) -> None:
    reviewer = sessions["reviewer"]
    batch = ledger.approve(sessions, readers)
    adapter = implementation(batch)
    approve_rules(sessions, adapter)
    batch = stage(batch, adapter)
    history: tuple[Review, ...] = ()
    for pin in ("b", "c"):
        evidence = simulate_review(batch, reconstruct, inspect)
        problem = Problem(None, "systematic", "Mapping omits states", "mapping")
        failed = replace(
            evidence, inspection=replace(evidence.inspection, problems=(problem,))
        )
        record_adapter_evidence(
            reviewer,
            readers,
            adapter,
            failed,
            previous=history,
            previous_adapters=(adapter,) * len(history),
        )
        history += (failed,)
        batch = replace(
            batch,
            mapping_sha256=pin * 64,
            previous_records=tuple(r.digest for r in history),
        )
    code = evaluate(adapter, batch)
    for prior in (history[:1], history[::-1]):
        changed = replace(batch, previous_records=tuple(r.digest for r in prior))
        with pytest.raises((ValueError, PermissionError)):
            record_code_review(
                reviewer,
                readers,
                changed,
                code,
                previous=prior,
                previous_adapters=(adapter,) * len(prior),
            )
    with readers.protected.transaction(force_rollback=True):
        readers.protected.execute(
            "UPDATE authority.verdict SET recorded_at = clock_timestamp() WHERE record_digest = %s",
            (history[0].digest,),
        )
        with pytest.raises(PermissionError, match="chronology"):
            record_code_review(
                reviewer,
                readers,
                batch,
                code,
                previous=history,
                previous_adapters=(adapter, adapter),
            )
    assert (
        readers.protected.execute(
            "SELECT 1 FROM authority.verdict WHERE scope_id = %s",
            (adapter.rules_scope,),
        ).fetchall()
        == []
    )
