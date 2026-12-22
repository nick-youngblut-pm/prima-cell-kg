"""Synthetic interruption and recovery tests. No scheduler or network calls."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from hashlib import sha256
from threading import Barrier
from uuid import uuid4

import pytest

from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Balance,
    BatchTarget,
    Checkpoint,
    Exposure,
    Grant,
    Hold,
    Intent,
    Manifest,
    MemoryAccounting,
    MemoryBackend,
    MemoryStore,
    Notes,
    Observation,
    RestrictedStore,
    Route,
    Run,
    Work,
    reconcile,
)

RUN = Run("example", "scope", "v1", "sum integers", ("a" * 64,), "v2", "b" * 64)
NOTES = Notes(
    ("scope-ref",), ("review-ref",), ("delegate-ref",), ("split",), ("collect",)
)
SLURM = Work("probe", "slurm", "c" * 64)
BATCH = Work("compare", "batch", "d" * 64, BatchTarget("example", "region"))
MAIN = Work("session", "model", "e" * 64)
DELEGATE = Work("delegate", "model", "f" * 64)
CAPS: dict[Route, Amount] = {
    "model": Amount(100),
    "slurm": Amount(600, 60),
    "batch": Amount(70),
}
GRANTS = (
    Grant(SLURM, Amount(300, 30), 2),
    Grant(BATCH, Amount(70), 1),
    Grant(MAIN, Amount(80), 1),
    Grant(DELEGATE, Amount(30), 1),
)
WRITERS = frozenset({"manual", "scheduled"})


@dataclass
class Fixture:
    ledger: MemoryAccounting
    backend: MemoryBackend
    now: int = 0

    def store(self, manifest: Manifest | None = None) -> RestrictedStore:
        return MemoryStore(
            manifest or Manifest(RUN, NOTES),
            WRITERS,
            lambda: self.now,
            self.ledger,
            self.backend,
        )


@pytest.fixture
def env() -> Fixture:
    return Fixture(MemoryAccounting(RUN, 100, CAPS, GRANTS), MemoryBackend())


def acquire(store: RestrictedStore, holder: str = "manual") -> Checkpoint:
    return store.acquire(RUN.run_id, holder, 10)


def test_manual_and_scheduled_resume_race(env: Fixture) -> None:
    store = env.store()
    start = Barrier(2)

    def contender(holder: str) -> str:
        start.wait(timeout=5)
        try:
            store.dispatch(acquire(store, holder), SLURM)
        except Hold as exc:
            return str(exc)
        return "accepted"

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(contender, WRITERS)) == ["accepted", "busy"]
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_restricted_conditional_writes_and_takeover(env: Fixture) -> None:
    store = env.store()
    with pytest.raises(Hold, match="access"):
        acquire(store, "reader")
    with pytest.raises(Hold, match="access"):
        store.acquire("other", "manual", 10)
    with pytest.raises(Hold, match="duration"):
        store.acquire(RUN.run_id, "manual", 0)
    old = acquire(store)
    notes = replace(NOTES, next_actions=("review",))
    saved = store.save(old, notes)
    env.now = 10
    with pytest.raises(Hold, match="stale"):
        store.dispatch(saved, SLURM)
    new = acquire(store, "scheduled")
    assert new.manifest.notes == notes
    assert saved.lease.fence != new.lease.fence
    for stale in (
        old,
        saved,
        replace(new, lease=saved.lease),
        replace(new, generation=1),
    ):
        with pytest.raises(Hold, match="stale"):
            store.save(stale, NOTES)
        with pytest.raises(Hold, match="stale"):
            store.dispatch(stale, SLURM)
    accepted = store.dispatch(new, SLURM)
    assert accepted.manifest.attempts[0].job_id == env.backend.jobs[0].job_id
    with pytest.raises(Hold, match="stale"):
        store.dispatch(new, BATCH)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


@pytest.mark.parametrize("work", [SLURM, BATCH])
def test_reconnect_after_lost_ack_and_reuse_verified_result(
    env: Fixture, work: Work
) -> None:
    store = env.store()
    env.backend.lose_ack = True
    with pytest.raises(Hold, match="lost"):
        store.dispatch(acquire(store), work)
    env.now = 10
    fresh = acquire(store, "scheduled")
    (attempt,) = fresh.manifest.attempts
    (job,) = env.backend.jobs
    assert attempt.intent == job.intent
    assert attempt.intent.attempt_id in env.ledger.reserved
    assert attempt.job_id == (job.job_id if work == BATCH else None)
    if work == BATCH:
        assert attempt.intent.work.batch == BatchTarget("example", "region")
        assert attempt.job_id == f"job-{attempt.intent.attempt_id.hex}"
    pending = store.recover(fresh)
    assert pending.manifest.attempts == (Attempt(job.intent, job.job_id, "pending"),)
    env.backend.jobs[0] = replace(job, state="running")
    running = store.recover(pending)
    assert running.manifest.attempts[0].state == "running"
    result = b"sum=55"
    digest = sha256(result).hexdigest()
    env.backend.jobs[0] = replace(
        job, state="succeeded", staged=result, expected_digest=digest
    )
    complete = store.recover(running)
    assert complete.manifest.attempts[0].output_digest == digest
    for checkpoint in (complete, store.recover(complete)):
        assert checkpoint.manifest.last_budget == running.manifest.last_budget
    env.now = 20
    with pytest.raises(Hold, match="duplicate"):
        store.dispatch(acquire(store), work)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


@pytest.mark.parametrize(
    "problem",
    [
        "missing",
        "ambiguous",
        "unknown",
        "job",
        "attempt",
        "request",
        "absent",
        "digest",
        "conflict",
    ],
)
def test_unresolved_submission_holds_even_unrelated_work(
    env: Fixture, problem: str
) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    (job,) = env.backend.jobs
    faults: dict[str, list[Observation]] = {
        "missing": [],
        "ambiguous": [job, replace(job, job_id="other")],
        "unknown": [replace(job, state="unknown")],
        "job": [replace(job, job_id="other")],
        "attempt": [replace(job, intent=Intent(SLURM, uuid4()))],
        "request": [replace(job, intent=replace(job.intent, work=MAIN))],
        "absent": [replace(job, state="succeeded")],
        "digest": [
            replace(job, state="succeeded", staged=b"changed", expected_digest="a" * 64)
        ],
        "conflict": [replace(job, state="failed", staged=b"complete")],
    }
    env.backend.jobs = faults[problem]
    with pytest.raises(Hold):
        store.recover(current)
    with pytest.raises(Hold):
        store.dispatch(current, BATCH)
    assert len(env.ledger.reserved) == 1


def test_batch_requires_exact_identity(env: Fixture) -> None:
    intent = Intent(BATCH, uuid4())
    env.backend.jobs.append(Observation(intent, "other", "pending"))
    with pytest.raises(Hold, match="identity"):
        reconcile(Attempt(intent, intent.intended_id), env.backend)


def test_bounded_retry_charges_each_attempt_once(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    with pytest.raises(Hold, match="duplicate"):
        store.dispatch(current, SLURM)
    env.backend.jobs[0] = replace(env.backend.jobs[0], state="failed")
    env.now = 10
    retry = store.dispatch(acquire(store), SLURM)
    first, second = retry.manifest.attempts
    assert first.state == "failed"
    assert first.intent.attempt_id != second.intent.attempt_id
    assert (
        Balance("slurm", CAPS["slurm"], Amount(600, 60), 2)
        in retry.manifest.last_budget
    )
    env.backend.jobs[1] = replace(env.backend.jobs[1], state="failed")
    env.ledger.settled[first.intent.attempt_id] = Amount(1)
    env.ledger.settled[second.intent.attempt_id] = Amount(0)
    recovered = store.recover(retry)
    assert (
        Balance("slurm", CAPS["slurm"], Amount(1), 0) in recovered.manifest.last_budget
    )
    with pytest.raises(Hold, match="limit"):
        store.dispatch(recovered, SLURM)
    assert len(env.backend.jobs) == 2


def test_main_and_delegate_share_limit_despite_manifest_hints(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), MAIN)
    env.now = 10
    inflated = Balance("model", Amount(1000), Amount(0), 0)
    edited = replace(
        current.manifest, notes=Notes(reviews=("accepted",)), last_budget=(inflated,)
    )
    restarted = env.store(edited)
    fresh = acquire(restarted)
    with pytest.raises(Hold, match="budget"):
        restarted.dispatch(fresh, DELEGATE)
    env.backend.jobs[0] = replace(env.backend.jobs[0], state="failed")
    env.ledger.settled[env.backend.jobs[0].intent.attempt_id] = Amount(70)
    final = restarted.dispatch(fresh, DELEGATE)
    assert Balance("model", Amount(100), Amount(100), 1) in final.manifest.last_budget


@pytest.mark.parametrize("cap", [Amount(299, 60), Amount(600, 29)])
def test_both_compute_limits_are_binding(env: Fixture, cap: Amount) -> None:
    env.ledger.ceilings["slurm"] = cap
    store = env.store()
    with pytest.raises(Hold, match="budget"):
        store.dispatch(acquire(store), SLURM)
    assert not env.backend.jobs and not env.ledger.reserved


def test_hold_on_authority_and_accounting_gaps(env: Fixture) -> None:
    store = env.store()
    current = acquire(store)
    with pytest.raises(Hold, match="outside"):
        store.dispatch(current, replace(SLURM, request_digest="1" * 64))
    with pytest.raises(Hold, match="outside"):
        store.dispatch(current, replace(BATCH, batch=BatchTarget("other", "region")))
    env.ledger.evidence_current = False
    with pytest.raises(Hold, match="unavailable"):
        store.dispatch(current, SLURM)
    env.ledger.evidence_current = True
    del env.ledger.ceilings["model"]
    with pytest.raises(Hold, match="unavailable"):
        store.dispatch(current, SLURM)
    env.ledger.ceilings["model"] = Amount(100)
    env.ledger.expires_at = 0
    with pytest.raises(Hold, match="unavailable"):
        store.dispatch(current, SLURM)
    assert not env.backend.jobs and not env.ledger.reserved


def test_missing_history_or_conflicting_settlement(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), MAIN)
    env.now = 10
    empty = env.store()
    with pytest.raises(Hold, match="history"):
        empty.dispatch(acquire(empty), MAIN)
    key = current.manifest.attempts[0].intent.attempt_id
    env.ledger.settled[key] = Amount(81)
    with pytest.raises(Hold, match="premature"):
        store.dispatch(acquire(store), BATCH)
    env.now = 20
    env.backend.jobs[0] = replace(env.backend.jobs[0], state="failed")
    with pytest.raises(Hold, match="bound"):
        store.dispatch(acquire(store), BATCH)
    assert len(env.backend.jobs) == 1


@pytest.mark.parametrize("expire", ["scope", "lease"])
def test_expiry_during_final_check_keeps_reservation_without_submission(
    env: Fixture, expire: str
) -> None:
    class DelayedAccounting(MemoryAccounting):
        def check(self, manifest: Manifest, now: int) -> Exposure:
            snapshot = super().check(manifest, now)
            if manifest.attempts:
                env.now = 5 if expire == "scope" else 10
            return snapshot

    env.ledger = DelayedAccounting(RUN, 5 if expire == "scope" else 100, CAPS, GRANTS)
    store = env.store()
    with pytest.raises(Hold, match="expired authority|stale"):
        store.dispatch(acquire(store), BATCH)
    env.now = 10
    takeover = acquire(store, "scheduled")
    (pending,) = takeover.manifest.attempts
    assert pending.job_id == pending.intent.intended_id
    assert pending.intent.attempt_id in env.ledger.reserved
    with pytest.raises(Hold, match="missing"):
        store.dispatch(takeover, BATCH)
    assert not env.backend.jobs


def test_replayed_reservation_does_not_submit(env: Fixture) -> None:
    class Replay(MemoryAccounting):
        def reserve(self, manifest: Manifest, intent: Intent, now: int) -> bool:
            return False

    env.ledger = Replay(RUN, 100, CAPS, GRANTS)
    store = env.store()
    with pytest.raises(Hold, match="replay"):
        store.dispatch(acquire(store), MAIN)
    assert not env.backend.jobs
