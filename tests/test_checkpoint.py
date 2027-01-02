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
    run_name,
)
from prima_cell_kg.images import ContainerImage

IMAGE = ContainerImage(
    "region-docker.pkg.dev/example/registry/probe@sha256:" + "b" * 64,
    "sha256:" + "c" * 64,
    "sha256:" + "d" * 64,
)
RUN = Run("example", "scope", "v1", "sum integers", ("a" * 64,), "v2", "b" * 64, IMAGE)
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
    with pytest.raises(Hold, match="duration"):
        store.acquire(RUN.run_id, "manual", 301)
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
    assert any(
        b.route == work.route and b.outstanding == 1 and b.charged.units > 0
        for b in fresh.manifest.last_budget
    )
    assert attempt.intent == job.intent
    assert attempt.intent.attempt_id in env.ledger.reserved
    assert attempt.job_id == (job.job_id if work == BATCH else None)
    if work == BATCH:
        assert attempt.intent.work.batch == BatchTarget("example", "region")
        assert attempt.job_id == run_name(attempt.intent.attempt_id)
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
        store.dispatch(store.read(current.lease), BATCH)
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
    final = restarted.dispatch(restarted.read(fresh.lease), DELEGATE)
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
    current = store.read(current.lease)
    with pytest.raises(Hold, match="outside"):
        store.dispatch(current, replace(BATCH, batch=BatchTarget("other", "region")))
    current = store.read(current.lease)
    assert current.manifest.preparing is None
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


@pytest.mark.parametrize("interrupt", ["expire", "lost", "before"])
def test_interrupted_reservation_survives_takeover(
    env: Fixture, interrupt: str
) -> None:
    class Interrupted(MemoryAccounting):
        interrupted = False

        def reserve(self, manifest: Manifest, intent: Intent, now: int) -> bool:
            if self.interrupted:
                return super().reserve(manifest, intent, now)
            self.interrupted = True
            if interrupt == "before":
                raise TimeoutError
            fresh = super().reserve(manifest, intent, now)
            if interrupt == "lost":
                raise TimeoutError
            env.now = 10
            return fresh

    env.ledger = Interrupted(RUN, 100, CAPS, GRANTS)
    store = env.store()
    with pytest.raises(Hold if interrupt == "expire" else TimeoutError):
        store.dispatch(acquire(store), SLURM)
    env.now = 10
    current = acquire(store, "scheduled")
    intent = current.manifest.preparing
    assert intent is not None
    if interrupt == "before":
        assert not env.ledger.reserved
    else:
        key = intent.attempt_id
        assert env.ledger.reserved[key] == (intent, Amount(300, 30))
        with pytest.raises(Hold, match="missing"):
            store.dispatch(current, SLURM)
        assert not env.backend.jobs
        current = store.read(current.lease)
        assert current.manifest.attempts[0].intent == intent
        env.ledger.cancelled.add(key)
        with pytest.raises(Hold, match="unverified"):
            store.recover(current)
        env.ledger.settled[key] = Amount(0)
    reconciled = store.recover(store.read(current.lease))
    assert reconciled.manifest.preparing is None
    assert (
        Balance("slurm", CAPS["slurm"], Amount(0), 0) in reconciled.manifest.last_budget
    )
    store.dispatch(reconciled, SLURM)
    assert len(env.backend.jobs) == 1
    assert env.backend.jobs[0].intent != intent


def test_discovered_job_id_must_also_be_unique(env: Fixture) -> None:
    store = env.store()
    env.backend.lose_ack = True
    with pytest.raises(Hold, match="lost"):
        store.dispatch(acquire(store), SLURM)
    (job,) = env.backend.jobs
    env.backend.jobs = [
        replace(job, state="failed"),
        replace(job, intent=Intent(SLURM, uuid4()), state="running"),
    ]
    env.now = 10
    current = acquire(store, "scheduled")
    with pytest.raises(Hold, match="ambiguous"):
        store.recover(current)
    with pytest.raises(Hold, match="ambiguous"):
        store.dispatch(store.read(current.lease), SLURM)
    assert len(env.ledger.reserved) == 1


def test_mismatched_settlement_key_cannot_free_budget(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), MAIN)
    key = uuid4()
    env.ledger.reserved[key] = env.ledger.reserved.popitem()[1]
    env.ledger.settled[key] = Amount(0)
    with pytest.raises(Hold, match="history"):
        store.dispatch(current, DELEGATE)
    assert len(env.backend.jobs) == 1


@pytest.mark.parametrize("hold", ["duplicate", "expiry", "ambiguous"])
def test_verified_results_survive_a_hold(env: Fixture, hold: str) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = env.backend.jobs[0]
    if hold == "ambiguous":
        current = store.dispatch(current, BATCH)
        env.backend.jobs.pop()
    elif hold == "expiry":
        env.ledger.expires_at = 0
    digest = sha256(b"done").hexdigest()
    env.backend.jobs[0] = replace(
        job, state="succeeded", staged=b"done", expected_digest=digest
    )
    if hold == "duplicate":
        with pytest.raises(Hold, match="duplicate"):
            store.dispatch(current, SLURM)
    else:
        with pytest.raises(Hold, match="unavailable|disappeared"):
            store.recover(current)
    env.now = 10
    takeover = acquire(store)
    assert takeover.manifest.attempts[0].output_digest == digest
    env.backend.jobs[0] = replace(job, state="failed")
    with pytest.raises(Hold, match="terminal"):
        store.dispatch(takeover, SLURM)
    assert len(env.backend.jobs) == 1


@pytest.mark.parametrize("staged", [None, b"wrong"])
def test_scheduler_success_remains_pinned_until_output_verifies(
    env: Fixture, staged: bytes | None
) -> None:
    store = env.store()
    env.backend.lose_ack = True
    current = acquire(store)
    with pytest.raises(Hold, match="lost"):
        store.dispatch(current, SLURM)
    job = env.backend.jobs[0]
    digest = sha256(b"done").hexdigest()
    success = replace(job, state="succeeded", expected_digest=digest, staged=staged)
    env.backend.jobs[0] = success
    with pytest.raises(Hold, match="missing output|output mismatch"):
        store.recover(store.read(current.lease))
    env.now = 10
    takeover = acquire(store, "scheduled")
    (observed,) = takeover.manifest.attempts
    assert observed.job_id == job.job_id
    assert observed.state == "succeeded"
    assert observed.expected_digest == digest
    assert observed.output_digest is None
    env.backend.jobs[0] = replace(job, state="failed")
    with pytest.raises(Hold, match="terminal"):
        store.dispatch(takeover, SLURM)
    env.backend.jobs[0] = replace(success, staged=b"done")
    recovered = store.recover(store.read(takeover.lease))
    assert recovered.manifest.attempts[0].output_digest == digest
    assert len(env.ledger.reserved) == len(env.backend.jobs) == 1


@pytest.mark.parametrize("retained", [True, False])
def test_queued_cancellation_needs_independent_zero_charge(
    env: Fixture, retained: bool
) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = env.backend.jobs.pop()
    if retained:
        env.backend.jobs.append(replace(job, state="cancelled"))
    with pytest.raises(Hold, match="cancellation"):
        store.dispatch(current, SLURM)
    key = job.intent.attempt_id
    env.ledger.cancelled.add(key)
    env.now = 10
    fresh = acquire(store, "scheduled")
    with pytest.raises(Hold, match="unverified"):
        store.recover(fresh)
    env.ledger.settled[key] = Amount(0)
    retry = store.dispatch(store.read(fresh.lease), SLURM)
    assert retry.manifest.attempts[0].state == "cancelled"
    assert retry.manifest.attempts[1].state == "pending"
    assert (
        Balance("slurm", CAPS["slurm"], Amount(300, 30), 1)
        in retry.manifest.last_budget
    )


@pytest.mark.parametrize("seen", [True, False])
def test_only_an_unanswered_request_can_never_have_run(
    env: Fixture, seen: bool
) -> None:
    store = env.store()
    current = acquire(store)
    env.backend.lose_ack = not seen
    if seen:
        current = store.dispatch(current, BATCH)
    else:
        with pytest.raises(Hold, match="lost"):
            store.dispatch(current, BATCH)
        current = store.read(current.lease)
    key = env.backend.jobs.pop().intent.attempt_id
    env.ledger.cancelled.add(key)
    env.ledger.settled[key] = Amount(0)
    if seen:
        with pytest.raises(Hold, match="acknowledged job disappeared"):
            store.recover(current)
        current = store.read(current.lease)
        assert current.manifest.attempts[0].state == "pending"
    else:
        (attempt,) = store.recover(current).manifest.attempts
        assert attempt.state == "cancelled"


@pytest.mark.parametrize("conflict", ["started", "output", "duplicate"])
def test_contradictory_cancellation_cannot_release_charge(
    env: Fixture, conflict: str
) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = env.backend.jobs[0]
    if conflict == "started":
        env.backend.jobs[0] = replace(job, state="running")
        current = store.recover(current)
    if conflict == "duplicate":
        env.backend.jobs.append(job)
    env.backend.jobs[0] = replace(
        job, state="cancelled", staged=b"done" if conflict == "output" else None
    )
    env.ledger.cancelled.add(job.intent.attempt_id)
    env.ledger.settled[job.intent.attempt_id] = Amount(0)
    with pytest.raises(Hold, match="execution|output|ambiguous"):
        store.dispatch(current, SLURM)
    assert len(env.ledger.reserved) == 1


def test_exact_replay_is_idempotent_but_conflicting_reuse_holds(env: Fixture) -> None:
    manifest = Manifest(RUN, NOTES)
    intent = Intent(SLURM, uuid4())
    assert env.ledger.reserve(manifest, intent, 0)
    assert not env.ledger.reserve(manifest, intent, 1)
    with pytest.raises(Hold, match="conflicting replay"):
        env.ledger.reserve(manifest, replace(intent, work=BATCH), 1)
    assert env.ledger.reserved == {intent.attempt_id: (intent, Amount(300, 30))}


def test_conflicting_completion_blocks_retry_after_takeover(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = env.backend.jobs[0]
    failure = replace(job, state="failed")
    env.backend.jobs[0] = failure
    failed = store.recover(current)
    assert failed.manifest.attempts[0].state == "failed"
    env.backend.jobs[0] = replace(
        job,
        state="succeeded",
        expected_digest=sha256(b"done").hexdigest(),
        staged=b"done",
    )
    with pytest.raises(Hold, match="terminal"):
        store.recover(failed)
    env.now = 10
    env.backend.jobs[0] = failure
    takeover = acquire(store, "scheduled")
    with pytest.raises(Hold, match="terminal"):
        store.dispatch(takeover, SLURM)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_provisional_bytes_cannot_pin_expected_digest(env: Fixture) -> None:
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = env.backend.jobs[0]
    env.backend.jobs[0] = replace(job, state="succeeded", staged=b"wrong")
    with pytest.raises(Hold, match="output"):
        store.recover(current)
    env.now = 10
    takeover = acquire(store, "scheduled")
    attempt = takeover.manifest.attempts[0]
    assert attempt.output_digest is None
    assert attempt.expected_digest is None
    digest = sha256(b"correct").hexdigest()
    env.backend.jobs[0] = replace(
        job, state="succeeded", expected_digest=digest, staged=b"correct"
    )
    verified = store.recover(takeover)
    result = verified.manifest.attempts[0]
    assert result.expected_digest == result.output_digest == digest
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


@pytest.mark.parametrize("prior_failure", [True, False])
def test_expiry_during_lookup_blocks_retry_across_takeover(
    env: Fixture, prior_failure: bool
) -> None:
    class DelayedBackend(MemoryBackend):
        expire = False

        def lookup(self, intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
            matches = super().lookup(intent, job_id)
            if self.expire:
                env.now = 10
            return matches

    backend = DelayedBackend()
    env.backend = backend
    store = env.store()
    current = store.dispatch(acquire(store), SLURM)
    job = backend.jobs[0]
    failure = replace(job, state="failed")
    if prior_failure:
        backend.jobs[0] = failure
        current = store.recover(current)
    backend.jobs[0] = replace(
        job,
        state="succeeded",
        expected_digest=sha256(b"done").hexdigest(),
        staged=b"done",
    )
    backend.expire = True
    with pytest.raises(Hold, match="stale"):
        store.recover(current)
    backend.expire = False
    backend.jobs[0] = failure
    takeover = acquire(store, "scheduled")
    assert takeover.manifest.attempts == current.manifest.attempts
    with pytest.raises(Hold, match="stale"):
        store.save(current, NOTES)
    with pytest.raises(Hold, match="interrupted inspection"):
        store.dispatch(takeover, SLURM)
    restarted = env.store(takeover.manifest)
    with pytest.raises(Hold, match="interrupted inspection"):
        restarted.dispatch(acquire(restarted), SLURM)
    assert len(backend.jobs) == len(env.ledger.reserved) == 1


def test_container_grants_pin_the_conversion(env: Fixture) -> None:
    image = RUN.require_container(BATCH.batch)
    assert image.oci_manifest == "sha256:" + RUN.image_digest
    assert acquire(env.store()).manifest.run.container == image
    for run in (
        replace(RUN, container=None),
        replace(RUN, image_digest="e" * 64),
        replace(
            RUN,
            container=replace(
                image, reference=image.reference.replace("example/", "changed/")
            ),
        ),
    ):
        with pytest.raises(Hold):
            MemoryAccounting(run, 100, CAPS, GRANTS)
    # A rewritten checkpoint may preserve the platform digest but change the converter output.
    edited = replace(RUN, container=replace(image, squashfs="sha256:" + "a" * 64))
    with pytest.raises(Hold):
        env.ledger.check(Manifest(edited, NOTES), 0)
