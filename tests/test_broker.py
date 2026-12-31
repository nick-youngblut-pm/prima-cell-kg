"""Durable lease, fencing and dispatch on synthetic storage and accounting."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
from threading import Barrier, Lock
from types import TracebackType

import pytest

from prima_cell_kg.broker import JournalStore
from prima_cell_kg.checkpoint import (
    Amount,
    Checkpoint,
    Hold,
    Intent,
    Manifest,
    MemoryAccounting,
    MemoryBackend,
    Notes,
    Observation,
    RestrictedStore,
    Work,
)
from prima_cell_kg.checkpoint_storage import Journal
from tests.test_checkpoint import BATCH, CAPS, GRANTS, NOTES, RUN, SLURM, WRITERS
from tests.test_checkpoint_storage import Bucket


@dataclass
class Fence:
    time: int = 1
    wait: float = 0.01
    lock: Lock = field(default_factory=Lock)

    def now(self) -> int:
        return self.time

    def __enter__(self) -> None:
        if not self.lock.acquire(timeout=self.wait):
            raise Hold("busy")

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        self.lock.release()


class Backend(MemoryBackend):
    before: Callable[[Manifest, Intent], None] | None = None

    def submit(self, manifest: Manifest, intent: Intent, now: int, until: int) -> str:
        if self.before is not None:
            self.before(manifest, intent)
        assert now < until
        job_id = intent.intended_id or str(len(self.jobs) + 1)
        self.jobs.append(Observation(intent, job_id, "pending"))
        if self.lose_ack:
            raise Hold("lost acknowledgement")
        return job_id


@dataclass
class Env:
    bucket: Bucket = field(default_factory=Bucket)
    fence: Fence = field(default_factory=Fence)
    backend: Backend = field(default_factory=Backend)
    ledger: MemoryAccounting = field(
        default_factory=lambda: MemoryAccounting(RUN, 100, CAPS, GRANTS)
    )

    @property
    def journal(self) -> Journal:
        return Journal(self.bucket, RUN)

    def store(self) -> JournalStore:
        """Return a new session with nothing but shared services."""
        return JournalStore(
            self.journal, WRITERS, self.fence, self.ledger, self.backend
        )


@pytest.fixture
def env() -> Env:
    return Env()


def begin(env: Env, ttl: int = 10) -> Checkpoint:
    return env.store().create(NOTES, "manual", ttl)


def test_lease_lifecycle_survives_sessions(env: Env) -> None:
    store: RestrictedStore = env.store()
    assert isinstance(store, JournalStore)
    with pytest.raises(Hold):
        store.acquire(RUN.run_id, "manual", 10)  # Nothing was created yet.
    first = store.create(NOTES, "manual", 10)
    with pytest.raises(Hold):
        env.store().create(NOTES, "manual", 10)
    with pytest.raises(Hold, match="busy"):
        env.store().acquire(RUN.run_id, "scheduled", 10)
    env.fence.time = 9
    renewed = store.renew(first, 10)
    assert renewed.lease == replace(first.lease, expires_at=19)
    with pytest.raises(Hold, match="stale"):
        store.save(first, NOTES)
    env.fence.time = 19
    with pytest.raises(Hold, match="stale"):
        store.renew(renewed, 10)
    second = env.store().acquire(RUN.run_id, "scheduled", 10)
    assert second.lease.fence != first.lease.fence
    assert second.manifest.notes == NOTES
    env.store().release(second)
    assert env.store().acquire(RUN.run_id, "manual", 10).lease.holder == "manual"


@pytest.mark.parametrize(
    ("run_id", "holder", "ttl"),
    [("other", "manual", 10), (RUN.run_id, "reader", 10)]
    + [(RUN.run_id, "manual", ttl) for ttl in (0, 301, True)],
)
def test_refused_lease(env: Env, run_id: str, holder: str, ttl: int) -> None:
    store = env.store()
    store.release(begin(env))
    with pytest.raises(Hold):
        store.acquire(run_id, holder, ttl)


def test_attempt_is_saved_and_reserved_before_submission(env: Env) -> None:
    def check(manifest: Manifest, intent: Intent) -> None:
        saved = env.journal.read().manifest
        assert saved == manifest
        assert [(a.intent, a.state) for a in saved.attempts] == [(intent, "unknown")]
        assert saved.attempts[0].job_id == intent.intended_id is not None
        assert intent.attempt_id in env.ledger.reserved
        with pytest.raises(Hold, match="busy"):
            env.store().acquire(RUN.run_id, "scheduled", 10)

    env.backend.before = check
    current = env.store().dispatch(begin(env), BATCH)
    assert env.journal.read().manifest == current.manifest
    assert current.manifest.attempts[0].state == "pending"


@pytest.mark.parametrize("work", [SLURM, BATCH])
def test_fresh_session_recovers_without_resubmission(env: Env, work: Work) -> None:
    env.backend.lose_ack = True
    with pytest.raises(Hold, match="lost"):
        env.store().dispatch(begin(env), work)
    env.fence.time = 11
    jobs = env.backend.jobs[:]
    env.backend.jobs.clear()
    fresh = env.store()
    current = fresh.acquire(RUN.run_id, "scheduled", 10)
    with pytest.raises(Hold, match="missing submission"):
        fresh.dispatch(current, work)
    with pytest.raises(Hold, match="missing submission"):
        fresh.recover(fresh.read(current.lease))
    env.backend.jobs = jobs
    recovered = fresh.recover(fresh.read(current.lease))
    (attempt,) = recovered.manifest.attempts
    assert (attempt.job_id, attempt.state) == (jobs[0].job_id, "pending")
    with pytest.raises(Hold, match="duplicate"):
        fresh.dispatch(recovered, work)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_stale_holder_cannot_dispatch(env: Env) -> None:
    old = begin(env)
    env.fence.time = 11
    new = env.store().acquire(RUN.run_id, "scheduled", 10)
    for stale in (old, replace(new, lease=old.lease), replace(new, generation=7)):
        with pytest.raises(Hold, match="stale"):
            env.store().dispatch(stale, SLURM)
    assert not env.backend.jobs and not env.ledger.reserved


def test_lease_expiry_after_reservation_stops_submission(env: Env) -> None:
    reserve = env.ledger.reserve

    def slow(manifest: Manifest, intent: Intent, now: int) -> bool:
        result = reserve(manifest, intent, now)
        env.fence.time = 11
        return result

    env.ledger.reserve = slow  # type: ignore[method-assign]
    with pytest.raises(Hold, match="stale"):
        env.store().dispatch(begin(env), SLURM)
    assert not env.backend.jobs
    # The charge and the prepared intent remain for the next holder.
    current = env.store().acquire(RUN.run_id, "scheduled", 10)
    with pytest.raises(Hold, match="missing submission"):
        env.store().recover(current)
    (attempt,) = env.journal.read().manifest.attempts
    assert (
        attempt.state == "unknown" and attempt.intent.attempt_id in env.ledger.reserved
    )


def test_racing_sessions_submit_once(env: Env) -> None:
    env.store().release(begin(env))
    env.fence.wait = 5
    barrier = Barrier(2)

    def contender(holder: str) -> bool:
        store = env.store()
        barrier.wait(timeout=5)
        try:
            store.dispatch(store.acquire(RUN.run_id, holder, 10), SLURM)
        except Hold:
            return False
        return True

    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(contender, sorted(WRITERS)))
    assert sorted(results) == [False, True]
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_refused_reservation_leaves_no_attempt(env: Env) -> None:
    env.ledger.ceilings["slurm"] = Amount(1)
    with pytest.raises(Hold, match="insufficient"):
        env.store().dispatch(begin(env), SLURM)
    saved = env.journal.read().manifest
    assert saved == Manifest(RUN, NOTES, last_budget=saved.last_budget)
    assert not env.backend.jobs


def test_refusal_keeps_its_reason_when_cleanup_also_holds(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unavailable(intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        raise Hold("backend unavailable")

    ceiling = env.ledger.ceilings["batch"]
    env.ledger.ceilings["batch"] = Amount(1)
    with monkeypatch.context() as broken:
        broken.setattr(env.backend, "lookup", unavailable)
        with pytest.raises(Hold, match="insufficient"):
            env.store().dispatch(begin(env), BATCH)
    saved = env.journal.read()
    assert saved.manifest.preparing is not None and not saved.manifest.attempts
    env.ledger.ceilings["batch"] = ceiling
    current = env.store().recover(env.store().read(saved.lease))
    assert current.manifest.preparing is None and not current.manifest.attempts
    env.store().dispatch(current, BATCH)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


class Crash(BaseException):
    """The process ends without another write."""


def crash_during_inspection(env: Env, monkeypatch: pytest.MonkeyPatch) -> Checkpoint:
    def crash(intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        raise Crash

    current = env.store().dispatch(begin(env), SLURM)
    with monkeypatch.context() as broken, pytest.raises(Crash):
        broken.setattr(env.backend, "lookup", crash)
        env.store().recover(current)
    env.fence.time = 11
    assert env.journal.read().manifest.inspecting
    return env.store().acquire(RUN.run_id, "scheduled", 10)


def test_interrupted_inspection_repeats_without_submission(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    current = crash_during_inspection(env, monkeypatch)
    with pytest.raises(Hold, match="interrupted"):
        env.store().dispatch(current, SLURM)
    recovered = env.store().recover(current)
    assert not recovered.manifest.inspecting
    assert recovered.manifest.attempts[0].state == "pending"
    with pytest.raises(Hold, match="duplicate"):
        env.store().dispatch(recovered, SLURM)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_interrupted_inspection_of_a_failure_stays_on_hold(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    current = crash_during_inspection(env, monkeypatch)
    # The lost observation may have been a success. Only a failure permits a
    # second submission, and this backend could still have changed its mind.
    env.backend.jobs = [replace(env.backend.jobs[0], state="failed")]
    for _ in range(2):
        with pytest.raises(Hold, match="interrupted inspection of a finished"):
            env.store().recover(current)
        current = env.store().read(current.lease)
        assert current.manifest.inspecting
        assert current.manifest.attempts[0].state == "failed"
        with pytest.raises(Hold, match="interrupted"):
            env.store().dispatch(current, SLURM)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


def test_notes_never_replace_saved_work(env: Env) -> None:
    store = env.store()
    current = store.dispatch(begin(env), SLURM)
    noted = store.save(current, Notes(decisions=("wait",)))
    assert noted.manifest.attempts == current.manifest.attempts
    assert env.journal.read().manifest == noted.manifest
