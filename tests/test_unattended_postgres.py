"""Rehearse as separate authenticated logins in disposable CI only."""

import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from hashlib import sha256
from threading import Barrier
from time import time
from uuid import UUID, uuid4

import psycopg
import pytest

from prima_cell_kg.calibration import Plan, SyntheticReport, evaluate
from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Balance,
    BatchTarget,
    Checkpoint,
    Hold,
    Intent,
    Lease,
    Manifest,
    MemoryBackend,
    MemoryStore,
    Notes,
)
from prima_cell_kg.checkpoint import Observation as JobRecord
from prima_cell_kg.checkpoint_storage import Journal, Stored
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.operations import IntegrityChecks, ReleaseProfile
from prima_cell_kg.unattended import (
    Connection,
    Handoff,
    Meter,
    Publication,
    Schedule,
    ScheduledAccounting,
    request_publication,
)
from tests import test_authority, test_calibration, test_unattended
from tests.test_authority import (
    APPROVE,
    BALANCE,
    PROMOTE,
    SETTLE,
    VERDICT,
    connect,
)
from tests.test_checkpoint_storage import Bucket
from tests.test_operations import NEW, OLD, PASSED
from tests.test_unattended import EXPORT, PUBLISH, SECOND
from tools.batch_handoff import (
    Job,
    Observation,
    Probe,
    ProbeEvidence,
    Receipt,
    SlurmResult,
    inspect,
    recorded,
)

database = test_authority.database
logins = test_authority.logins
plan = test_calibration.plan
settings = test_unattended.settings
pin = test_unattended.pin
example = test_unattended.example

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only"),
]

OUTPUT = b"synthetic release manifest"
DIGEST = sha256(OUTPUT).hexdigest()


@dataclass
class BatchEvidence:
    probe: Probe
    saved_container: ContainerImage
    matches: tuple[Observation, ...] = ()
    slurm: SlurmResult | None = None
    nonexecution: Job | None = None

    def snapshot(self) -> ProbeEvidence:
        return ProbeEvidence(
            self.probe,
            self.saved_container,
            330,
            self.matches,
            self.slurm,
            self.nonexecution,
        )

    def binding(self) -> tuple[BatchTarget, ContainerImage, str, Amount, int]:
        return self.snapshot().binding()

    def __call__(self, attempt: Attempt) -> tuple[str, str | None]:
        return self.snapshot()(attempt)


@pytest.fixture
def evidence(example: tuple[Schedule, Probe]) -> BatchEvidence:
    return BatchEvidence(example[1], example[0].run("policy").require_container())


@pytest.fixture
def fresh(logins: dict[str, Connection]) -> Iterator[Connection]:
    db = logins["accountant"]
    with connect(db.info.dbname, db.info.user) as new:
        yield new


@pytest.fixture
def ledger(
    example: tuple[Schedule, Probe],
    logins: dict[str, Connection],
    evidence: BatchEvidence,
) -> ScheduledAccounting:
    return approved(example[0], logins, evidence)


def approved(
    schedule: Schedule, logins: dict[str, Connection], evidence: BatchEvidence
) -> ScheduledAccounting:
    key = schedule.scope_id
    approver = logins["approver"]
    approver.execute(APPROVE, (key,))
    limits = schedule.controls.limits
    for limit in limits:
        approver.execute(
            "SELECT authority.allow_route(%s, %s, %s, %s, %s, %s)",
            (
                key,
                limit.route,
                limit.ceiling,
                limit.gpu_seconds_ceiling,
                limit.source_id,
                limit.max_age_seconds,
            ),
        )
    now = int(time())
    return ScheduledAccounting(
        logins["accountant"],
        schedule,
        "v1",
        tuple(Meter(key, limit, now, now + 900) for limit in limits),
        evidence,
    )


def begin(
    ledger: ScheduledAccounting, clock: Callable[[], int] = lambda: int(time())
) -> tuple[MemoryStore, MemoryBackend, Checkpoint]:
    ledger.start_session(int(time()))
    backend = MemoryBackend()
    run = ledger.run
    manifest = Manifest(run, Notes(approvals=("forged",), reviews=("producer",)))
    store = MemoryStore(manifest, frozenset({"timer"}), clock, ledger, backend)
    return store, backend, store.acquire(run.run_id, "timer", 60)


def finish(backend: MemoryBackend, output: bytes = OUTPUT) -> None:
    backend.jobs[-1] = replace(
        backend.jobs[-1],
        state="succeeded",
        staged=output,
        expected_digest=sha256(output).hexdigest(),
    )


def settle(
    ledger: ScheduledAccounting,
    attempt: UUID,
    amount: int,
    gpu: int = 0,
    *,
    expected: str = "settled",
    cancelled: bool = False,
) -> None:
    source = "test-source-id"
    stamp = ledger.db.execute("SELECT clock_timestamp()").fetchall()[0][0]
    values = (attempt, source, uuid4().hex, stamp, amount, gpu, cancelled)
    assert ledger.db.execute(SETTLE, values).fetchone() == (expected,)
    assert ledger.db.execute(SETTLE, values).fetchone() == ("replay",)


def test_lost_ack_and_delayed_billing(
    ledger: ScheduledAccounting,
    example: tuple[Schedule, Probe],
    fresh: Connection,
    evidence: BatchEvidence,
) -> None:
    schedule, probe = example
    store, backend, current = begin(ledger)
    backend.lose_ack = True
    work = schedule.tasks[-1].grant.work
    with pytest.raises(Hold, match="lost acknowledgement"):
        store.dispatch(current, work)
    saved = store.read(current.lease).manifest
    # Another session reloads the durable reservation and the modeled checkpoint.
    resumed = replace(ledger, db=fresh)
    broker = MemoryStore(
        saved, frozenset({"next"}), lambda: int(time()), resumed, backend
    )
    current = broker.acquire(schedule.run_id, "next", 60)
    job = backend.jobs.pop()
    with pytest.raises(Hold):
        broker.dispatch(current, SECOND)
    assert resumed.db.execute(BALANCE, (schedule.scope_id, "batch")).fetchone() == (
        690,
        0,
        1,
    )
    backend.jobs.append(job)
    saved_probe = recorded(
        saved.attempts[0], saved.run.require_container(schedule.controls.target)
    )
    bound = saved_probe.bind(probe)
    evidence.matches = (Observation(bound, "pending", "example-log"),)
    current = broker.recover(broker.read(current.lease))
    (attempt,) = current.manifest.attempts
    assert attempt.state == "pending" and len(backend.jobs) == 1
    with pytest.raises(Hold, match="parallel"):
        broker.dispatch(current, EXPORT)
    finish(backend, b"sum=55")
    evidence.matches = (Observation(bound, "succeeded", "example-log", b"sum=55"),)
    evidence.slurm = SlurmResult(
        probe.slurm_job_id, evidence.saved_container, b"v1 10\n", b"sum=55"
    )
    current = broker.recover(broker.read(current.lease))
    delayed = inspect(probe, saved_probe, evidence.matches, slurm=evidence.slurm)
    assert (
        delayed.outstanding
        and delayed.output_digest == current.manifest.attempts[0].output_digest
    )
    assert (
        Balance("batch", Amount(1000), Amount(delayed.charged_usd_micros), 1)
        in current.manifest.last_budget
    )
    final = inspect(
        probe,
        saved_probe,
        evidence.matches,
        slurm=evidence.slurm,
        receipt=Receipt(bound, 315, 315),
    )
    settle(resumed, bound.attempt_id, final.charged_usd_micros)
    current = broker.recover(current)
    assert (
        Balance("batch", Amount(1000), Amount(315), 0) in current.manifest.last_budget
    )
    assert Balance("model", Amount(10), Amount(10), 1) in current.manifest.last_budget
    with pytest.raises(Hold, match="retry limit"):
        broker.dispatch(current, work)
    assert len(backend.jobs) == 1


@pytest.mark.parametrize(
    "problem", ["parity", "bytes", "identity", "log", "nonexecution"]
)
def test_probe_blocks_recovery_and_new_work(
    ledger: ScheduledAccounting, evidence: BatchEvidence, problem: str
) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    probe = evidence.probe
    bound = recorded(
        current.manifest.attempts[0],
        current.manifest.run.require_container(ledger.schedule.controls.target),
    ).bind(probe)
    if problem == "nonexecution":
        evidence.nonexecution = bound
    if problem == "identity":
        bound = replace(bound, attempt_id=uuid4())
    if problem != "parity":
        evidence.slurm = SlurmResult(
            probe.slurm_job_id, evidence.saved_container, b"v1 10\n", b"sum=55"
        )
    output = b"wrong" if problem == "bytes" else b"sum=55"
    finish(backend, output)
    evidence.matches = (
        Observation(
            bound, "succeeded", "" if problem == "log" else "example-log", output
        ),
    )
    with pytest.raises(Hold, match="Batch evidence"):
        store.recover(current)
    with pytest.raises(Hold, match="Batch evidence"):
        store.dispatch(store.read(current.lease), SECOND)
    assert len(backend.jobs) == 1


def test_enforcement_must_cover_billable_duration(ledger: ScheduledAccounting) -> None:
    meter, *others = ledger.meters
    assert meter.limit.route == "batch"
    short = replace(meter, enforced_until=meter.observed_at + 120)
    store, backend, current = begin(replace(ledger, meters=(short, *others)))
    work = ledger.schedule.tasks[-1].grant.work
    with pytest.raises(Hold, match="enforcement"):
        store.dispatch(current, work)
    assert not backend.jobs
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "batch")
    ).fetchone() == (0, 0, 0)


@pytest.mark.parametrize("mismatch", ["cost", "duration", "image", "conversion"])
def test_probe_cannot_use_a_mismatched_grant(
    mismatch: str,
    example: tuple[Schedule, Probe],
    logins: dict[str, Connection],
    evidence: BatchEvidence,
) -> None:
    schedule, probe = example
    *others, task = schedule.tasks
    assert schedule.container is not None
    assert probe.maximum_usd_micros == 690
    if mismatch == "cost":
        low = replace(task, grant=replace(task.grant, maximum=Amount(1)))
        changed = replace(schedule, tasks=(*others, low))
    elif mismatch == "duration":
        changed = replace(schedule, tasks=(*others, replace(task, max_seconds=300)))
    elif mismatch == "conversion":
        changed = replace(
            schedule,
            container=replace(schedule.container, squashfs="sha256:" + "0" * 64),
        )
    else:
        changed = replace(
            schedule,
            image="0" * 64,
            container=replace(
                schedule.container,
                reference=schedule.container.reference.split("@")[0]
                + "@sha256:"
                + "0" * 64,
            ),
        )
    ledger = approved(changed, logins, evidence)
    store, backend, current = begin(ledger)
    with pytest.raises(Hold, match="bound mismatch"):
        store.dispatch(current, task.grant.work)
    assert not backend.jobs
    assert ledger.db.execute(BALANCE, (changed.scope_id, "batch")).fetchone() == (
        0,
        0,
        0,
    )


def test_batch_cancellation_needs_independent_nonexecution(
    ledger: ScheduledAccounting, evidence: BatchEvidence
) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    job = recorded(
        current.manifest.attempts[0],
        current.manifest.run.require_container(ledger.schedule.controls.target),
    ).bind(evidence.probe)
    backend.jobs.clear()
    settle(ledger, job.attempt_id, 0, cancelled=True)
    with pytest.raises(Hold, match="Batch evidence"):
        store.recover(current)
    evidence.nonexecution = job
    evidence.matches = (Observation(job, "running", "example-log"),)
    with pytest.raises(Hold, match="Batch evidence"):
        store.recover(store.read(current.lease))
    with pytest.raises(Hold, match="Batch evidence"):
        store.dispatch(store.read(current.lease), SECOND)
    assert not backend.jobs
    evidence.matches = ()
    restored = store.recover(store.read(current.lease))
    assert restored.manifest.attempts[0].state == "cancelled"


def test_session_coverage_on_start_and_resume(
    ledger: ScheduledAccounting, logins: dict[str, Connection]
) -> None:
    batch, model, slurm = ledger.meters
    short = replace(
        ledger,
        meters=(batch, replace(model, enforced_until=model.observed_at + 599), slurm),
    )
    with pytest.raises(Hold, match="model enforcement"):
        short.start_session(int(time()))
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "model")
    ).fetchone() == (0, 0, 0)
    _, backend, current = begin(ledger)
    resumed = MemoryStore(
        current.manifest, frozenset({"next"}), lambda: int(time()), short, backend
    )
    with pytest.raises(Hold, match="model enforcement"):
        resumed.dispatch(resumed.acquire(ledger.run.run_id, "next", 60), EXPORT)
    assert not backend.jobs
    logins["owner"].execute(
        "UPDATE authority.reservation SET reserved_at=clock_timestamp()-interval '601 seconds' WHERE attempt_id=%s",
        (ledger.schedule.session,),
    )
    with pytest.raises(Hold, match="expired model session"):
        ledger.check(current.manifest, int(time()))


def test_delay_after_reservation_holds_before_acceptance(
    ledger: ScheduledAccounting, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = int(time())
    batch, *others = ledger.meters
    tight = replace(ledger, meters=(replace(batch, enforced_until=now + 350), *others))
    reserve = ScheduledAccounting.reserve

    def delayed(
        account: ScheduledAccounting, manifest: Manifest, intent: Intent, stamp: int
    ) -> bool:
        nonlocal now
        result = reserve(account, manifest, intent, stamp)
        now += 25
        return result

    monkeypatch.setattr(ScheduledAccounting, "reserve", delayed)
    store, backend, current = begin(tight, lambda: now)
    with pytest.raises(Hold, match="expired"):
        store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    assert not backend.jobs
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "batch")
    ).fetchone() == (690, 0, 1)


def test_active_probe_keeps_its_original_deadline(
    ledger: ScheduledAccounting, evidence: BatchEvidence, logins: dict[str, Connection]
) -> None:
    now = int(time())
    batch, *others = ledger.meters
    tight = replace(ledger, meters=(replace(batch, enforced_until=now + 350), *others))
    store, _, current = begin(tight, lambda: now)
    current = store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    job = recorded(
        current.manifest.attempts[0],
        current.manifest.run.require_container(ledger.schedule.controls.target),
    ).bind(evidence.probe)
    evidence.matches = (Observation(job, "pending", "example-log"),)
    now += 40
    active = store.recover(current).manifest
    assert active.attempts[0].state == "pending"
    short = replace(ledger, meters=(replace(batch, enforced_until=now + 200), *others))
    with pytest.raises(Hold, match="short enforcement"):
        short.check(active, now)
    logins["owner"].execute(
        "UPDATE authority.reservation SET reserved_at=clock_timestamp()-interval '341 seconds' WHERE attempt_id=%s",
        (job.attempt_id,),
    )
    with pytest.raises(Hold, match="expired"):
        tight.check(active, now)
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "batch")
    ).fetchone() == (690, 0, 1)


@pytest.mark.parametrize("cutoff", ["session", "scope"])
def test_new_work_must_fit_the_remaining_time(
    ledger: ScheduledAccounting, logins: dict[str, Connection], cutoff: str
) -> None:
    store, backend, current = begin(ledger)
    if cutoff == "session":
        logins["owner"].execute(
            "UPDATE authority.reservation SET reserved_at=clock_timestamp()-interval '300 seconds' WHERE attempt_id=%s",
            (ledger.schedule.session,),
        )
    else:
        logins["owner"].execute(
            "UPDATE authority.scope SET expires_at=clock_timestamp()+interval '300 seconds' WHERE scope_id=%s",
            (ledger.schedule.scope_id,),
        )
    with pytest.raises(Hold, match="short enforcement"):
        store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    assert not backend.jobs
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "batch")
    ).fetchone() == (0, 0, 0)


def test_cancellation_requires_zero_liability(ledger: ScheduledAccounting) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, EXPORT)
    backend.jobs[0] = replace(backend.jobs[0], state="cancelled")
    with pytest.raises(Hold, match="cancellation"):
        store.recover(current)
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "slurm")
    ).fetchone() == (6, 3, 1)
    settle(ledger, backend.jobs[0].intent.attempt_id, 0, cancelled=True)
    current = store.recover(store.read(current.lease))
    assert (
        Balance("slurm", Amount(10, 10), Amount(0), 0) in current.manifest.last_budget
    )
    current = store.dispatch(current, EXPORT)
    finish(backend)
    settle(ledger, backend.jobs[1].intent.attempt_id, 0, cancelled=True)
    with pytest.raises(Hold, match="conflicting"):
        store.recover(current)


def test_retry_and_edited_balance(ledger: ScheduledAccounting) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, EXPORT)
    backend.jobs[0] = replace(backend.jobs[0], state="failed")
    current = store.recover(current)
    edited = replace(current.manifest, last_budget=())
    with pytest.raises(Hold):
        ledger.reserve(edited, Intent(EXPORT, uuid4()), int(time()))
    with pytest.raises(Hold, match="history"):
        ledger.check(replace(edited, attempts=()), int(time()))
    settle(ledger, backend.jobs[0].intent.attempt_id, 2, 1)
    current = store.dispatch(current, EXPORT)
    backend.jobs[1] = replace(backend.jobs[1], state="failed")
    settle(ledger, backend.jobs[1].intent.attempt_id, 2, 1)
    with pytest.raises(Hold, match="retry limit"):
        store.dispatch(current, EXPORT)
    assert len(backend.jobs) == 2


def test_resumption_requires_open_session(ledger: ScheduledAccounting) -> None:
    store, _, current = begin(ledger)
    settle(ledger, ledger.schedule.session, 8)
    with pytest.raises(Hold, match="closed session"):
        store.dispatch(current, EXPORT)
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "model")
    ).fetchone() == (8, 0, 0)


def test_concurrent_reservations(ledger: ScheduledAccounting) -> None:
    _, _, current = begin(ledger)
    barrier = Barrier(2)

    def attempt(intent: Intent) -> Intent | None:
        with connect(ledger.db.info.dbname, ledger.db.info.user) as db:
            barrier.wait(timeout=5)
            try:
                assert replace(ledger, db=db).reserve(
                    current.manifest, intent, int(time())
                )
                return intent
            except Hold as held:
                assert "history" in str(held)
                return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(attempt, (Intent(EXPORT, uuid4()), Intent(SECOND, uuid4())))
        )
    (winner,) = [i for i in results if i is not None]
    other = SECOND if winner.work == EXPORT else EXPORT
    # Both fit the budget. The stale caller must reconcile, then observe the cap.
    active = replace(current.manifest, attempts=(Attempt(winner, "job", "running"),))
    with pytest.raises(Hold, match="parallel"):
        ledger.reserve(active, Intent(other, uuid4()), int(time()))
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "slurm")
    ).fetchone() == (ledger.schedule.grant(winner.work).maximum.units, 3, 1)


def test_route_and_session_refusals(
    ledger: ScheduledAccounting, logins: dict[str, Connection]
) -> None:
    now = int(time())
    meter, *others = ledger.meters
    for invalid in (
        tuple(others),
        (replace(meter, enforced_until=now), *others),
        (replace(meter, observed_at=now - 121), *others),
        (replace(meter, limit=replace(meter.limit, source_id="other")), *others),
    ):
        with pytest.raises(Hold):
            replace(ledger, meters=invalid).start_session(now)
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "model")
    ).fetchone() == (0, 0, 0)
    with pytest.raises(Hold):
        ledger.check(Manifest(ledger.run, Notes()), now)
    with pytest.raises(Hold):
        replace(ledger, policy="changed").start_session(now)
    wrong = replace(ledger.schedule, publication=None)
    with pytest.raises(Hold):
        replace(ledger, schedule=wrong).start_session(now)
    controls = replace(ledger.schedule.controls, protected_revision="p000_base")
    with pytest.raises(Hold, match="revision"):
        replace(
            ledger, schedule=replace(ledger.schedule, controls=controls)
        ).start_session(now)
    store, _, current = begin(ledger)
    with pytest.raises(Hold):
        ledger.start_session(now)
    logins["owner"].execute(
        "UPDATE authority.route SET max_age_seconds = 1 WHERE scope_id = %s",
        (ledger.schedule.scope_id,),
    )
    with pytest.raises(Hold, match="route mismatch"):
        store.dispatch(current, EXPORT)


def test_manual_request_only(ledger: ScheduledAccounting, plan: Plan) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, EXPORT)
    finish(backend)
    current = store.recover(current)

    def request(
        *,
        publication: Publication = PUBLISH,
        manifest_sha256: str = DIGEST,
        checks: IntegrityChecks = PASSED,
        previous: ReleaseProfile | None = OLD,
        automatic: bool = False,
        calibration: tuple[SyntheticReport, ...] = (),
    ) -> Handoff:
        return request_publication(
            store,
            store.read(current.lease),
            ledger,
            now=int(time()),
            publication=publication,
            manifest_sha256=manifest_sha256,
            profile=NEW,
            previous=previous,
            checks=checks,
            automatic=automatic,
            calibration=calibration,
        )

    assert request() == {
        "manifest_sha256": DIGEST,
        "expected_generation": 2,
        "automatic": False,
        "rollback": False,
    }
    with pytest.raises(ValueError, match="distinct"):
        request(previous=NEW)
    with pytest.raises(Hold, match="previous"):
        request(previous=None)
    for invalid in (
        replace(PUBLISH, expected_generation=1),
        replace(PUBLISH, audience="other"),
        replace(PUBLISH, purpose="other"),
    ):
        with pytest.raises(Hold):
            request(publication=invalid)
    with pytest.raises(Hold):
        request(manifest_sha256="b" * 64)
    with pytest.raises(Hold, match="uncalibrated"):
        request(automatic=True)
    decisions = test_calibration.rejections(plan)
    failed = evaluate(plan, [replace(d, reviewer_accepts=True) for d in decisions])
    assert not failed.within_limit
    with pytest.raises(Hold, match="uncalibrated"):
        request(automatic=True, calibration=(failed,))
    passing = evaluate(plan, decisions)
    assert passing.within_limit
    with pytest.raises(Hold, match="synthetic"):
        request(automatic=True, calibration=(passing,))
    for checks in (
        replace(PASSED, current_rights=False),
        replace(PASSED, coverage=None),
    ):
        with pytest.raises(ValueError):
            request(checks=checks)
    with pytest.raises(Hold, match="stale"):
        request_publication(
            store,
            current,
            ledger,
            now=int(time()),
            publication=PUBLISH,
            manifest_sha256=DIGEST,
            profile=NEW,
            previous=OLD,
            checks=PASSED,
        )


@pytest.mark.parametrize("reason", ["revoked", "expired", "overrun", "within_ceiling"])
def test_authority_cannot_be_forged(
    ledger: ScheduledAccounting, logins: dict[str, Connection], reason: str
) -> None:
    store, backend, current = begin(ledger)
    current = store.dispatch(current, EXPORT)
    finish(backend)
    scope = ledger.schedule.scope_id
    producer = logins["producer"]
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        producer.execute(PROMOTE, (scope, DIGEST))
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        producer.execute(VERDICT, (scope, DIGEST, producer.info.user, DIGEST))
    owner = logins["owner"]
    try:
        if reason == "revoked":
            owner.execute(
                "UPDATE authority.principal SET enabled=false WHERE duty='approver'"
            )
        elif reason == "expired":
            owner.execute(
                """UPDATE authority.scope SET approved_at=clock_timestamp()-interval '2 hours',
                expires_at=clock_timestamp()-interval '1 hour' WHERE scope_id=%s""",
                (scope,),
            )
        elif reason == "overrun":
            settle(ledger, ledger.schedule.session, 11, expected="overrun")
        else:
            settle(ledger, backend.jobs[0].intent.attempt_id, 7, 3, expected="overrun")
            assert ledger.db.execute(BALANCE, (scope, "slurm")).fetchone() == (7, 3, 0)
            assert ledger.db.execute(BALANCE, (scope, "model")).fetchone() == (10, 0, 1)
            assert ledger.schedule.grant(SECOND).maximum == Amount(3, 3)
        with pytest.raises(Hold, match="protected accounting") as denied:
            request_publication(
                store,
                current,
                ledger,
                now=int(time()),
                publication=PUBLISH,
                manifest_sha256=DIGEST,
                profile=NEW,
                previous=OLD,
                checks=PASSED,
            )
        assert "inactive scope" in str(denied.value.__cause__)
        with pytest.raises(Hold, match="protected accounting") as denied:
            store.dispatch(store.read(current.lease), SECOND)
        assert "inactive scope" in str(denied.value.__cause__)
    finally:
        if reason == "revoked":
            owner.execute(
                "UPDATE authority.principal SET enabled=true WHERE duty='approver'"
            )


def test_journal_recovery(
    ledger: ScheduledAccounting, fresh: Connection, logins: dict[str, Connection]
) -> None:
    run = ledger.run
    lease = Lease(run.run_id, "broker", uuid4(), int(time()) + 60)
    job = Intent(EXPORT, uuid4())
    manifest = Manifest(run, Notes(), (Attempt(job, None),))
    bucket = Bucket()
    journal = Journal(bucket, run)
    initial = journal.write(lease, manifest, if_generation_match=0)
    backend = MemoryBackend()
    backend.jobs.append(JobRecord(job, "42", "succeeded", DIGEST, OUTPUT))
    resumed = replace(ledger, db=fresh)

    def recover(
        session: ScheduledAccounting = resumed,
        current: Lease = lease,
        database: str = fresh.info.dbname,
        accountant: str = fresh.info.user,
    ) -> Stored:
        return session.recover_journal(
            Journal(bucket, run),
            current,
            backend,
            database=database,
            accountant=accountant,
        )

    with pytest.raises(Hold):
        recover()  # No session. Unexpected reservation must roll back.
    ledger.start_session(int(time()))
    with pytest.raises(Hold):
        recover()  # No job reservation.
    assert ledger.reserve(Manifest(run, Notes()), job, int(time()))
    settle(ledger, job.attempt_id, 2, 1)
    with pytest.raises(Hold):
        recover(replace(ledger, db=logins["producer"]))
    with pytest.raises(Hold):
        recover(accountant="wrong")
    with pytest.raises(Hold):
        recover(database="wrong")
    with pytest.raises(Hold):
        recover(current=replace(lease, fence=uuid4()))
    assert journal.read() == initial
    saved = recover()
    assert saved == journal.read()
    assert saved.manifest.attempts == (
        Attempt(job, "42", "succeeded", DIGEST, DIGEST, DIGEST),
    )
    balances = {b.route: b for b in saved.manifest.last_budget}
    assert balances["slurm"].charged == Amount(2, 1)
    assert balances["model"].outstanding == 1
    assert recover().manifest == saved.manifest
    assert len(backend.jobs) == 1

    backend.jobs.append(replace(backend.jobs[0], job_id="43"))
    with pytest.raises(Hold):
        recover()
    held = journal.read()
    assert held.manifest == replace(saved.manifest, inspecting=True)
    backend.jobs.pop()
    with pytest.raises(Hold):
        recover()
    assert journal.read() == held


def test_journal_takeover_during_inspection(ledger: ScheduledAccounting) -> None:
    run = ledger.run
    ledger.start_session(int(time()))
    job = Intent(EXPORT, uuid4())
    assert ledger.reserve(Manifest(run, Notes()), job, int(time()))
    journal = Journal(Bucket(), run)
    lease = Lease(run.run_id, "first", uuid4(), int(time()) + 60)
    successor = replace(lease, holder="second", fence=uuid4())
    journal.write(
        lease, Manifest(run, Notes(), (Attempt(job, "42"),)), if_generation_match=0
    )

    class RacingInspector:
        def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
            marked = journal.read()
            assert marked.manifest.inspecting
            journal.write(
                successor, marked.manifest, if_generation_match=marked.generation
            )
            return (JobRecord(job, "42", "running"),)

    with pytest.raises(Hold):
        ledger.recover_journal(
            journal,
            lease,
            RacingInspector(),
            database=ledger.db.info.dbname,
            accountant=ledger.db.info.user,
        )
    held = journal.read()
    assert held.lease == successor
    assert held.manifest.inspecting


@pytest.mark.parametrize(
    "case", ["expired", "missing", "stale", "cancelled", "early", "marker", "final"]
)
def test_inspection_failure(ledger: ScheduledAccounting, case: str) -> None:
    run = ledger.run
    ledger.start_session(int(time()))
    intent = Intent(EXPORT, uuid4())
    assert ledger.reserve(Manifest(run, Notes()), intent, int(time()))
    if case == "cancelled":
        settle(ledger, intent.attempt_id, 0, cancelled=True)
    if case == "early":
        settle(ledger, intent.attempt_id, 2, 1)
    if case == "missing":
        ledger = replace(ledger, meters=())
    if case == "stale":
        ledger = replace(
            ledger, meters=tuple(replace(m, observed_at=1) for m in ledger.meters)
        )

    bucket = Bucket()
    journal = Journal(bucket, run)
    lease = Lease(
        run.run_id, "broker", uuid4(), 1 if case == "expired" else int(time()) + 60
    )
    manifest = Manifest(run, Notes(), (Attempt(intent, "42"),))
    original = journal.write(lease, manifest, if_generation_match=0)
    bucket.lose_ack = case == "marker"

    class Inspector:
        def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
            bucket.lose_ack = case == "final"
            return (JobRecord(intent, "42", "running"),)

    def recover() -> Stored:
        return ledger.recover_journal(
            journal,
            lease,
            Inspector(),
            database=ledger.db.info.dbname,
            accountant=ledger.db.info.user,
        )

    with pytest.raises(Hold):
        recover()
    saved = journal.read()
    if case in {"early", "marker"}:
        assert saved.manifest == replace(manifest, inspecting=True)
        bucket.lose_ack = False
        with pytest.raises(Hold):
            recover()
        assert journal.read() == saved
    elif case == "final":
        assert not saved.manifest.inspecting
        assert saved.manifest.attempts[0].state == "running"
    else:
        assert saved == original
    expected = {"early": (2, 1, 0), "cancelled": (0, 0, 0)}.get(case, (6, 3, 1))
    assert ledger.db.execute(BALANCE, (run.scope_id, "slurm")).fetchone() == expected


def test_journal_batch(ledger: ScheduledAccounting, evidence: BatchEvidence) -> None:
    ledger.start_session(int(time()))
    run = ledger.run
    job = Intent(ledger.schedule.tasks[-1].grant.work, uuid4())
    assert ledger.reserve(Manifest(run, Notes()), job, int(time()))
    attempt = Attempt(job, job.intended_id)
    journal = Journal(Bucket(), run)
    lease = Lease(run.run_id, "broker", uuid4(), int(time()) + 60)
    initial = journal.write(
        lease, Manifest(run, Notes(), (attempt,)), if_generation_match=0
    )
    backend = MemoryBackend()
    backend.jobs.append(JobRecord(job, job.intended_id or "", "pending"))
    bound = recorded(attempt, evidence.saved_container).bind(evidence.probe)
    evidence.matches = (Observation(bound, "pending", "example-log"),)

    def recover(account: ScheduledAccounting) -> Stored:
        return account.recover_journal(
            journal,
            lease,
            backend,
            database=ledger.db.info.dbname,
            accountant=ledger.db.info.user,
        )

    with pytest.raises(Hold):
        recover(replace(ledger, inspect_batch=None))
    assert journal.read() == initial
    assert recover(ledger).manifest.attempts[0].state == "pending"
    evidence.matches = (Observation(bound, "running", "example-log"),)
    with pytest.raises(Hold):
        recover(ledger)
    assert journal.read().manifest.inspecting


@pytest.mark.parametrize(
    ("state", "staged", "problem"),
    [
        ("succeeded", None, "absent"),
        ("succeeded", b"wrong", "wrong"),
        ("succeeded", None, "refresh"),
        ("failed", None, "log"),
        ("failed", b"partial", "partial"),
        ("running", None, "log"),
        ("running", None, "image"),
    ],
)
def test_incomplete_scheduler_history(
    ledger: ScheduledAccounting,
    evidence: BatchEvidence,
    state: str,
    staged: bytes | None,
    problem: str,
) -> None:
    store, _, current = begin(ledger)
    current = store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    attempt = current.manifest.attempts[0]
    job = recorded(attempt, evidence.saved_container).bind(evidence.probe)
    observed_job = replace(job, image="other") if problem == "image" else job
    evidence.matches = (
        Observation(
            observed_job, state, "" if problem == "log" else "example-log", staged
        ),
    )
    evidence.slurm = SlurmResult(
        evidence.probe.slurm_job_id, evidence.saved_container, b"v1 10\n", b"sum=55"
    )

    class Backend(MemoryBackend):
        def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
            return evidence.snapshot().lookup(intent, job_id)

    backend = Backend()
    recovered = MemoryStore(
        current.manifest, frozenset({"next"}), lambda: int(time()), ledger, backend
    )
    next_lease = recovered.acquire(ledger.run.run_id, "next", 60).lease
    with pytest.raises(Hold):
        recovered.recover(recovered.read(next_lease))
    previous = recovered.read(next_lease).manifest.attempts[0]
    assert previous.state == state and previous.output_digest is None
    if problem == "refresh":
        evidence.matches = (Observation(job, "succeeded", "example-log", b"sum=55"),)
        refreshed = recovered.recover(recovered.read(next_lease))
        (verified,) = refreshed.manifest.attempts
        assert verified.output_digest == sha256(b"sum=55").hexdigest()
        assert evidence.snapshot()(verified) == ("succeeded", verified.output_digest)
        assert not backend.jobs
        return
    if state == "running":
        evidence.matches = ()
        evidence.nonexecution = job
        settle(ledger, job.attempt_id, 0, cancelled=True)
    elif state == "failed":
        evidence.matches = (Observation(job, "succeeded", "example-log", b"sum=55"),)
    else:
        evidence.matches = (Observation(job, "failed", "example-log"),)
    with pytest.raises(Hold):
        recovered.recover(recovered.read(next_lease))
    with pytest.raises(Hold):
        recovered.dispatch(recovered.read(next_lease), SECOND)
    retained = recovered.read(next_lease).manifest.attempts[0]
    assert retained.state == state and retained.terminal_conflict == (state == "failed")
    assert not backend.jobs


@pytest.mark.parametrize("case", ["duration", "saved_image"])
def test_invalid_snapshot_before_dispatch(
    ledger: ScheduledAccounting, evidence: BatchEvidence, case: str
) -> None:
    snapshot = evidence.snapshot()
    if case == "duration":
        snapshot = replace(snapshot, max_seconds=299)
    else:
        snapshot = replace(
            snapshot,
            saved_container=replace(
                snapshot.saved_container, squashfs="sha256:" + "0" * 64
            ),
        )
    store, backend, current = begin(replace(ledger, inspect_batch=snapshot))
    with pytest.raises(Hold, match="invalid probe binding"):
        store.dispatch(current, ledger.schedule.tasks[-1].grant.work)
    assert not backend.jobs
    assert store.read(current.lease).manifest.preparing is None
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "batch")
    ).fetchone() == (0, 0, 0)


def test_confirm_empty_search_for_unreserved_preparation(
    ledger: ScheduledAccounting, evidence: BatchEvidence
) -> None:
    ledger.start_session(int(time()))
    intent = Intent(ledger.schedule.tasks[-1].grant.work, uuid4())
    attempt = Attempt(intent, intent.intended_id)
    expected = recorded(attempt, evidence.saved_container).bind(evidence.probe)
    empty = replace(evidence.snapshot(), verified_empty=expected)
    with pytest.raises(Hold):
        evidence.snapshot().lookup(intent, intent.intended_id)
    with pytest.raises(Hold):
        replace(empty, verified_empty=replace(expected, attempt_id=uuid4())).lookup(
            intent, intent.intended_id
        )

    class Backend(MemoryBackend):
        def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
            return empty.lookup(intent, job_id)

    account = replace(ledger, inspect_batch=empty)
    prepared = Manifest(ledger.run, Notes(), preparing=intent)
    store = MemoryStore(
        prepared, frozenset({"next"}), lambda: int(time()), account, Backend()
    )
    current = store.recover(store.acquire(ledger.run.run_id, "next", 60))
    assert current.manifest.preparing is None and not current.manifest.attempts
    assert ledger.reserve(current.manifest, intent, int(time()))
    reserved = MemoryStore(
        prepared, frozenset({"next"}), lambda: int(time()), account, Backend()
    )
    with pytest.raises(Hold, match="missing submission"):
        reserved.recover(reserved.acquire(ledger.run.run_id, "next", 60))
