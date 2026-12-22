"""Rehearse as separate authenticated logins in disposable CI only."""

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from threading import Barrier
from time import time
from uuid import UUID, uuid4

import psycopg
import pytest

from prima_cell_kg.calibration import Plan, SyntheticReport, evaluate
from prima_cell_kg.checkpoint import (
    Amount,
    Balance,
    Checkpoint,
    Hold,
    Intent,
    Manifest,
    MemoryBackend,
    MemoryStore,
    Notes,
)
from prima_cell_kg.operations import IntegrityChecks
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
from tests.test_operations import NEW, PASSED
from tests.test_unattended import EXPORT, PUBLISH, SECOND
from tools.batch_handoff import (
    Observation,
    Probe,
    Receipt,
    Recorded,
    SlurmResult,
    inspect,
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


@pytest.fixture
def ledger(
    example: tuple[Schedule, Probe], logins: dict[str, Connection]
) -> ScheduledAccounting:
    schedule, _ = example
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
        tuple(Meter(key, limit, now, now + 120) for limit in limits),
    )


def begin(ledger: ScheduledAccounting) -> tuple[MemoryStore, MemoryBackend, Checkpoint]:
    ledger.start_session(int(time()))
    backend = MemoryBackend()
    run = ledger.run
    manifest = Manifest(run, Notes(approvals=("forged",), reviews=("producer",)))
    store = MemoryStore(
        manifest, frozenset({"timer"}), lambda: int(time()), ledger, backend
    )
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
) -> None:
    source = "test-source-id"
    stamp = ledger.db.execute("SELECT clock_timestamp()").fetchall()[0][0]
    values = (attempt, source, uuid4().hex, stamp, amount, gpu, False)
    assert ledger.db.execute(SETTLE, values).fetchone() == (expected,)
    assert ledger.db.execute(SETTLE, values).fetchone() == ("replay",)


def test_lost_ack_and_delayed_billing(
    ledger: ScheduledAccounting, example: tuple[Schedule, Probe]
) -> None:
    schedule, probe = example
    store, backend, current = begin(ledger)
    backend.lose_ack = True
    work = schedule.tasks[-1].grant.work
    with pytest.raises(Hold, match="lost acknowledgement"):
        store.dispatch(current, work)
    saved = store.read(current.lease).manifest
    # Another session reloads the durable reservation and the modeled checkpoint.
    resumed = replace(ledger)
    broker = MemoryStore(
        saved, frozenset({"next"}), lambda: int(time()), resumed, backend
    )
    current = broker.acquire(schedule.run_id, "next", 60)
    job = backend.jobs.pop()
    with pytest.raises(Hold):
        broker.dispatch(current, SECOND)
    assert resumed.db.execute(BALANCE, (schedule.scope_id, "batch")).fetchone() == (
        630,
        0,
        1,
    )
    backend.jobs.append(job)
    current = broker.recover(broker.read(current.lease))
    (attempt,) = current.manifest.attempts
    assert attempt.state == "pending" and len(backend.jobs) == 1
    assert work.batch is not None
    recorded = Recorded(
        work.batch.project,
        work.batch.region,
        attempt.intent.attempt_id,
        attempt.job_id,
        work.request_digest,
        work.route,
        attempt.state,
        attempt.output_digest,
    )
    bound = recorded.bind(probe)
    with pytest.raises(Hold, match="parallel"):
        broker.dispatch(current, EXPORT)
    finish(backend, b"sum=55")
    current = broker.recover(broker.read(current.lease))
    matches = (Observation(bound, "succeeded", "example-log", b"sum=55"),)
    slurm = SlurmResult(probe.slurm_job_id, probe.squashfs, b"v1 10\n", b"sum=55")
    delayed = inspect(probe, recorded, matches, slurm=slurm)
    assert (
        delayed.outstanding
        and delayed.output_digest == current.manifest.attempts[0].output_digest
    )
    assert (
        Balance("batch", Amount(1000), Amount(delayed.charged_usd_micros), 1)
        in current.manifest.last_budget
    )
    final = inspect(
        probe, recorded, matches, slurm=slurm, receipt=Receipt(bound, 315, 315)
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

    def attempt(intent: Intent) -> bool:
        with connect(ledger.db.info.dbname, ledger.db.info.user) as db:
            barrier.wait(timeout=5)
            try:
                return replace(ledger, db=db).reserve(
                    current.manifest, intent, int(time())
                )
            except Hold:
                return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(attempt, (Intent(EXPORT, uuid4()), Intent(SECOND, uuid4())))
        )
    assert sorted(results) == [False, True]
    assert ledger.db.execute(
        BALANCE, (ledger.schedule.scope_id, "slurm")
    ).fetchone() == (6, 3, 1)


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
            checks=PASSED,
        )


@pytest.mark.parametrize("reason", ["revoked", "expired", "overrun"])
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
        else:
            settle(ledger, ledger.schedule.session, 11, expected="overrun")
        with pytest.raises(Hold):
            request_publication(
                store,
                current,
                ledger,
                now=int(time()),
                publication=PUBLISH,
                manifest_sha256=DIGEST,
                profile=NEW,
                checks=PASSED,
            )
        with pytest.raises(Hold):
            store.dispatch(store.read(current.lease), SECOND)
    finally:
        if reason == "revoked":
            owner.execute(
                "UPDATE authority.principal SET enabled=true WHERE duty='approver'"
            )
