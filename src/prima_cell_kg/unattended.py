"""Protected accounting for one approved schedule and its checkpoint.

An independent operator supplies configuration, meter evidence and the
accountant connection. No scheduler, provider or publisher access.
"""

import json
import re
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import asdict, astuple, dataclass, replace
from hashlib import sha256
from typing import Any, Literal, Protocol, TypedDict, cast
from uuid import UUID

import psycopg
from psycopg.pq import TransactionStatus

from prima_cell_kg.authority import model_bound
from prima_cell_kg.calibration import SyntheticReport
from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Balance,
    BatchTarget,
    Checkpoint,
    Exposure,
    Grant,
    Hold,
    Inspector,
    Intent,
    Lease,
    Manifest,
    Notes,
    Reservation,
    RestrictedStore,
    Route,
    Run,
    Work,
    reconcile,
)
from prima_cell_kg.checkpoint_storage import Journal, Stored
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.operations import (
    IntegrityChecks,
    ReleaseProfile,
    Removal,
    compare_releases,
)
from prima_cell_kg.schema import verify_revision

Connection = psycopg.Connection[tuple[object, ...]]
_UNITS: dict[Route, str] = {
    "batch": "usd_micros",
    "model": "tokens",
    "slurm": "cpu_seconds",
}


def _require(ok: bool, reason: str) -> None:
    if not ok:
        raise Hold(reason)


def server_time(db: Connection, *, database: str, accountant: str) -> int:
    """Read protected time on the pinned accountant session."""
    _require(
        db.autocommit and db.info.transaction_status == TransactionStatus.IDLE,
        "dedicated idle accountant required",
    )
    row = db.execute(
        """SELECT pg_catalog.current_database(), session_user, current_user,
                  floor(extract(epoch FROM pg_catalog.clock_timestamp()))::bigint"""
    ).fetchone()
    if (
        row is None
        or row[:3] != (database, accountant, accountant)
        or type(row[3]) is not int
    ):
        raise Hold("unexpected accountant session")
    return row[3]


def _positive(value: int) -> bool:
    return type(value) is int and value > 0


@dataclass(frozen=True)
class Limit:
    route: Route
    unit: str
    ceiling: int
    gpu_seconds_ceiling: int
    source_id: str
    max_age_seconds: int


@dataclass(frozen=True)
class Task:
    """The request digest must cover the exact operation, inputs and resources."""

    grant: Grant
    data_class: str
    destination: str
    max_seconds: int  # From acceptance through the last billable interval.


@dataclass(frozen=True)
class Publication:
    """Permission to ask for manual review of one manifest-producing task."""

    task: str
    release: UUID
    audience: str
    purpose: str
    expected_generation: int


@dataclass(frozen=True)
class Controls:
    target: BatchTarget
    registry: str
    protected_revision: str
    limits: tuple[Limit, ...]
    max_attempts: int
    max_parallel_jobs: int

    def __post_init__(self) -> None:
        _require(
            _positive(self.max_attempts) and _positive(self.max_parallel_jobs),
            "missing limits",
        )
        routes = {limit.route: limit for limit in self.limits}
        _require(
            len(routes) == len(self.limits) and routes.keys() == _UNITS.keys(),
            "missing or duplicate route",
        )
        object.__setattr__(self, "limits", tuple(routes[key] for key in sorted(routes)))
        for limit in self.limits:
            _require(bool(limit.source_id.strip()), "missing receipt source")
            _require(
                limit.unit == _UNITS[limit.route]
                and _positive(limit.max_age_seconds)
                and _positive(limit.ceiling),
                "invalid route limit",
            )
            Amount(limit.ceiling, limit.gpu_seconds_ceiling)
            _require(
                limit.route == "slurm" or limit.gpu_seconds_ceiling == 0,
                "unexpected GPU limit",
            )

    @classmethod
    def from_plan(cls, plan: Mapping[str, Any]) -> "Controls":
        """Extract proposed bounds from a verified development_plan."""
        _require(plan["environment"] == "development", "development only")
        return cls(
            BatchTarget(plan["project"], plan["region"]),
            plan["registry"],
            plan["sql"]["revisions"]["protected"],
            tuple(
                Limit(route, **values)
                for route, values in sorted(plan["proposed_routes"].items())
            ),
            plan["max_attempts"],
            plan["max_parallel_jobs"],
        )


@dataclass(frozen=True)
class Schedule:
    run_id: str
    objective: str
    inputs: tuple[str, ...]
    revision: str
    image: str
    session: UUID
    acceptance_seconds: int  # Maximum delay between reservation and acceptance.
    main_cap: int
    delegate_caps: tuple[int, ...]
    tasks: tuple[Task, ...]
    controls: Controls
    publication: Publication | None = None
    container: ContainerImage | None = None

    @property
    def scope_id(self) -> str:
        # The approver records this exact scope key in the existing ledger.
        config = json.dumps(
            asdict(self),
            default=str,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        return sha256(b"schedule-v2\0" + config.encode()).hexdigest()

    def run(self, policy: str) -> Run:
        # The policy can itself include scope_id. The ledger checks both.
        _require(bool(policy.strip()), "missing policy")
        return Run(
            self.run_id,
            self.scope_id,
            policy,
            self.objective,
            self.inputs,
            self.revision,
            self.image,
            self.container,
        )

    def task(self, work: Work) -> Task:
        for task in self.tasks:
            if task.grant.work == work:
                return task
        raise Hold("work outside approved scope")

    def grant(self, work: Work) -> Grant:
        return self.task(work).grant

    @property
    def session_intent(self) -> Intent:
        return Intent(
            next(t.grant.work for t in self.tasks if t.grant.work.route == "model"),
            self.session,
        )

    def __post_init__(self) -> None:
        _require(
            type(self.session) is UUID and self.session.version == 4,
            "invalid session attempt",
        )
        _require(_positive(self.acceptance_seconds), "invalid dispatch window")
        if self.container is not None or any(
            t.grant.work.route != "model" for t in self.tasks
        ):
            _require(
                isinstance(self.container, ContainerImage)
                and self.container.oci_manifest == "sha256:" + self.image
                and self.container.matches_target(
                    self.controls.target.project, self.controls.target.region
                )
                and self.container.reference.rsplit("/", 1)[0]
                == self.controls.registry,
                "invalid image target",
            )
            _require(
                self.container is None
                or self.container.converted
                or all(t.grant.work.route != "slurm" for t in self.tasks),
                "Slurm work needs a converted image",
            )
        names = {t.grant.work.name for t in self.tasks}
        digests = {t.grant.work.request_digest for t in self.tasks}
        _require(len(names) == len(digests) == len(self.tasks), "duplicate work")
        _require(
            bool(self.inputs)
            and all(
                re.fullmatch("[0-9a-f]{64}", d)
                for d in (*self.inputs, self.image, *digests)
            ),
            "invalid digest",
        )
        labels = [
            self.run_id,
            self.objective,
            self.revision,
            self.controls.registry,
            self.controls.protected_revision,
            self.controls.target.project,
            self.controls.target.region,
        ]
        routes = {limit.route: limit for limit in self.controls.limits}
        models = [t for t in self.tasks if t.grant.work.route == "model"]
        _require(
            len(models) == 1
            and models[0].grant.maximum
            == Amount(*model_bound(self.main_cap, *self.delegate_caps)),
            "session or delegate bound mismatch",
        )
        for task in self.tasks:
            grant = task.grant
            work = grant.work
            labels.extend((work.name, task.data_class, task.destination))
            _require(
                work.route in routes
                and work.batch
                == (self.controls.target if work.route == "batch" else None),
                "invalid target",
            )
            limit = routes[work.route]
            _require(
                _positive(task.max_seconds)
                and (work.route != "batch" or task.max_seconds >= 600)
                and grant.maximum.units > 0
                and grant.maximum.fits(Amount(limit.ceiling, limit.gpu_seconds_ceiling))
                and _positive(grant.max_attempts)
                and grant.max_attempts <= self.controls.max_attempts
                and (work.route == "slurm" or grant.max_attempts == 1),
                "invalid attempt bound",
            )
        if self.publication is not None:
            publication = self.publication
            labels.extend((publication.audience, publication.purpose))
            _require(
                type(publication.release) is UUID
                and publication.release.int != 0
                and publication.task in names
                and publication.task != self.session_intent.work.name
                and type(publication.expected_generation) is int
                and publication.expected_generation >= 0,
                "invalid publication scope",
            )
        _require(
            all(type(s) is str and s and s == s.strip() for s in labels),
            "missing scope",
        )


@dataclass(frozen=True)
class Meter:
    """Independent synthetic confirmation of a still-enforced route bound."""

    scope_id: str
    limit: Limit
    observed_at: int
    enforced_until: int


class BatchInspector(Protocol):
    """Trusted offline adapter over a verified probe and independent observations."""

    def binding(self) -> tuple[BatchTarget, ContainerImage, str, Amount, int]:
        """Return target, pinned image, request digest, all-in cost and duration."""
        ...

    def __call__(self, attempt: Attempt) -> tuple[str, str | None]:
        """Check both phases or verified nonexecution. Raise ValueError on uncertainty."""
        ...


@dataclass(frozen=True)
class ScheduledAccounting:
    """Checkpoint Accounting adapter for one protected scope and model session."""

    db: Connection
    schedule: Schedule
    policy: str
    meters: tuple[Meter, ...]
    # The fixture bridges tools.batch_handoff.inspect to the installed package.
    # Inspect only precollected records inside the accountant transaction.
    inspect_batch: BatchInspector | None = None

    @property
    def run(self) -> Run:
        return self.schedule.run(self.policy)

    def _reserve(self, intent: Intent) -> bool:
        run = self.run
        bound = self.schedule.grant(intent.work).maximum
        row = self.db.execute(
            "SELECT authority.reserve(%s, %s, %s, %s, %s, %s, %s)",
            (
                run.scope_id,
                run.policy_version,
                intent.attempt_id,
                intent.work.route,
                intent.work.request_digest,
                bound.units,
                bound.gpu_seconds,
            ),
        ).fetchone()
        if row is None or type(row[0]) is not bool:
            raise Hold("uncertain reservation")
        return row[0]

    @contextmanager
    def _locked(self, run: Run, *, start: bool = False) -> Iterator[None]:
        _require(run == self.run, "schedule mismatch")
        _require(
            self.db.autocommit
            and self.db.info.transaction_status == TransactionStatus.IDLE,
            "dedicated idle accountant required",
        )
        try:
            with self.db.transaction():
                try:
                    verify_revision(
                        self.db, "protected", self.schedule.controls.protected_revision
                    )
                except RuntimeError as error:
                    raise Hold("unverified protected revision") from error
                # Exact replay checks the current approver, expiry and holds,
                # and serializes the whole inspection with every reservation.
                # If missing on resume, roll back the unexpected insert.
                _require(
                    self._reserve(self.schedule.session_intent) is start,
                    "session reservation mismatch",
                )
                yield
        except psycopg.errors.RaiseException as error:
            # The ledger functions raise fixed texts without private values.
            reason = error.diag.message_primary
            raise Hold(f"protected accounting refused: {reason}") from error
        except psycopg.Error as error:
            raise Hold("protected accounting unavailable or denied") from error

    def start_session(self, now: int) -> None:
        """Reserve the main session and all delegates before synthetic use."""
        with self._locked(self.run, start=True):
            self._inspect(Manifest(self.run, Notes()), now)

    def _history(self, run: Run) -> dict[UUID, tuple[object, ...]]:
        rows = self.db.execute(
            """SELECT attempt_id, route, request_digest, max_units, max_gpu_seconds, cancelled,
                      floor(extract(epoch FROM reserved_at))::bigint
               FROM authority.reservation LEFT JOIN authority.receipt USING (attempt_id)
               WHERE scope_id = %s""",
            (run.scope_id,),
        )
        history = {}
        for key, *values in rows:
            if type(key) is not UUID or type(values[-1]) is not int:
                raise Hold("invalid attempt")
            history[key] = tuple(values)
        return history

    def _status(self, intent: Intent, record: tuple[object, ...]) -> Reservation:
        bound = self.schedule.grant(intent.work).maximum
        _require(
            record[:4]
            == (
                intent.work.route,
                intent.work.request_digest,
                bound.units,
                bound.gpu_seconds,
            ),
            "reservation mismatch",
        )
        return "cancelled" if record[4] is True else "reserved"

    def reservation(self, run: Run, intent: Intent) -> Reservation:
        with self._locked(run):
            record = self._history(run).get(intent.attempt_id)
            return "absent" if record is None else self._status(intent, record)

    def _probe(self, work: Work) -> BatchInspector:
        inspector = self.inspect_batch
        if inspector is None:
            raise Hold("missing Batch inspector")
        _require(
            inspector.binding()
            == (
                work.batch,
                self.schedule.container,
                work.request_digest,
                self.schedule.grant(work).maximum,
                self.schedule.task(work).max_seconds,
            ),
            "Batch probe or bound mismatch",
        )
        return inspector

    def _registered(self, manifest: Manifest) -> dict[UUID, tuple[object, ...]]:
        _require(
            not manifest.inspecting and manifest.preparing is None,
            "unfinished reconciliation",
        )
        schedule = self.schedule
        history = self._history(manifest.run)
        attempts = manifest.attempts
        keys = {a.intent.attempt_id for a in attempts} | {schedule.session}
        _require(
            len(keys) == len(attempts) + 1
            and keys == history.keys()
            and history[schedule.session][4] is None,
            "incomplete history or closed session",
        )
        for attempt in attempts:
            self._status(attempt.intent, history[attempt.intent.attempt_id])
            _require(
                attempt.intent.work.route != "model" and not attempt.terminal_conflict,
                "conflicting attempt or receipt",
            )
        return history

    def _check_history(self, manifest: Manifest) -> dict[UUID, int]:
        history = self._registered(manifest)
        for attempt in manifest.attempts:
            record = history[attempt.intent.attempt_id]
            _require(
                (record[4] is True) == (attempt.state == "cancelled")
                and (
                    record[4] is not False or attempt.state in ("failed", "succeeded")
                ),
                "conflicting attempt or receipt",
            )

            if attempt.intent.work.route == "batch":
                inspector = self._probe(attempt.intent.work)
                if attempt.state == "unknown":
                    continue
                try:
                    observed = inspector(attempt)
                except ValueError as error:
                    raise Hold("unverified Batch evidence") from error
                _require(
                    observed == (attempt.state, attempt.output_digest),
                    "conflicting Batch evidence",
                )

        return {key: cast(int, row[5]) for key, row in history.items()}

    def _coverage(
        self,
        manifest: Manifest,
        reserved: dict[UUID, int],
        proposed: Work | None,
        now: int,
        scope_expiry: int,
    ) -> int:
        schedule = self.schedule
        windows = {m.limit.route: m.enforced_until for m in self.meters}
        # Round down the protected timestamp. This can only shorten the session.
        end = (
            reserved[schedule.session]
            + schedule.task(schedule.session_intent.work).max_seconds
        )
        _require(windows["model"] >= end, "short model enforcement")
        _require(now < end, "expired model session")
        horizon = min(end, scope_expiry)
        if proposed is not None:
            duration = schedule.acceptance_seconds + schedule.task(proposed).max_seconds
            _require(
                now + duration < min(windows[proposed.route], horizon),
                "short enforcement window",
            )
        for attempt in manifest.attempts:
            if attempt.state not in ("unknown", "pending", "running"):
                continue
            intent = attempt.intent
            # Cap acceptance so that later inspections can use a fixed,
            # conservative end even when acknowledgement was lost.
            accept_by = reserved[intent.attempt_id] + schedule.acceptance_seconds
            if attempt.state == "unknown":
                end = min(end, accept_by)
            last_billable = accept_by + schedule.task(intent.work).max_seconds
            end = min(end, last_billable)
            _require(
                windows[intent.work.route] >= last_billable and last_billable < horizon,
                "short enforcement window",
            )
        return end

    def _meter_deadline(self, run: Run, now: int) -> int:
        limits = self.schedule.controls.limits
        _require(
            len(self.meters) == len(limits)
            and {m.limit for m in self.meters} == set(limits),
            "missing enforcement",
        )
        deadline = self.meters[0].enforced_until
        for meter in self.meters:
            _require(
                meter.scope_id == run.scope_id
                and _positive(meter.observed_at)
                and _positive(meter.enforced_until)
                and meter.observed_at <= now,
                "invalid enforcement",
            )
            deadline = min(
                deadline,
                meter.enforced_until,
                meter.observed_at + meter.limit.max_age_seconds,
            )
        return deadline

    def _inspect(
        self, manifest: Manifest, now: int, proposed: Work | None = None
    ) -> Exposure:
        _require(_positive(now), "invalid observation time")
        reserved = self._check_history(manifest)
        limits = self.schedule.controls.limits
        balances = []
        rows = self.db.execute(
            """SELECT e.route, e.unit, e.ceiling, e.gpu_seconds_ceiling, r.source_id,
                      r.max_age_seconds, e.charged::bigint, e.gpu_charged::bigint,
                      e.outstanding, floor(extract(epoch FROM s.expires_at))::bigint,
                      floor(extract(epoch FROM clock_timestamp()))::bigint
               FROM authority.exposure e JOIN authority.route r USING (scope_id, route)
               JOIN authority.scope s USING (scope_id)
               WHERE scope_id = %s ORDER BY e.route""",
            (manifest.run.scope_id,),
        ).fetchall()
        _require(len(rows) == len(limits), "missing route")
        for limit, row in zip(limits, rows, strict=True):
            _require(row[:6] == astuple(limit), "route mismatch")
            _require(all(type(n) is int for n in row[6:]), "invalid exposure")
            units, gpu, pending = cast(tuple[int, int, int], row[6:9])
            ceiling = Amount(limit.ceiling, limit.gpu_seconds_ceiling)
            charged = Amount(units, gpu)
            _require(charged.fits(ceiling), "budget exceeded")
            balances.append(Balance(limit.route, ceiling, charged, pending))

        scope_expiry, server_time = cast(tuple[int, int], rows[-1][9:])
        deadline = min(
            scope_expiry,
            self._meter_deadline(manifest.run, min(now, server_time)),
            self._coverage(
                manifest, reserved, proposed, max(now, server_time), scope_expiry
            ),
        )
        _require(
            max(now, server_time) < deadline,
            "expired authority or enforcement",
        )
        return Exposure(deadline, tuple(balances))

    def recover_journal(
        self,
        journal: Journal,
        lease: Lease,
        evidence: Inspector,
        *,
        database: str,
        accountant: str,
    ) -> Stored:
        """Refresh a broker-held checkpoint from independently collected records.

        The broker supplies the authenticated connection and trusted pins, lease,
        bucket and evidence. This never acquires a lease or authorizes dispatch.
        """

        def clock() -> int:
            now = server_time(self.db, database=database, accountant=accountant)
            _require(now < lease.expires_at, "expired recovery lease")
            return now

        try:
            _require(journal.expected == self.run, "schedule mismatch")
            clock()
            saved = journal.read()
            _require(saved.lease == lease, "stale recovery lease")
            manifest = saved.manifest
            # A receipt may already have arrived for a job still marked unknown.
            # Bind every reservation first, then compare states after inspection.
            with self._locked(manifest.run):
                history = self._registered(manifest)
                for attempt in manifest.attempts:
                    _require(
                        history[attempt.intent.attempt_id][4] is not True
                        and attempt.state != "cancelled",
                        "independent cancellation resolution required",
                    )
                    if attempt.intent.work.route == "batch":
                        self._probe(attempt.intent.work)
            now = clock()
            _require(
                now < self._meter_deadline(manifest.run, now), "expired enforcement"
            )
            marker = journal.write(
                lease,
                replace(manifest, inspecting=True),
                if_generation_match=saved.generation,
            )
            # Journal IO and scheduler lookup run outside the scope lock.
            # The accountant rechecks precollected Batch evidence under lock.
            # Uncertain inspections leave the marker for independent recovery.
            clock()
            refreshed = replace(
                manifest,
                attempts=tuple(reconcile(item, evidence) for item in manifest.attempts),
            )
            exposure = self.check(refreshed, clock())
            _require(clock() < exposure.valid_until, "expired exposure")
            result = journal.write(
                lease,
                replace(refreshed, last_budget=exposure.balances),
                if_generation_match=marker.generation,
            )
            _require(journal.read() == result, "checkpoint changed during recovery")
            _require(clock() < exposure.valid_until, "expired exposure")
            return result
        except Exception:  # noqa: BLE001 - never forward provider diagnostics
            raise Hold("Unconfirmed recovery. Reconcile independently") from None

    def check(self, manifest: Manifest, now: int) -> Exposure:
        with self._locked(manifest.run):
            return self._inspect(manifest, now)

    def reserve(self, manifest: Manifest, intent: Intent, now: int) -> bool:
        grant = self.schedule.grant(intent.work)
        with self._locked(manifest.run):
            self._inspect(manifest, now, intent.work)
            if intent.work.route == "batch":
                self._probe(intent.work)
            active = sum(a.state in ("pending", "running") for a in manifest.attempts)
            prior = [a for a in manifest.attempts if a.intent.work == intent.work]
            _require(
                active < self.schedule.controls.max_parallel_jobs, "parallel job limit"
            )
            _require(
                intent.work.route != "model"
                and all(a.state != "unknown" for a in manifest.attempts)
                and len(prior) < grant.max_attempts
                and all(a.state in ("failed", "cancelled") for a in prior),
                "unknown outcome, duplicate or retry limit",
            )
            return self._reserve(intent)


class Handoff(TypedDict):
    manifest_sha256: str
    expected_generation: int
    automatic: Literal[False]
    rollback: Literal[False]


def request_publication(
    store: RestrictedStore,
    current: Checkpoint,
    accounting: ScheduledAccounting,
    *,
    now: int,
    publication: Publication,
    manifest_sha256: str,
    previous: ReleaseProfile | None,
    profile: ReleaseProfile,
    checks: IntegrityChecks,
    removed: Mapping[Removal, int] | None = None,
    automatic: bool = False,
    calibration: tuple[SyntheticReport, ...] = (),
) -> Handoff:
    """Build keyword arguments for the restricted publisher's Request only."""
    if automatic is not False:
        if not calibration or not all(report.within_limit for report in calibration):
            raise Hold("uncalibrated review")
        raise Hold("synthetic calibration cannot authorize promotion")
    _require(
        type(publication.expected_generation) is int
        and publication == accounting.schedule.publication
        and publication.release == profile.release,
        "publication outside approved scope",
    )
    _require(
        (previous is None) == (publication.expected_generation == 0),
        "missing or unexpected previous release",
    )
    compare_releases(previous, profile, checks, removed=removed).require_integrity()
    recovered = store.recover(current)
    manifest = recovered.manifest
    exposure = accounting.check(manifest, now)
    _require(
        manifest.last_budget == exposure.balances
        and current.manifest.last_budget == exposure.balances,
        "refresh checkpoint balance",
    )
    _require(
        now < recovered.lease.expires_at and store.read(recovered.lease) == recovered,
        "stale checkpoint",
    )
    outputs = [
        a.output_digest
        for a in manifest.attempts
        if a.state == "succeeded" and a.intent.work.name == publication.task
    ]
    _require(
        all(a.state in ("succeeded", "failed", "cancelled") for a in manifest.attempts),
        "unfinished work",
    )
    if outputs != [manifest_sha256] or not re.fullmatch(
        "[0-9a-f]{64}", manifest_sha256
    ):
        raise Hold("unverified manifest")
    return Handoff(
        manifest_sha256=manifest_sha256,
        expected_generation=publication.expected_generation,
        automatic=False,
        rollback=False,
    )
