"""Offline checkpoint primitives for one run per approved scope.

The caller chooses work and when to retry. Only the in-memory simulation can
accept jobs here. The durable broker in `broker.py` reuses `StateMachine` with
protected accounting, a server clock and restricted object storage.
Never use a manifest, a local fixture or a recovered result as authorization.
"""

import re
from base64 import b32encode
from collections.abc import Callable
from contextlib import AbstractContextManager, suppress
from dataclasses import dataclass, replace
from hashlib import sha256
from threading import Lock
from typing import Literal, Protocol
from uuid import UUID, uuid4

from prima_cell_kg.images import ContainerImage

Route = Literal["slurm", "batch", "model"]
State = Literal["pending", "running", "succeeded", "failed", "unknown", "cancelled"]
Reservation = Literal["absent", "reserved", "cancelled"]


class Hold(Exception):
    """Stop until independent evidence resolves the problem."""


def _require(ok: bool, reason: str) -> None:
    if not ok:
        raise Hold(reason)


def _digest(value: str) -> None:
    _require(re.fullmatch("[0-9a-f]{64}", value) is not None, "invalid digest")


@dataclass(frozen=True)
class Run:
    run_id: str
    scope_id: str
    policy_version: str
    objective: str
    input_digests: tuple[str, ...]
    revision: str
    image_digest: str
    # Model-only work does not require a converter or a container job.
    container: ContainerImage | None = None

    def require_container(self, target: "BatchTarget | None" = None) -> ContainerImage:
        image = self.container
        if (
            not isinstance(image, ContainerImage)
            or image.oci_manifest != "sha256:" + self.image_digest
        ):
            raise Hold("missing or inconsistent container pin")
        if target and not image.matches_target(target.project, target.region):
            raise Hold("container target mismatch")
        return image


@dataclass(frozen=True)
class Notes:
    """Agent-writable hints, including references to restricted handoff records."""

    approvals: tuple[str, ...] = ()
    reviews: tuple[str, ...] = ()
    delegates: tuple[str, ...] = ()
    decisions: tuple[str, ...] = ()
    next_actions: tuple[str, ...] = ()


@dataclass(frozen=True)
class BatchTarget:
    """Cloud project and region that hold the pinned image of a `batch` job."""

    project: str
    region: str


@dataclass(frozen=True)
class Work:
    """Approved request digest pins inputs, versions, identity and resource caps."""

    name: str
    route: Route
    request_digest: str
    batch: BatchTarget | None = None


def run_name(attempt: UUID) -> str:
    """Encode the whole attempt ID. The job service allows 30 characters."""
    return "job-" + b32encode(attempt.bytes).decode().rstrip("=").lower()


@dataclass(frozen=True)
class Intent:
    work: Work
    attempt_id: UUID

    @property
    def intended_id(self) -> str | None:
        if self.work.route == "batch":
            return run_name(self.attempt_id)
        return None


@dataclass(frozen=True)
class Attempt:
    """State is scheduler evidence. Only output_digest denotes verified bytes.

    Keep provisional staging observations distinct from independent expectations.
    Conflicting terminal evidence blocks retry pending independent resolution.
    The broker cannot clear that conflict.
    """

    intent: Intent
    job_id: str | None
    state: State = "unknown"
    output_digest: str | None = None
    expected_digest: str | None = None
    staged_digest: str | None = None
    terminal_conflict: bool = False


@dataclass(frozen=True)
class Observation:
    """Backend record and independently read, complete staged output if present.

    Bind staging to the exact attempt and job. Leave partial files untouched.
    A missing or ambiguous inspection must raise Hold or return unknown.
    """

    intent: Intent
    job_id: str
    state: State
    expected_digest: str | None = None
    staged: bytes | None = None
    # Keep a matched scheduler transition even if its supporting records fail.
    evidence_complete: bool = True


class Inspector(Protocol):
    def lookup(self, intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        """Union token and ID matches across active and historical records.

        For Union jobs, inspect the image target and intended run name.
        Verify backend identity and request metadata independently. Report
        conflicting staged results even if the scheduler forgot the job.
        Report pre-execution cancellation as cancelled. After execution starts,
        use failed and account for usage from an independent final receipt.
        """
        ...


def _record(
    attempt: Attempt, backend: Inspector, matches: tuple[Observation, ...]
) -> Attempt:
    """Bind the scheduler evidence independently of staging availability."""
    _require(len(matches) == 1, "missing or ambiguous submission")
    (job,) = matches
    _require(
        job.intent == attempt.intent
        and bool(job.job_id.strip())
        and attempt.job_id in (None, job.job_id)
        and attempt.intent.intended_id in (None, job.job_id),
        "job identity mismatch",
    )
    if attempt.job_id is None:
        _require(
            backend.lookup(attempt.intent, job.job_id) == matches,
            "ambiguous discovered ID",
        )
    if attempt.terminal_conflict:
        return attempt
    if attempt.state in ("failed", "cancelled") and job.state != attempt.state:
        # A reversion to the first outcome cannot erase contrary evidence.
        _require(job.state != "unknown", "unknown outcome")
        return replace(attempt, terminal_conflict=True)
    if attempt.state == "succeeded":
        _require(job.state == attempt.state, "terminal state changed")
    if attempt.state == "running":
        _require(
            job.state in ("running", "succeeded", "failed"), "execution already started"
        )
    staged = attempt.staged_digest
    if job.staged is not None:
        staged = sha256(job.staged).hexdigest()
    return replace(
        attempt,
        job_id=job.job_id,
        state=job.state,
        expected_digest=attempt.expected_digest or job.expected_digest,
        staged_digest=staged,
    )


def _verify(record: Attempt, job: Observation) -> Attempt:
    _require(not record.terminal_conflict, "conflicting terminal states")
    _require(job.evidence_complete is True, "incomplete job evidence")
    if record.state == "succeeded":
        if job.staged is None or record.staged_digest is None:
            raise Hold("missing output")
        digest = record.staged_digest
        _require(
            job.expected_digest == record.expected_digest == digest
            and record.output_digest in (None, digest),
            "output mismatch",
        )
        return replace(record, output_digest=digest)
    _require(
        record.state in ("pending", "running", "failed", "cancelled"), "unknown outcome"
    )
    _require(
        job.staged is None
        and job.expected_digest is None
        and record.expected_digest is None
        and record.staged_digest is None
        and record.output_digest is None,
        "conflicting output",
    )
    return record


def reconcile(attempt: Attempt, backend: Inspector) -> Attempt:
    """Inspect one job and verify artifacts. Cancellation needs a separate receipt."""
    matches = backend.lookup(attempt.intent, attempt.job_id)
    record = _record(attempt, backend, matches)
    _require(record.state != "cancelled", "independent cancellation required")
    return _verify(record, matches[0])


@dataclass(frozen=True)
class Amount:
    """CPU seconds, cost in microdollars or tokens, plus Slurm GPU seconds."""

    units: int
    gpu_seconds: int = 0

    def __post_init__(self) -> None:
        for value in (self.units, self.gpu_seconds):
            _require(type(value) is int and value >= 0, "invalid amount")

    def fits(self, cap: "Amount") -> bool:
        return self.units <= cap.units and self.gpu_seconds <= cap.gpu_seconds

    def __add__(self, other: "Amount") -> "Amount":
        return Amount(self.units + other.units, self.gpu_seconds + other.gpu_seconds)


@dataclass(frozen=True)
class Balance:
    route: Route
    ceiling: Amount
    charged: Amount
    outstanding: int


@dataclass(frozen=True)
class Manifest:
    run: Run
    notes: Notes
    attempts: tuple[Attempt, ...] = ()
    last_budget: tuple[Balance, ...] = ()
    preparing: Intent | None = None
    inspecting: bool = False


@dataclass(frozen=True)
class Lease:
    run_id: str
    holder: str
    fence: UUID
    expires_at: int


@dataclass(frozen=True)
class Checkpoint:
    lease: Lease
    generation: int
    manifest: Manifest


class RestrictedStore(Protocol):
    """Broker contract for a restricted Cloud Storage object per run.

    Bind holder to authenticated identity and enforce run ACLs on every operation.
    Enforce a server-side maximum lease duration. Create only if absent.
    Persist the lease, manifest and submission intents across sessions, using
    server time and conditional writes against the object generation.
    Record inspection intent before lookup. If the writer disappears before
    saving its observations, only a complete new inspection may replace them,
    and only while no attempt could be retried.
    Serialize acceptance with takeover and reject stale leases at acceptance.
    A client-side check followed by a network call cannot provide that fence.
    """

    def acquire(self, run_id: str, holder: str, ttl: int) -> Checkpoint: ...
    def read(self, lease: Lease) -> Checkpoint:
        """Refresh after a hold. Verified observations may advance the generation."""
        ...

    def save(self, current: Checkpoint, notes: Notes) -> Checkpoint: ...
    def recover(self, current: Checkpoint) -> Checkpoint: ...
    def dispatch(self, current: Checkpoint, work: Work) -> Checkpoint:
        """Reconcile first. Persist intent and reserve before one fenced submission."""
        ...


@dataclass(frozen=True)
class Exposure:
    """Independent snapshot valid until the first approval or evidence expiry."""

    valid_until: int
    balances: tuple[Balance, ...]


class Accounting(Protocol):
    """Independent, serialized authority for one scope, including model use.

    Validate current approvals, route limits, receipt sources and freshness.
    Hold ambiguous evidence. Delayed reporting requires a still-enforced bound.
    Only independent final receipts or verified cancellations replace a bound.
    """

    def reservation(self, run: Run, intent: Intent) -> Reservation:
        """Resolve interrupted preparation under the scope lock.

        Absent requires definitive proof the reservation never committed.
        Cancelled means verified non-execution and a final zero charge.
        Raise Hold on uncertainty, including an in-flight reservation.
        """
        ...

    def check(self, manifest: Manifest, now: int) -> Exposure:
        """Match full attempt history and return settled plus outstanding usage."""
        ...

    def reserve(self, manifest: Manifest, intent: Intent, now: int) -> bool:
        """Atomically recheck scope, retry limits and charge the trusted maximum.

        Bind the UUID to scope, route, request digest and both units. Only a
        fresh reservation may succeed. A replay must never grant submission.
        """
        ...


@dataclass(frozen=True)
class Grant:
    work: Work
    maximum: Amount
    max_attempts: int


class MemoryAccounting:
    """Synthetic accountant fixture. All operations share the broker lock.

    Grants represent independently enforced limits for exact requests, e.g.
    CPU and GPU counts times wall seconds, capped Union cost including retries
    or a provider-enforced model allowance. Only the fixture owner supplies
    these and injects independently verified final charges or cancellations.
    """

    def __init__(
        self,
        run: Run,
        expires_at: int,
        ceilings: dict[Route, Amount],
        grants: tuple[Grant, ...],
    ) -> None:
        self.run = run
        self.expires_at = expires_at
        self.ceilings = ceilings.copy()
        self.grants = {g.work.name: g for g in grants}
        self.reserved: dict[UUID, tuple[Intent, Amount]] = {}
        self.settled: dict[UUID, Amount] = {}
        self.cancelled: set[UUID] = set()
        self.evidence_current = True
        _require(len(self.grants) == len(grants), "ambiguous grants")
        _require(
            len({g.work.request_digest for g in grants}) == len(grants),
            "duplicate request",
        )
        _require(
            all(
                field.strip()
                for field in (
                    run.run_id,
                    run.scope_id,
                    run.policy_version,
                    run.objective,
                    run.revision,
                )
            ),
            "missing run metadata",
        )
        _digest(run.image_digest)
        for digest in run.input_digests:
            _digest(digest)
        for grant in grants:
            work = grant.work
            _digest(work.request_digest)
            _require(
                work.route in ("slurm", "batch", "model")
                and work.route in ceilings
                and grant.maximum.units > 0
                and type(grant.max_attempts) is int
                and grant.max_attempts > 0
                and (work.route == "slurm" or grant.maximum.gpu_seconds == 0),
                "invalid grant",
            )
            _require(
                (work.batch is not None) == (work.route == "batch"), "invalid target"
            )
            if work.route in ("slurm", "batch"):
                run.require_container(work.batch)
            if work.batch:
                _require(
                    bool(work.batch.project.strip() and work.batch.region.strip()),
                    "missing target",
                )

    def reservation(self, run: Run, intent: Intent) -> Reservation:
        _require(run == self.run and self.evidence_current, "uncertain reservation")
        key = intent.attempt_id
        if key not in self.reserved:
            _require(
                key not in self.settled and key not in self.cancelled,
                "missing reservation",
            )
            return "absent"
        _require(self.reserved[key][0] == intent, "conflicting reservation")
        if key in self.cancelled:
            _require(self.settled.get(key) == Amount(0), "unverified cancellation")
            return "cancelled"
        return "reserved"

    def _active(self, run: Run, now: int) -> None:
        _require(
            run == self.run
            and now < self.expires_at
            and self.evidence_current
            and "model" in self.ceilings
            and self.ceilings["model"].units > 0,
            "scope or accounting unavailable",
        )

    def check(self, manifest: Manifest, now: int) -> Exposure:
        self._active(manifest.run, now)
        _require(
            tuple(a.intent for a in manifest.attempts)
            == tuple(i for i, _ in self.reserved.values())
            and all(
                key == intent.attempt_id for key, (intent, _) in self.reserved.items()
            )
            and self.cancelled <= self.settled.keys() <= self.reserved.keys(),
            "accounting history mismatch",
        )
        for intent, bound in self.reserved.values():
            grant = self.grants.get(intent.work.name)
            _require(
                grant is not None
                and grant.work == intent.work
                and grant.maximum == bound,
                "reservation bound mismatch",
            )
        for attempt in manifest.attempts:
            status = self.reservation(manifest.run, attempt.intent)
            _require(
                (status == "cancelled") == (attempt.state == "cancelled"),
                "cancellation mismatch",
            )
            if status != "cancelled" and attempt.intent.attempt_id in self.settled:
                _require(
                    attempt.state in ("succeeded", "failed"), "premature settlement"
                )
        balances = []
        for route, ceiling in self.ceilings.items():
            charged = Amount(0)
            outstanding = 0
            for key, (intent, bound) in self.reserved.items():
                _require(intent.work.route in self.ceilings, "missing route")
                if intent.work.route == route:
                    used = self.settled.get(key, bound)
                    _require(used.fits(bound), "bound exceeded")
                    charged += used
                    outstanding += key not in self.settled
            _require(charged.fits(ceiling), "ceiling exceeded")
            balances.append(Balance(route, ceiling, charged, outstanding))
        return Exposure(self.expires_at, tuple(balances))

    def reserve(self, manifest: Manifest, intent: Intent, now: int) -> bool:
        self._active(manifest.run, now)
        grant = self.grants.get(intent.work.name)
        if grant is None or grant.work != intent.work:
            raise Hold("outside approved scope")
        existing = self.reserved.get(intent.attempt_id)
        if existing is not None:
            _require(existing == (intent, grant.maximum), "conflicting replay")
            return False
        balances = self.check(manifest, now).balances
        prior = [a for a in manifest.attempts if a.intent.work == intent.work]
        _require(
            len(prior) < grant.max_attempts
            and all(
                a.state in ("failed", "cancelled") and not a.terminal_conflict
                for a in prior
            ),
            "duplicate work or attempt limit",
        )
        for balance in balances:
            if balance.route == intent.work.route:
                _require(
                    (balance.charged + grant.maximum).fits(balance.ceiling),
                    "insufficient budget",
                )
                self.reserved[intent.attempt_id] = (intent, grant.maximum)
                return True
        raise Hold("missing route")


class MemoryBackend:
    """Synthetic scheduler and staging. Tests can inject independent observations."""

    def __init__(self) -> None:
        self.jobs: list[Observation] = []
        self.lose_ack = False

    def lookup(self, intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        return tuple(
            job
            for job in self.jobs
            if job.intent.attempt_id == intent.attempt_id or job.job_id == job_id
        )


class StateMachine:
    """Reconcile and dispatch for one run, shared by the simulation and the broker.

    Subclasses supply an exclusive section, a guard that rejects stale holders,
    a conditional write and one submission. A submission that is not positively
    acknowledged must raise Hold and leaves the saved attempt unknown.
    """

    _lock: AbstractContextManager[object]
    _accounting: Accounting
    _backend: Inspector

    def _guard(self, current: Checkpoint) -> int:
        """Return protected time only to the current, unexpired holder."""
        raise NotImplementedError

    def _write(self, current: Checkpoint, manifest: Manifest) -> Checkpoint:
        raise NotImplementedError

    def _submit(
        self, manifest: Manifest, attempt: Attempt, now: int, until: int
    ) -> str:
        """Submit once and return the assigned ID, giving up before `until`."""
        raise NotImplementedError

    def save(self, current: Checkpoint, notes: Notes) -> Checkpoint:
        with self._lock:
            return self._write(current, replace(current.manifest, notes=notes))

    def _budget(self, current: Checkpoint, manifest: Manifest) -> Exposure:
        snapshot = self._accounting.check(manifest, self._guard(current))
        routes = {b.route for b in snapshot.balances}
        _require(
            "model" in routes
            and len(routes) == len(snapshot.balances)
            and all(a.intent.work.route in routes for a in manifest.attempts)
            and all(b.charged.fits(b.ceiling) for b in snapshot.balances),
            "incomplete or conflicting balances",
        )
        _require(self._guard(current) < snapshot.valid_until, "expired authority")
        return snapshot

    def _resolve_preparation(self, current: Checkpoint) -> Checkpoint:
        manifest = current.manifest
        intent = manifest.preparing
        if intent is None:
            return current
        status = self._accounting.reservation(manifest.run, intent)
        attempts = manifest.attempts
        if status == "absent":
            _require(
                not self._backend.lookup(intent, intent.intended_id), "unreserved job"
            )
        else:
            attempts = (*attempts, Attempt(intent, intent.intended_id))
        return self._write(
            current, replace(manifest, attempts=attempts, preparing=None)
        )

    def _confirmed_cancel(self, run: Run, attempt: Attempt) -> Attempt:
        _require(
            attempt.state in ("unknown", "pending", "cancelled")
            and attempt.output_digest is None
            and attempt.expected_digest is None
            and attempt.staged_digest is None
            and not attempt.terminal_conflict
            and self._accounting.reservation(run, attempt.intent) == "cancelled",
            "missing submission or cancellation evidence",
        )
        return replace(attempt, state="cancelled")

    def _inspect(self, current: Checkpoint, *, repeat: bool = False) -> Checkpoint:
        self._guard(current)
        # A stale holder cannot save what it saw. Leave an explicit hold if
        # takeover happens before the observations can be committed together.
        interrupted = current.manifest.inspecting
        _require(repeat or not interrupted, "interrupted inspection")
        if current.manifest.attempts or current.manifest.preparing is not None:
            current = self._write(current, replace(current.manifest, inspecting=True))

        # Keep verified observations even if another job or accounting is held.
        observed = []
        problems = []
        try:
            current = self._resolve_preparation(current)
        except Hold as exc:
            problems.append(exc)
        for attempt in current.manifest.attempts:
            self._guard(current)
            record = attempt
            try:
                matches = self._backend.lookup(attempt.intent, attempt.job_id)
                if matches:
                    record = _record(attempt, self._backend, matches)
                    record = _verify(record, matches[0])
                # Only a request that got no answer can turn out never to have
                # run. A job seen once cannot vanish, whatever the ledger says.
                _require(
                    bool(matches)
                    or attempt.state != "pending"
                    or attempt.intent.work.route != "batch",
                    "acknowledged job disappeared",
                )
                if not matches or record.state == "cancelled":
                    record = self._confirmed_cancel(current.manifest.run, record)
            except Hold as exc:
                problems.append(exc)
            observed.append(record)
        # The lost observations may have contradicted a failure seen now. Only a
        # failed or cancelled attempt permits another submission, so keep the
        # hold in that case. Otherwise this complete inspection replaces them.
        held = interrupted and any(a.state in ("failed", "cancelled") for a in observed)
        if current.manifest.inspecting:
            current = self._write(
                current,
                replace(current.manifest, attempts=tuple(observed), inspecting=held),
            )
        _require(not held, "interrupted inspection of a finished attempt")
        if problems:
            raise problems[0]
        budget = self._budget(current, current.manifest).balances
        if budget != current.manifest.last_budget:
            current = self._write(
                current, replace(current.manifest, last_budget=budget)
            )
        return current

    def recover(self, current: Checkpoint) -> Checkpoint:
        """Inspect saved work without submitting. Also repeats a lost inspection."""
        with self._lock:
            return self._inspect(current, repeat=True)

    def dispatch(self, current: Checkpoint, work: Work) -> Checkpoint:
        with self._lock:
            current = self._inspect(current)
            manifest = current.manifest
            intent = Intent(work, uuid4())
            _require(
                all(
                    a.intent.attempt_id != intent.attempt_id for a in manifest.attempts
                ),
                "duplicate attempt",
            )
            current = self._write(current, replace(manifest, preparing=intent))
            try:
                fresh = self._accounting.reserve(manifest, intent, self._guard(current))
                _require(fresh is True, "reservation replay")
            except Hold:
                # Report why the ledger refused. If the cleanup also holds, the
                # next inspection repeats it against the ledger and backend.
                with suppress(Hold):
                    self._resolve_preparation(current)
                raise
            pending = Attempt(intent, intent.intended_id)
            planned = replace(manifest, attempts=(*manifest.attempts, pending))
            current = self._write(current, planned)
            _require(
                self._accounting.reservation(manifest.run, intent) == "reserved",
                "missing reservation",
            )
            budget = self._budget(current, planned)
            _require(
                any(
                    b.route == work.route and b.outstanding > 0 and b.charged.units > 0
                    for b in budget.balances
                ),
                "missing charge",
            )
            current = self._write(
                current, replace(planned, last_budget=budget.balances)
            )
            # The broker serializes this acceptance instant with takeover.
            now = self._guard(current)
            _require(now < budget.valid_until, "expired authority")
            until = min(budget.valid_until, current.lease.expires_at)
            job_id = self._submit(current.manifest, pending, now, until)
            bound = replace(pending, job_id=job_id, state="pending")
            return self._write(
                current,
                replace(current.manifest, attempts=(*manifest.attempts, bound)),
            )


class MemoryStore(StateMachine):
    """One restricted object, shared by simulated manual and scheduled sessions.

    One lock models a trusted service serializing lease changes, independent
    accounting and scheduler acceptance. Fixture setup and fault injection
    happen outside concurrent calls. No network, persistence or live authority.
    """

    def __init__(
        self,
        manifest: Manifest,
        writers: frozenset[str],
        clock: Callable[[], int],
        accounting: Accounting,
        backend: MemoryBackend,
        max_ttl: int = 300,
    ) -> None:
        self._max_ttl = max_ttl
        self._lock = Lock()
        self._manifest = manifest
        self._writers = writers
        self._clock = clock
        self._accounting = accounting
        self._backend: MemoryBackend = backend
        self._generation = 0
        self._lease: Lease | None = None

    def acquire(self, run_id: str, holder: str, ttl: int) -> Checkpoint:
        with self._lock:
            _require(
                run_id == self._manifest.run.run_id and holder in self._writers,
                "access denied",
            )
            now = self._clock()
            _require(
                type(ttl) is int and 0 < ttl <= self._max_ttl, "invalid lease duration"
            )
            _require(self._lease is None or now >= self._lease.expires_at, "busy")
            self._lease = Lease(run_id, holder, uuid4(), now + ttl)
            self._generation += 1
            return Checkpoint(self._lease, self._generation, self._manifest)

    def read(self, lease: Lease) -> Checkpoint:
        with self._lock:
            current = Checkpoint(lease, self._generation, self._manifest)
            self._guard(current)
            return current

    def _guard(self, current: Checkpoint) -> int:
        now = self._clock()
        _require(
            current.lease == self._lease
            and current.lease.holder in self._writers
            and current.generation == self._generation
            and current.manifest == self._manifest
            and now < current.lease.expires_at,
            "stale checkpoint",
        )
        return now

    def _write(self, current: Checkpoint, manifest: Manifest) -> Checkpoint:
        self._guard(current)
        self._generation += 1
        self._manifest = manifest
        return Checkpoint(current.lease, self._generation, manifest)

    def _submit(
        self, manifest: Manifest, attempt: Attempt, now: int, until: int
    ) -> str:
        job_id = attempt.job_id or str(uuid4())
        self._backend.jobs.append(Observation(attempt.intent, job_id, "pending"))
        if self._backend.lose_ack:
            raise Hold("lost acknowledgement")
        return job_id
