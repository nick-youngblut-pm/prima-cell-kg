"""Offline checkpoint primitives for one run per approved scope.

The caller chooses work and when to retry. Only the in-memory simulation can
accept jobs here. A deployed broker would need independently protected scope,
accounting and dispatch identities, a server clock and restricted object storage.
Never use a manifest, a local fixture or a recovered result as authorization.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from hashlib import sha256
from threading import Lock
from typing import Literal, Protocol
from uuid import UUID, uuid4

Route = Literal["slurm", "batch", "model"]
State = Literal["pending", "running", "succeeded", "failed", "unknown"]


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
    project: str
    region: str


@dataclass(frozen=True)
class Work:
    """Approved request digest pins inputs, versions, identity and resource caps."""

    name: str
    route: Route
    request_digest: str
    batch: BatchTarget | None = None


@dataclass(frozen=True)
class Intent:
    work: Work
    attempt_id: UUID

    @property
    def intended_id(self) -> str | None:
        if self.work.route == "batch":
            return f"job-{self.attempt_id.hex}"
        return None


@dataclass(frozen=True)
class Attempt:
    intent: Intent
    job_id: str | None
    state: State = "unknown"
    output_digest: str | None = None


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


class Inspector(Protocol):
    def lookup(self, intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        """Union token and ID matches across active and historical records.

        For Batch, inspect the recorded project, region and intended job ID.
        Verify backend identity and request metadata independently. Report
        conflicting staged results even if the scheduler forgot the job.
        """
        ...


def reconcile(attempt: Attempt, backend: Inspector) -> Attempt:
    """Reconnect by attempt after a lost acknowledgement. Never submit here."""
    matches = backend.lookup(attempt.intent, attempt.job_id)
    _require(len(matches) == 1, "missing or ambiguous submission")
    (job,) = matches
    _require(
        job.intent == attempt.intent
        and bool(job.job_id.strip())
        and attempt.job_id in (None, job.job_id)
        and attempt.intent.intended_id in (None, job.job_id),
        "job identity mismatch",
    )
    _require(
        job.state in ("pending", "running", "succeeded", "failed"), "unknown outcome"
    )
    if attempt.state in ("succeeded", "failed"):
        _require(job.state == attempt.state, "terminal state changed")
    if job.state == "succeeded":
        if job.staged is None:
            raise Hold("missing output")
        digest = sha256(job.staged).hexdigest()
        _require(
            job.expected_digest == digest and attempt.output_digest in (None, digest),
            "output mismatch",
        )
    else:
        _require(
            job.staged is None
            and job.expected_digest is None
            and attempt.output_digest is None,
            "conflicting output",
        )
    return Attempt(job.intent, job.job_id, job.state, job.expected_digest)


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
    Create only if absent. Persist the lease, generation-fenced manifest and
    submission intents across sessions, using server time and conditional writes.
    Serialize acceptance with takeover and reject stale leases at acceptance.
    A client-side check followed by a network call cannot provide that fence.
    """

    def acquire(self, run_id: str, holder: str, ttl: int) -> Checkpoint: ...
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
    CPU and GPU counts times wall seconds, capped Batch cost including retries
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
            if work.batch:
                _require(
                    bool(work.batch.project.strip() and work.batch.region.strip()),
                    "missing target",
                )

    def check(self, manifest: Manifest, now: int) -> Exposure:
        _require(
            manifest.run == self.run
            and now < self.expires_at
            and self.evidence_current
            and "model" in self.ceilings
            and self.ceilings["model"].units > 0,
            "scope or accounting unavailable",
        )
        _require(
            tuple(a.intent for a in manifest.attempts)
            == tuple(i for i, _ in self.reserved.values())
            and self.settled.keys() <= self.reserved.keys(),
            "accounting history mismatch",
        )
        for attempt in manifest.attempts:
            if attempt.intent.attempt_id in self.settled:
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
        balances = self.check(manifest, now).balances
        grant = self.grants.get(intent.work.name)
        if grant is None or grant.work != intent.work:
            raise Hold("outside approved scope")
        prior = [a for a in manifest.attempts if a.intent.work == intent.work]
        _require(
            len(prior) < grant.max_attempts and all(a.state == "failed" for a in prior),
            "duplicate work or attempt limit",
        )
        _require(intent.attempt_id not in self.reserved, "duplicate attempt")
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


class MemoryStore:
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
    ) -> None:
        self._lock = Lock()
        self._manifest = manifest
        self._writers = writers
        self._clock = clock
        self._accounting = accounting
        self._backend = backend
        self._generation = 0
        self._lease: Lease | None = None

    def acquire(self, run_id: str, holder: str, ttl: int) -> Checkpoint:
        with self._lock:
            _require(
                run_id == self._manifest.run.run_id and holder in self._writers,
                "access denied",
            )
            now = self._clock()
            _require(type(ttl) is int and ttl > 0, "invalid lease duration")
            _require(self._lease is None or now >= self._lease.expires_at, "busy")
            self._lease = Lease(run_id, holder, uuid4(), now + ttl)
            self._generation += 1
            return Checkpoint(self._lease, self._generation, self._manifest)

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

    def save(self, current: Checkpoint, notes: Notes) -> Checkpoint:
        with self._lock:
            return self._write(current, replace(self._manifest, notes=notes))

    def _budget(self, current: Checkpoint, manifest: Manifest) -> tuple[Balance, ...]:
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
        return snapshot.balances

    def _inspect(self, current: Checkpoint) -> Manifest:
        self._guard(current)
        attempts = tuple(reconcile(a, self._backend) for a in self._manifest.attempts)
        observed = replace(self._manifest, attempts=attempts)
        budget = self._budget(current, observed)
        return replace(observed, last_budget=budget)

    def recover(self, current: Checkpoint) -> Checkpoint:
        with self._lock:
            return self._write(current, self._inspect(current))

    def dispatch(self, current: Checkpoint, work: Work) -> Checkpoint:
        with self._lock:
            manifest = self._inspect(current)
            intent = Intent(work, uuid4())
            fresh = self._accounting.reserve(manifest, intent, self._guard(current))
            _require(fresh is True, "reservation replay")
            pending = Attempt(intent, intent.intended_id)
            planned = replace(manifest, attempts=(*manifest.attempts, pending))
            current = self._write(current, planned)
            job = Observation(intent, pending.job_id or str(uuid4()), "pending")
            # Linearize both lease and approval checks at the same simulated
            # acceptance instant, with takeover excluded by the service lock.
            budget = self._budget(current, planned)
            self._backend.jobs.append(job)
            if self._backend.lose_ack:
                raise Hold("lost acknowledgement")
            bound = replace(pending, job_id=job.job_id, state=job.state)
            return self._write(
                current,
                replace(
                    planned, attempts=(*manifest.attempts, bound), last_budget=budget
                ),
            )
