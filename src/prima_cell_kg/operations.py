"""Offline reporting. Only telemetry_json produces a routine log payload."""

import json
import logging
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, fields
from enum import Enum
from functools import cache
from hashlib import sha256
from pathlib import Path
from threading import Thread
from time import perf_counter_ns
from typing import Any
from uuid import UUID, uuid4

from psycopg import errors

TELEMETRY = logging.getLogger("prima_cell_kg.telemetry")
EMIT_SECONDS = 2.0  # Longest that a stalled log handler can delay a stage.


class Stage(Enum):
    EXPORT = "export"
    RESTORE = "restore"
    PROMOTION = "promotion"


class ErrorClass(Enum):
    INVALID_INPUT = "invalid_input"
    DENIED = "denied"
    TIMEOUT = "timeout"
    UNAVAILABLE = "unavailable"
    INTERNAL = "internal"


# Order matters. Several specific errors are subclasses of a later entry.
_ERRORS: tuple[tuple[ErrorClass, tuple[type[Exception], ...]], ...] = (
    (
        ErrorClass.DENIED,
        (PermissionError, errors.InsufficientPrivilege, errors.RaiseException),
    ),
    (
        ErrorClass.TIMEOUT,
        (TimeoutError, errors.QueryCanceled, errors.LockNotAvailable),
    ),
    (ErrorClass.UNAVAILABLE, (errors.OperationalError, OSError)),
    (ErrorClass.INVALID_INPUT, (ValueError, TypeError, LookupError)),
)


def _count(value: int) -> int:
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError("Expected a nonnegative signed 64-bit integer")
    return value


def _identifier(value: UUID) -> UUID:
    if type(value) is not UUID or value.int == 0:
        raise ValueError("Expected a nonzero UUID")
    return value


def _tag(value: UUID) -> str:
    return sha256(_identifier(value).bytes).hexdigest()


def telemetry_json(
    *,
    stage: Stage,
    run: UUID,
    release: UUID | None,
    snapshot: UUID | None,
    policy: UUID | None,
    software: UUID | None,
    result_count: int | None,
    latency_ms: int,
    error: ErrorClass | None = None,
) -> str:
    """Encode opaque revision IDs and measurements without accepting free text."""
    if error is not None and type(error) is not ErrorClass:
        raise ValueError("Unknown error class")
    if type(stage) is not Stage:
        raise ValueError("Unknown stage")
    if error is None and any(
        item is None for item in (release, snapshot, policy, result_count)
    ):
        raise ValueError("Incomplete success measurements")
    return json.dumps(
        {
            "stage": stage.value,
            "run": _tag(run),
            "release": None if release is None else _tag(release),
            "snapshot": None if snapshot is None else _tag(snapshot),
            "policy": None if policy is None else _tag(policy),
            "software": None if software is None else _tag(software),
            "result_count": None if result_count is None else _count(result_count),
            "latency_ms": _count(latency_ms),
            "error_class": error.value if error is not None else None,
        },
        allow_nan=False,
    )


def revision_id(kind: str, digest: str) -> UUID:
    """Name a release, snapshot, policy or software revision by its content digest."""
    return UUID(bytes=sha256(f"{kind}:{digest}".encode()).digest()[:16])


@cache
def _software() -> UUID:
    root = Path(__file__).parent
    digest = sha256()
    for path in sorted(p for p in root.rglob("*") if p.suffix in (".py", ".sql")):
        digest.update(f"{path.relative_to(root)}\0".encode())
        digest.update(sha256(path.read_bytes()).digest())
    return revision_id("software", digest.hexdigest())


@dataclass(slots=True)
class _Measurement:
    release: UUID | None = None
    snapshot: UUID | None = None
    policy: UUID | None = None
    result_count: int | None = None


_run: ContextVar[UUID | None] = ContextVar("run", default=None)
_active: ContextVar[_Measurement | None] = ContextVar("measurement", default=None)


@contextmanager
def telemetry_run(run: UUID) -> Iterator[None]:
    """Tag every record inside this block with one registered run ID."""
    token = _run.set(_identifier(run))
    try:
        yield
    finally:
        _run.reset(token)


def _emit(**record: Any) -> None:
    """Log from a new thread, where no caller's exception is in context.

    Python prints the active exception when a handler fails. A broken or
    stalled sink loses the record and changes nothing else.
    """

    def send() -> None:
        with suppress(BaseException):
            TELEMETRY.info(telemetry_json(**record))

    with suppress(Exception):
        sender = Thread(target=send, name="telemetry", daemon=True)
        sender.start()
        sender.join(EMIT_SECONDS)


@contextmanager
def measured(stage: Stage) -> Iterator[None]:
    """Log one sanitized record for this stage, whether it succeeds or fails.

    The stage's result or exception propagates unchanged. Only its error
    class can reach the log.
    """
    software = None
    with suppress(Exception):
        software = _software()
    run, measurement = _run.get() or uuid4(), _Measurement()
    active, selected = _active.set(measurement), _run.set(run)
    error = None
    start = perf_counter_ns()
    try:
        yield
    except BaseException as caught:
        error = next(
            (name for name, kinds in _ERRORS if isinstance(caught, kinds)),
            ErrorClass.INTERNAL,
        )
        raise
    finally:
        _active.reset(active)
        _run.reset(selected)
        _emit(
            stage=stage,
            run=run,
            release=measurement.release,
            snapshot=measurement.snapshot,
            policy=measurement.policy,
            software=software,
            result_count=measurement.result_count,
            latency_ms=(perf_counter_ns() - start) // 1_000_000,
            error=error,
        )


def observe(manifest: str, membership: str, policy: str, count: int) -> None:
    """Identify the release handled by the enclosing stage from verified digests."""
    measurement = _active.get()
    if measurement is not None:
        measurement.release = revision_id("release", manifest)
        measurement.snapshot = revision_id("snapshot", membership)
        measurement.policy = revision_id("policy", policy)
        measurement.result_count = _count(count)


@dataclass(frozen=True, slots=True, kw_only=True)
class ReleaseCosts:
    """Disjoint costs in millionths of a US dollar for one published release."""

    release: UUID
    model: int | None = None
    worker: int | None = None
    database: int | None = None
    storage: int | None = None
    backup: int | None = None
    snapshot: int | None = None
    transfer: int | None = None

    def __post_init__(self) -> None:
        _identifier(self.release)
        for amount in self.components.values():
            if amount is not None:
                _count(amount)

    @property
    def components(self) -> dict[str, int | None]:
        return {
            "model": self.model,
            "worker": self.worker,
            "database": self.database,
            "storage": self.storage,
            "backup": self.backup,
            "snapshot": self.snapshot,
            "transfer": self.transfer,
        }

    @property
    def total_micro_usd(self) -> int | None:
        total = 0
        for amount in self.components.values():
            if amount is None:
                return None
            total += amount
        return total

    def encode(self) -> bytes:
        """Canonical restricted report. Unknown amounts stay explicit nulls."""
        return json.dumps(
            {
                "format": "release-costs-v1",
                "unit": "usd_micros",
                "release": str(self.release),
                "components": self.components,
                "total": self.total_micro_usd,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()

    @classmethod
    def decode(cls, data: bytes) -> "ReleaseCosts":
        try:
            body = json.loads(data)
            costs = cls(release=UUID(body["release"]), **body["components"])
        except (TypeError, KeyError, ValueError, AttributeError) as error:
            raise ValueError("Invalid cost report") from error
        if data != costs.encode():
            raise ValueError("Noncanonical or incomplete cost report")
        return costs


@dataclass(frozen=True, slots=True, kw_only=True)
class ReleaseProfile:
    """Restricted aggregates. Each distribution partitions accepted records."""

    release: UUID
    accepted: int
    rejected: int
    source: dict[str, int]
    predicate: dict[str, int]
    context: dict[str, int]
    support: dict[str, int]
    missingness: dict[str, int]
    disagreement: dict[str, int]
    coverage: dict[str, int]
    rights_by_source: dict[str, str]

    def validate(self) -> None:
        _identifier(self.release)
        _count(self.accepted)
        _count(self.rejected)
        for distribution in self.distributions.values():
            if any(type(key) is not str or not key.strip() for key in distribution):
                raise ValueError("Invalid distribution key")
            if sum(_count(n) for n in distribution.values()) != self.accepted:
                raise ValueError("Distribution does not reconcile with accepted count")
        if self.source.keys() != self.rights_by_source.keys() or any(
            type(value) is not str or not value.strip()
            for value in self.rights_by_source.values()
        ):
            raise ValueError("Expected a rights revision for each source")

    @property
    def distributions(self) -> dict[str, dict[str, int]]:
        return {
            "source": self.source,
            "predicate": self.predicate,
            "context": self.context,
            "support": self.support,
            "missingness": self.missingness,
            "disagreement": self.disagreement,
            "coverage": self.coverage,
        }


@dataclass(frozen=True, slots=True, kw_only=True)
class IntegrityChecks:
    """Independent candidate results. Omitted checks remain unverified."""

    release: UUID
    row_counts: bool | None = None
    keys: bool | None = None
    coverage: bool | None = None
    dependency_closure: bool | None = None
    checksums: bool | None = None
    permitted_audiences: bool | None = None
    current_rights: bool | None = None
    restore: bool | None = None
    sdk_results_match: bool | None = None


class Removal(Enum):
    """Why records in the previous release are absent from the candidate."""

    CORRECTION = "correction"
    EXCLUSION = "exclusion"
    SUPERSESSION = "supersession"
    RIGHTS = "rights"
    ROLLBACK = "rollback"
    UNEXPLAINED = "unexplained"


@dataclass(frozen=True, slots=True)
class ReleaseDrift:
    previous: UUID | None
    candidate: UUID
    accepted_delta: int
    rejected_delta: int
    count_deltas: dict[str, dict[str, int]]
    rights_changes: dict[str, tuple[str | None, str | None]]
    removed: dict[str, int]
    blockers: tuple[str, ...]

    def require_integrity(self) -> None:
        """Raise on failed checks or unexplained loss. Success conveys no authority."""
        if self.blockers:
            raise ValueError("Candidate integrity is unverified")


def compare_releases(
    previous: ReleaseProfile | None,
    candidate: ReleaseProfile,
    checks: IntegrityChecks,
    *,
    removed: Mapping[Removal, int] | None = None,
) -> ReleaseDrift:
    """Compare two releases, keeping ordinary changes separate from failures.

    Omitted reasons explain nothing. A net fall beyond the recorded removals
    blocks even without a list of the individual records.
    """
    candidate.validate()
    if previous is not None:
        previous.validate()
        if previous.release == candidate.release:
            raise ValueError("Expected distinct releases")
    if (
        type(checks) is not IntegrityChecks
        or _identifier(checks.release) != candidate.release
    ):
        raise ValueError("Integrity results belong to a different release")
    reasons = dict(removed or {})
    if any(type(reason) is not Removal for reason in reasons):
        raise ValueError("Unknown removal reason")
    unexplained = _count(reasons.get(Removal.UNEXPLAINED, 0))
    explained = sum(_count(n) for n in reasons.values()) - unexplained
    lost = (previous.accepted if previous else 0) - candidate.accepted

    counts = {}
    baseline = previous.distributions if previous else {}
    for name, after in candidate.distributions.items():
        before = baseline.get(name, {})
        counts[name] = {
            key: after.get(key, 0) - before.get(key, 0)
            for key in sorted(before.keys() | after.keys())
            if before.get(key, 0) != after.get(key, 0)
        }
    old = previous.rights_by_source if previous else {}
    new = candidate.rights_by_source
    return ReleaseDrift(
        previous.release if previous else None,
        candidate.release,
        candidate.accepted - (previous.accepted if previous else 0),
        candidate.rejected - (previous.rejected if previous else 0),
        counts,
        {
            key: (old.get(key), new.get(key))
            for key in sorted(old.keys() | new.keys())
            if old.get(key) != new.get(key)
        },
        {reason.value: n for reason, n in reasons.items()},
        tuple(
            field.name
            for field in fields(IntegrityChecks)
            if field.name != "release" and getattr(checks, field.name) is not True
        )
        + (("unexplained_loss",) if unexplained or lost > explained else ()),
    )
