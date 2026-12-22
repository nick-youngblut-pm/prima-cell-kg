"""Offline review of a synthetic import. No model dispatch or graph writes."""

import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import asdict, dataclass, fields
from datetime import UTC, datetime
from itertools import pairwise

import psycopg

from prima_cell_kg.rights import Artifact, Assessment, Operation, Use, assess_rights
from prima_cell_kg.schema import verify_revision

type Database = psycopg.Connection[tuple[object, ...]]
RULE = "stratified-then-full-v2"


def _encode(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _digest(value: object) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


def _text(*values: str) -> None:
    if any(type(s) is not str or not s.strip() or "\0" in s for s in values):
        raise ValueError("Missing or invalid review field")


def _hashes(*values: str) -> None:
    _text(*values)
    if not all(re.fullmatch("[0-9a-f]{64}", s) for s in values):
        raise ValueError("Expected a SHA-256 digest")


@dataclass(frozen=True)
class Agent:
    login: str
    model: str
    version: str
    prompt_sha256: str

    def __post_init__(self) -> None:
        _text(self.login, self.model, self.version)
        _hashes(self.prompt_sha256)


@dataclass(frozen=True)
class Access:
    scope_id: str
    producer: Agent
    reviewer: Agent
    audience: str
    provider: str
    data_class: str
    rights_sha256: str
    seed: str

    def __post_init__(self) -> None:
        if type(self.producer) is not Agent or type(self.reviewer) is not Agent:
            raise ValueError("Producer and reviewer required")
        _text(self.scope_id, self.audience, self.provider, self.seed)
        _hashes(self.rights_sha256)
        if self.data_class != "synthetic":
            raise ValueError("Only synthetic review is supported")
        if (
            self.producer.login == self.reviewer.login
            or self.producer.model == self.reviewer.model
        ):
            raise ValueError("Independent reviewer required")

    @property
    def policy_version(self) -> str:
        return _digest(["review-access-v2", RULE, asdict(self)])


@dataclass(frozen=True)
class Claim:
    source_id: str
    target_id: str
    predicate: str
    sign: int | None
    scope: str
    locator: str
    caveats: str
    strength: str
    mechanism: str | None
    source_state: str | None
    target_state: str | None
    sequence_ref: str | None = None
    residue: str | None = None
    site: int | None = None
    after_state: str | None = None

    def __post_init__(self) -> None:
        _text(
            self.source_id,
            self.target_id,
            self.predicate,
            self.scope,
            self.locator,
            self.caveats,
            self.strength,
        )
        if self.sign is not None and (
            type(self.sign) is not int or self.sign not in (-1, 1)
        ):
            raise ValueError("Invalid sign")
        for value in (
            self.mechanism,
            self.source_state,
            self.target_state,
            self.sequence_ref,
            self.after_state,
        ):
            if value is not None:
                _text(value)
        if self.predicate == "modifies":
            if (
                not self.mechanism
                or not self.target_state
                or not self.after_state
                or self.target_state == self.after_state
                or not self.sequence_ref
                or type(self.residue) is not str
                or not re.fullmatch("[A-Z]", self.residue)
                or type(self.site) is not int
                or not 1 <= self.site <= 2147483647
            ):
                raise ValueError("Missing or invalid modification identity")
        elif any(
            v is not None
            for v in (self.sequence_ref, self.residue, self.site, self.after_state)
        ):
            raise ValueError("Unexpected modification identity")


def _valid_sign(rule: str, claim: Claim) -> bool:
    if rule == "required":
        return claim.sign is not None
    if rule == "none":
        return claim.sign is None
    return rule == "optional"


@dataclass(frozen=True)
class Row:
    row_id: str
    locator: str
    proposal: Claim
    sign_rule: str
    mapping: str
    ambiguous: bool
    missing_context: bool
    exception: bool
    interpreted: bool

    def __post_init__(self) -> None:
        _text(self.row_id, self.locator)
        if type(self.proposal) is not Claim:
            raise ValueError("Missing proposal")
        if self.mapping not in ("new", "changed", "unchanged"):
            raise ValueError("Unknown mapping status")
        if self.sign_rule not in ("required", "optional", "none"):
            raise ValueError("Unknown sign rule")
        if any(
            type(v) is not bool
            for v in (
                self.ambiguous,
                self.missing_context,
                self.exception,
                self.interpreted,
            )
        ):
            raise ValueError("Missing risk classification")
        if not self.individual and not _valid_sign(self.sign_rule, self.proposal):
            raise ValueError("Invalid proposal sign")
        if self.locator != self.proposal.locator:
            raise ValueError("Wrong source locator")

    @property
    def individual(self) -> bool:
        return self.exception or self.interpreted or self.ambiguous


@dataclass(frozen=True)
class Sample:
    strata: tuple[tuple[str, tuple[str, ...]], ...]
    selected: tuple[str, ...]
    individual: tuple[str, ...]


@dataclass(frozen=True)
class Batch:
    access: Access
    source: Artifact
    staged_sha256: str
    adapter_version: str
    adapter_sha256: str
    mapping_version: str
    mapping_sha256: str
    release_diff_sha256: str
    rows: tuple[Row, ...]
    previous_records: tuple[str, ...]

    def __post_init__(self) -> None:
        if type(self.rows) is not tuple or any(
            type(row) is not Row for row in self.rows
        ):
            raise ValueError("Expected immutable rows")
        if type(self.previous_records) is not tuple:
            raise ValueError("Expected immutable retry history")
        _text(
            self.source.artifact_id,
            self.source.release_version,
            self.adapter_version,
            self.mapping_version,
        )
        _hashes(
            self.source.file_sha256,
            self.staged_sha256,
            self.adapter_sha256,
            self.mapping_sha256,
            self.release_diff_sha256,
            *self.previous_records,
        )
        ids = tuple(row.row_id for row in self.rows)
        if not ids or ids != tuple(sorted(set(ids))):
            raise ValueError("Expected nonempty, unique rows in ID order")

    def sample(self) -> Sample:
        counts = Counter(row.proposal.predicate for row in self.rows)
        groups: dict[str, list[str]] = defaultdict(list)
        for row in self.rows:
            groups["all"].append(row.row_id)
            if row.mapping in ("new", "changed"):
                groups[row.mapping].append(row.row_id)
            if row.missing_context:
                groups["missing_context"].append(row.row_id)
            if counts[row.proposal.predicate] == 1:
                groups["rare:" + row.proposal.predicate].append(row.row_id)
        strata = tuple((name, tuple(ids)) for name, ids in sorted(groups.items()))
        chosen = {
            min(ids, key=lambda rid: _digest([RULE, self.access.seed, name, rid]))
            for name, ids in strata
        }
        return Sample(
            strata,
            tuple(groups["all"]) if self.previous_records else tuple(sorted(chosen)),
            tuple(r.row_id for r in self.rows if r.individual),
        )

    @property
    def digest(self) -> str:
        return _digest(["review-batch-v1", RULE, asdict(self), asdict(self.sample())])


@dataclass(frozen=True)
class Problem:
    row_id: str | None
    code: str
    reason: str
    component: str = "sample"

    def __post_init__(self) -> None:
        _text(self.code, self.reason)
        if self.row_id is not None:
            _text(self.row_id)
        if self.component == "sample":
            if self.row_id is None or self.code == "systematic":
                raise ValueError("Missing sample or systematic component link")
        elif self.component not in (
            "adapter",
            "mapping",
            "release_diff",
        ):
            raise ValueError("Unknown problem target")


@dataclass(frozen=True)
class Unavailable:
    locator: str
    reason: str

    def __post_init__(self) -> None:
        _text(self.locator, self.reason)


@dataclass(frozen=True)
class Inspection:
    adapter_sha256: str
    mapping_sha256: str
    release_diff_sha256: str
    checked_ids: tuple[str, ...]
    problems: tuple[Problem, ...]


@dataclass(frozen=True)
class Comparison:
    row_id: str
    reconstruction: Claim | Unavailable
    differences: tuple[str, ...]


def _compare(row: Row, claim: Claim | Unavailable) -> Comparison:
    if isinstance(claim, Unavailable):
        if claim.locator != row.locator:
            raise ValueError("Unlinked reconstruction failure")
        return Comparison(row.row_id, claim, ("unavailable",))
    if type(claim) is not Claim:
        raise ValueError("Missing reconstruction")
    differences = [
        f.name
        for f in fields(Claim)
        if getattr(row.proposal, f.name) != getattr(claim, f.name)
    ]
    if row.proposal.predicate == claim.predicate and not _valid_sign(
        row.sign_rule, claim
    ):
        differences.append("missing_sign" if claim.sign is None else "unexpected_sign")
    return Comparison(row.row_id, claim, tuple(differences))


@dataclass(frozen=True)
class Review:
    batch: Batch
    sample: Sample
    comparisons: tuple[Comparison, ...]
    inspection: Inspection

    def __post_init__(self) -> None:
        batch = self.batch
        if self.sample != batch.sample():
            raise ValueError("Incorrect sample")
        rows = (row for row in batch.rows if row.individual)
        expected = tuple(
            _compare(row, result.reconstruction)
            for row, result in zip(rows, self.comparisons, strict=True)
        )
        if self.comparisons != expected:
            raise ValueError("Incorrect comparison")
        check = self.inspection
        if (
            check.adapter_sha256 != batch.adapter_sha256
            or check.mapping_sha256 != batch.mapping_sha256
            or check.release_diff_sha256 != batch.release_diff_sha256
            or check.checked_ids != self.sample.selected
        ):
            raise ValueError("Incomplete batch inspection")
        if type(check.problems) is not tuple or any(
            type(p) is not Problem
            or (p.row_id is not None and p.row_id not in check.checked_ids)
            for p in check.problems
        ):
            raise ValueError("Unlinked sample problem")

    @classmethod
    def decode(cls, data: bytes, expected_digest: str) -> "Review":
        """Rebuild typed values and check the exact canonical byte representation."""
        if hashlib.sha256(data).hexdigest() != expected_digest:
            raise ValueError("Wrong record digest")
        try:
            _, _, body, _ = json.loads(data)
            batch = body["batch"]
            access = batch["access"]
            for role in ("producer", "reviewer"):
                access[role] = Agent(**access[role])
            batch["access"] = Access(**access)
            batch["source"] = Artifact(**batch["source"])
            batch["previous_records"] = tuple(batch["previous_records"])
            for row in batch["rows"]:
                row["proposal"] = Claim(**row["proposal"])
            batch["rows"] = tuple(Row(**r) for r in batch["rows"])
            sample = body["sample"]
            for item in body["comparisons"]:
                claim = item["reconstruction"]
                item["reconstruction"] = (
                    Unavailable(**claim) if "reason" in claim else Claim(**claim)
                )
                item["differences"] = tuple(item["differences"])
            check = body["inspection"]
            check["checked_ids"] = tuple(check["checked_ids"])
            check["problems"] = tuple(Problem(**p) for p in check["problems"])
            record = cls(
                Batch(**batch),
                Sample(
                    tuple((k, tuple(v)) for k, v in sample["strata"]),
                    tuple(sample["selected"]),
                    tuple(sample["individual"]),
                ),
                tuple(Comparison(**v) for v in body["comparisons"]),
                Inspection(**check),
            )
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Invalid review record") from error
        if data != record.encode():
            raise ValueError("Noncanonical or unsupported review record")
        return record

    def encode(self) -> bytes:
        """Immutable external record to retain by digest before persistence."""
        return _encode(["review-record-v1", RULE, asdict(self), self.verdicts()])

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.encode()).hexdigest()

    def verdicts(self) -> tuple[tuple[str, str, str], ...]:
        """Subject, kind and decision. The record pins reasons and locators."""
        subject = self.batch.digest
        decision = "reject" if self.inspection.problems else "accept"
        return (
            (subject, "batch", decision),
            *(
                (
                    _individual(subject, item.row_id),
                    "individual",
                    "quarantine" if item.differences else "accept",
                )
                for item in self.comparisons
            ),
        )


def _individual(batch_digest: str, row_id: str) -> str:
    return _digest(["review-individual-v1", batch_digest, row_id])


def simulate_review(
    batch: Batch,
    reconstruct: Callable[[Artifact, str], Claim | Unavailable],
    inspect: Callable[[Batch, Sample], Inspection],
) -> Review:
    """Offline only. Reconstruct from source before revealing sampled proposals."""
    blind = tuple(
        (row, reconstruct(batch.source, row.locator))
        for row in batch.rows
        if row.individual
    )
    comparisons = tuple(_compare(row, claim) for row, claim in blind)
    sample = batch.sample()
    return Review(batch, sample, comparisons, inspect(batch, sample))


@dataclass(frozen=True)
class Readers:
    working: Database
    protected: Database


def record_review(
    connection: Database,
    readers: Readers,
    record: Review,
    *,
    previous: tuple[Review, ...] = (),
) -> None:
    """Use a dedicated authenticated reviewer session after retaining the record."""
    access = record.batch.access
    with connection.transaction():
        if connection.execute("SELECT session_user::text").fetchone() != (
            access.reviewer.login,
        ):
            raise PermissionError("Wrong reviewer login")
        verify_revision(connection, "protected")
        check_access(readers, record.batch, previous=previous)
        _check_ledger(readers.protected, record, previous, writing=True)
        digest = record.digest
        for subject, kind, decision in record.verdicts():
            connection.execute(
                "SELECT authority.record_verdict(%s, %s, %s, %s, %s, %s)",
                (
                    access.scope_id,
                    subject,
                    kind,
                    access.producer.login,
                    decision,
                    digest,
                ),
            )


def review_rights(
    connection: Database, source: Artifact, audience: str, provider: str
) -> tuple[str, Assessment]:
    """Fingerprint current decisions, excluding the variable assessment time."""
    verify_revision(connection, "working")
    use = Use(audience, frozenset({Operation.MODEL_TRANSFER}), provider)
    result = assess_rights(connection, source, use)
    if not result.allowed:
        raise PermissionError("Source unavailable for model review")
    return _digest([asdict(f) for f in result.findings]), result


def check_access(
    readers: Readers, batch: Batch, *, previous: tuple[Review, ...] = ()
) -> None:
    """Trusted reader preflight for synthetic review. Does not reserve capacity."""
    verify_revision(readers.protected, "protected")
    access = batch.access
    producer, reviewer = access.producer, access.reviewer
    fingerprint, _ = review_rights(
        readers.working, batch.source, access.audience, access.provider
    )
    if fingerprint != access.rights_sha256:
        raise PermissionError("Changed rights")
    current = readers.protected.execute(
        """
        WITH active AS (
            SELECT p.* FROM authority.principal p
            JOIN pg_catalog.pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
            WHERE p.enabled AND r.rolcanlogin
        )
        SELECT 1 FROM authority.scope s
        JOIN authority.route r USING (scope_id)
        JOIN active a ON a.login = s.approver AND a.duty = 'approver'
        JOIN active p ON p.duty = 'producer' AND p.login::text = %s
        JOIN active v ON v.duty = 'reviewer' AND v.login::text = %s
        WHERE s.scope_id = %s AND s.policy_version = %s
          AND NOT pg_catalog.row_security_active('authority.verdict'::text)
          AND NOT s.held AND s.expires_at > clock_timestamp()
          AND r.route = 'model' AND p.model = %s AND p.model_version = %s
          AND v.model = %s AND v.model_version = %s
        """,
        (
            producer.login,
            reviewer.login,
            access.scope_id,
            access.policy_version,
            producer.model,
            producer.version,
            reviewer.model,
            reviewer.version,
        ),
    ).fetchone()
    if not current:
        raise PermissionError("Review access unavailable")
    rules = set(
        readers.working.execute("SELECT name, sign_rule FROM kg.predicate").fetchall()
    )
    for attempt in (batch, *(prior.batch for prior in previous)):
        if attempt.source != batch.source:
            raise ValueError("Changed source in retry history")
        if any(
            (row.proposal.predicate, row.sign_rule) not in rules for row in attempt.rows
        ):
            raise ValueError("Unregistered predicate or sign rule")


def _require_correction(prior: Review, batch: Batch) -> None:
    old = prior.batch
    if not prior.inspection.problems and not any(
        c.differences for c in prior.comparisons
    ):
        raise ValueError("Cannot supersede an accepted review")
    for problem in prior.inspection.problems:
        if problem.component != "sample":
            field = problem.component + "_sha256"
            if getattr(old, field) == getattr(batch, field):
                raise ValueError("Uncorrected review component")
    # Require a revised staging artifact and an actual correction or removal
    # at each disputed source location. Renaming a row or resampling cannot help.
    disputed = {p.row_id for p in prior.inspection.problems if p.row_id is not None}
    disputed.update(c.row_id for c in prior.comparisons if c.differences)
    if disputed:
        rejected = {row.proposal for row in old.rows if row.row_id in disputed}
        if old.staged_sha256 == batch.staged_sha256 or any(
            row.proposal in rejected for row in batch.rows
        ):
            raise ValueError("Uncorrected disputed claims")


def _check_ledger(
    connection: Database, record: Review, previous: tuple[Review, ...], *, writing: bool
) -> None:
    """One dedicated scope per retry chain. Compare all verdicts, including negatives."""
    access = record.batch.access
    producer, reviewer = access.producer, access.reviewer
    history: list[str] = []
    required: set[tuple[object, ...]] = set()
    for index, attempt in enumerate((*previous, record)):
        if attempt.batch.access != access or attempt.batch.previous_records != tuple(
            history
        ):
            raise ValueError("Incorrect retry history")
        for prior in previous[:index]:
            _require_correction(prior, attempt.batch)
        if index == len(previous) and writing:
            break
        digest = attempt.digest
        history.append(digest)
        required.update(
            (
                subject,
                kind,
                decision,
                digest,
                producer.login,
                producer.model,
                producer.version,
                reviewer.login,
                reviewer.model,
                reviewer.version,
                True,
            )
            for subject, kind, decision in attempt.verdicts()
        )
    actual = connection.execute(
        """
        SELECT subject, kind, decision, record_digest,
               producer, producer_model, producer_version,
               reviewer, reviewer_model, reviewer_version,
               recorded_at >= r.approved_at, recorded_at
        FROM authority.verdict v
        JOIN authority.route r USING (scope_id)
        WHERE scope_id = %s AND r.route = 'model'
        """,
        (access.scope_id,),
    ).fetchall()
    if {entry[:-1] for entry in actual} != required:
        raise PermissionError("Missing or conflicting protected verdicts")
    times: dict[str, list[datetime]] = defaultdict(list)
    for entry in actual:
        key, timestamp = entry[3], entry[-1]
        if not isinstance(key, str) or not isinstance(timestamp, datetime):
            raise PermissionError("Invalid protected chronology")
        times[key].append(timestamp.astimezone(UTC))
    for before, after in pairwise(history):
        if max(times[before]) >= min(times[after]):
            raise PermissionError("Invalid protected chronology")


def verify_review(
    readers: Readers,
    expected: Batch,
    record: Review,
    *,
    previous: tuple[Review, ...] = (),
) -> Sample:
    """Recheck a trusted staging projection against *all* relevant ledger entries."""
    if expected.digest != record.batch.digest:
        raise ValueError("Review does not match staging")
    check_access(readers, expected, previous=previous)
    for row in expected.rows:
        if not _valid_sign(row.sign_rule, row.proposal):
            raise ValueError("Sign violates predicate rule")
    _check_ledger(readers.protected, record, previous, writing=False)
    if any(decision != "accept" for _, _, decision in record.verdicts()):
        raise PermissionError("Rejected batch or quarantined claim")
    return record.sample
