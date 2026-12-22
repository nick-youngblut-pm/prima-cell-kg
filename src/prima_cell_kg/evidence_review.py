"""Offline review of a synthetic import. No model dispatch or graph writes."""

import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Callable
from dataclasses import asdict, dataclass, fields

import psycopg

from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import verify_revision

type Database = psycopg.Connection[tuple[object, ...]]
RULE = "one-per-stratum-sha256-v1"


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

    def __post_init__(self) -> None:
        if type(self.producer) is not Agent or type(self.reviewer) is not Agent:
            raise ValueError("Producer and reviewer required")
        _text(self.scope_id, self.audience, self.provider)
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
        return _digest(["review-access-v1", asdict(self)])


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
    seed: str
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
            self.seed,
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
            min(ids, key=lambda rid: _digest([RULE, self.seed, name, rid]))
            for name, ids in strata
        }
        return Sample(
            strata,
            tuple(sorted(chosen)),
            tuple(r.row_id for r in self.rows if r.individual),
        )

    @property
    def digest(self) -> str:
        return _digest(["review-batch-v1", RULE, asdict(self), asdict(self.sample())])


@dataclass(frozen=True)
class Problem:
    row_id: str
    code: str
    reason: str

    def __post_init__(self) -> None:
        _text(self.row_id, self.code, self.reason)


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
    reconstruction: Claim
    differences: tuple[str, ...]


def _compare(row: Row, claim: Claim) -> Comparison:
    if type(claim) is not Claim:
        raise ValueError("Missing reconstruction")
    differences = [
        f.name
        for f in fields(Claim)
        if getattr(row.proposal, f.name) != getattr(claim, f.name)
    ]
    if not _valid_sign(row.sign_rule, claim):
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
            type(p) is not Problem or p.row_id not in check.checked_ids
            for p in check.problems
        ):
            raise ValueError("Unlinked sample problem")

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
    reconstruct: Callable[[Artifact, str], Claim],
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


def record_review(connection: Database, readers: Readers, record: Review) -> None:
    """Use a dedicated authenticated reviewer session after retaining the record."""
    access = record.batch.access
    with connection.transaction():
        if connection.execute("SELECT session_user::text").fetchone() != (
            access.reviewer.login,
        ):
            raise PermissionError("Wrong reviewer login")
        verify_revision(connection, "protected")
        check_access(readers, record.batch)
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
) -> str:
    """Fingerprint current decisions, excluding the variable assessment time."""
    verify_revision(connection, "working")
    use = Use(audience, frozenset({Operation.MODEL_TRANSFER}), provider)
    result = assess_rights(connection, source, use)
    if not result.allowed:
        raise PermissionError("Source unavailable for model review")
    return _digest([asdict(f) for f in result.findings])


def check_access(readers: Readers, batch: Batch) -> None:
    """Trusted reader preflight for synthetic review. Does not reserve capacity."""
    verify_revision(readers.protected, "protected")
    access = batch.access
    producer, reviewer = access.producer, access.reviewer
    if (
        review_rights(readers.working, batch.source, access.audience, access.provider)
        != access.rights_sha256
    ):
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
    if any((row.proposal.predicate, row.sign_rule) not in rules for row in batch.rows):
        raise ValueError("Unregistered predicate or sign rule")


def verify_review(readers: Readers, expected: Batch, record: Review) -> Sample:
    """Recheck a trusted staging projection against *all* relevant ledger entries."""
    if expected.digest != record.batch.digest:
        raise ValueError("Review does not match staging")
    check_access(readers, expected)
    for row in expected.rows:
        if not _valid_sign(row.sign_rule, row.proposal):
            raise ValueError("Sign violates predicate rule")
    access = expected.access
    producer, reviewer = access.producer, access.reviewer
    digest = record.digest
    required = {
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
        for subject, kind, decision in record.verdicts()
    }
    batch_id = expected.digest
    subjects = [batch_id, *(_individual(batch_id, row.row_id) for row in expected.rows)]
    actual = readers.protected.execute(
        """
        SELECT subject, kind, decision, record_digest,
               producer, producer_model, producer_version,
               reviewer, reviewer_model, reviewer_version,
               recorded_at >= r.approved_at
        FROM authority.verdict v
        JOIN authority.route r USING (scope_id)
        WHERE scope_id = %s AND r.route = 'model' AND subject::text = ANY(%s)
          AND NOT row_security_active('authority.verdict')
        """,
        (access.scope_id, subjects),
    ).fetchall()
    if set(actual) != required:
        raise PermissionError("Missing or conflicting protected verdicts")
    if any(decision != "accept" for _, _, decision in record.verdicts()):
        raise PermissionError("Rejected batch or quarantined claim")
    return record.sample
