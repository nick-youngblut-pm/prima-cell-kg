"""Internal, point-in-time eligibility checks for pinned source artifacts."""

from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum

import psycopg
from psycopg import sql
from psycopg.rows import class_row

from prima_cell_kg.schema import RevisionVisibilityError, verify_ledger

MAX_ARTIFACTS = 1000


class Operation(StrEnum):
    COMMERCIAL = "commercial"
    STORAGE = "storage"
    RETENTION = "retention"
    ADAPTATION = "adaptation"
    MODEL_USE = "model_use"
    MODEL_TRANSFER = "model_transfer"
    EXPORT = "export"


@dataclass(frozen=True)
class Artifact:
    artifact_id: str
    release_version: str
    file_sha256: str


@dataclass(frozen=True)
class Use:
    audience: str
    operations: frozenset[Operation]
    provider: str | None = None
    include_proprietary: bool = False
    notices: frozenset[str] = frozenset()
    controls: frozenset[str] = frozenset()

    def __post_init__(self) -> None:
        if not isinstance(self.audience, str) or not self.audience.strip():
            raise ValueError("An audience is required")
        if (
            not isinstance(self.operations, frozenset)
            or not self.operations
            or not all(isinstance(op, Operation) for op in self.operations)
        ):
            raise ValueError("Specify a nonempty set of operations")
        if type(self.include_proprietary) is not bool:
            raise ValueError("Invalid partition selection")
        for supplied in (self.notices, self.controls):
            if not isinstance(supplied, frozenset) or not all(
                isinstance(value, str) and value.strip() for value in supplied
            ):
                raise ValueError("Invalid obligations")
        if self.provider is not None and (
            not isinstance(self.provider, str) or not self.provider.strip()
        ):
            raise ValueError("Invalid provider")
        if (Operation.MODEL_TRANSFER in self.operations) != (self.provider is not None):
            raise ValueError("Specify a provider exactly for model transfer")


@dataclass(frozen=True)
class Finding:
    artifact: Artifact
    terms_version: int | None
    terms_sha256: str | None
    terms_url: str | None
    decision_version: int | None
    notices: tuple[str, ...]
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class Assessment:
    findings: tuple[Finding, ...]
    checked_at: datetime | None

    @property
    def allowed(self) -> bool:
        return bool(self.findings) and not any(item.reasons for item in self.findings)


@dataclass(frozen=True)
class _Record:
    artifact_id: str | None
    release_version: str | None
    file_sha256: str | None
    file_retrieved_at: datetime | None
    partition_name: str | None
    lineage_complete: bool | None
    terms_version: int | None
    terms_sha256: str | None
    terms_url: str | None
    terms_retrieved_at: datetime | None
    decision_version: int | None
    status: str | None
    audience: str | None
    effective_at: datetime | None
    expires_at: datetime | None
    cost: str | None
    permissions: list[str] | None
    providers: list[str] | None
    notices: list[str] | None
    required_controls: list[str] | None
    checked_at: datetime
    filtered: bool
    compatible: bool

    def check(self, use: Use, root: Artifact) -> Finding:
        if self.filtered or self.artifact_id is None:
            reason = (
                "ledger_visibility_unverified" if self.filtered else "unknown_artifact"
            )
            return Finding(root, None, None, None, None, (), (reason,))
        if (
            self.release_version is None
            or self.file_sha256 is None
            or self.file_retrieved_at is None
        ):
            # There is no trustworthy pin for an unresolved ID. Attribute
            # the denial to the requested artifact instead.
            return Finding(
                root, None, None, None, None, (), (f"missing_input:{self.artifact_id}",)
            )
        # Compare absolute instants even across a repeated local hour.
        checked_at = self.checked_at.astimezone(UTC)
        reasons = []
        if not self.lineage_complete:
            reasons.append("incomplete_lineage")
        if self.partition_name != "public" and not use.include_proprietary:
            reasons.append("restricted_partition")
        if self.file_retrieved_at.astimezone(UTC) > checked_at:
            reasons.append("future_file")
        if self.terms_retrieved_at is None:
            reasons.append("missing_terms")
        elif self.terms_retrieved_at.astimezone(UTC) > checked_at:
            reasons.append("future_terms")
        if self.decision_version is None:
            reasons.append("missing_decision")
        else:
            if self.status != "approved":
                reasons.append(f"status:{self.status}")
            if self.cost != "free":
                reasons.append("not_free")
            if self.audience != use.audience:
                reasons.append("wrong_audience")
            if (
                self.effective_at is None
                or self.effective_at.astimezone(UTC) > checked_at
            ):
                reasons.append("not_effective")
            if self.expires_at is not None and checked_at >= self.expires_at.astimezone(
                UTC
            ):
                reasons.append("expired")

            required = use.operations | {Operation.COMMERCIAL}
            if Operation.MODEL_TRANSFER in required:
                required = required | {Operation.MODEL_USE}
                if use.provider not in (self.providers or []):
                    reasons.append("forbidden_provider")
            if Operation.RETENTION in required:
                required = required | {Operation.STORAGE}
            for op in sorted(required):
                if op not in (self.permissions or []):
                    reasons.append(f"forbidden:{op.value}")
            if self.notices is None or not use.notices.issuperset(self.notices):
                reasons.append("missing_notice")
            if self.required_controls is None or not use.controls.issuperset(
                self.required_controls
            ):
                reasons.append("unmet_controls")

        return Finding(
            Artifact(self.artifact_id, self.release_version, self.file_sha256),
            self.terms_version,
            self.terms_sha256,
            self.terms_url,
            self.decision_version,
            tuple(self.notices or ()),
            tuple(reasons),
        )


def assess_rights(
    connection: psycopg.Connection[tuple[object, ...]],
    artifact: Artifact,
    use: Use,
    *,
    schema: str = "public",
) -> Assessment:
    """Check the entire closure in one statement. Keep findings access-controlled."""
    try:
        expected = verify_ledger(connection, schema)
    except RevisionVisibilityError:
        denied = Finding(
            artifact, None, None, None, None, (), ("ledger_visibility_unverified",)
        )
        return Assessment((denied,), None)
    revisions = sql.Identifier(schema, "alembic_working")
    sources = sql.Identifier(schema, "source_release")
    terms = sql.Identifier(schema, "terms_observation")
    decisions = sql.Identifier(schema, "license_decision")
    with connection.cursor(row_factory=class_row(_Record)) as cursor:
        cursor.execute(
            sql.SQL("""
            WITH RECURSIVE inputs(id) AS (
                SELECT artifact_id::text FROM {sources}
                WHERE artifact_id = %s AND release_version = %s AND file_sha256 = %s
                UNION
                SELECT unnest(s.upstream_ids)
                FROM inputs i JOIN {sources} s ON s.artifact_id = i.id
            )
            SELECT i.id AS artifact_id, s.release_version, s.file_sha256, s.file_retrieved_at,
                   s.partition_name, s.lineage_complete,
                   t.terms_version, t.terms_sha256, t.terms_url, t.terms_retrieved_at,
                   d.decision_version, d.status, d.audience, d.effective_at,
                   d.expires_at, d.cost, d.permissions::text[], d.providers::text[],
                   d.notices::text[], d.required_controls::text[],
                   statement_timestamp() AS checked_at, visibility.filtered, visibility.compatible
            FROM (
                SELECT (SELECT count(*) = 1 AND min(version_num) = %s
                        FROM {revisions}) AS compatible,
                       row_security_active(%s::text)
                    OR row_security_active(%s::text)
                    OR row_security_active(%s::text)
                    OR row_security_active(%s::text) AS filtered
            ) visibility
            LEFT JOIN (SELECT id FROM inputs LIMIT %s) i ON NOT visibility.filtered
            LEFT JOIN {sources} s ON s.artifact_id = i.id
            LEFT JOIN LATERAL (
                SELECT * FROM {terms} WHERE artifact_id = i.id
                ORDER BY terms_version DESC LIMIT 1
            ) t ON true
            LEFT JOIN LATERAL (
                SELECT * FROM {decisions}
                WHERE artifact_id = i.id AND terms_version = t.terms_version
                ORDER BY decision_version DESC LIMIT 1
            ) d ON true
            ORDER BY i.id COLLATE "C"
            """).format(
                revisions=revisions, sources=sources, terms=terms, decisions=decisions
            ),
            (
                artifact.artifact_id,
                artifact.release_version,
                artifact.file_sha256,
                expected,
                revisions.as_string(connection),
                sources.as_string(connection),
                terms.as_string(connection),
                decisions.as_string(connection),
                MAX_ARTIFACTS + 1,
            ),
        )
        records = cursor.fetchall()
    # A migration may have committed between preflight and this snapshot.
    if records and not records[0].compatible:
        raise RuntimeError(
            "Ledger changed during assessment: unsupported ledger revision"
        )
    checked_at = records[0].checked_at.astimezone(UTC) if records else None
    if not records or len(records) > MAX_ARTIFACTS:
        reason = "closure_too_large" if records else "unknown_artifact"
        findings = (Finding(artifact, None, None, None, None, (), (reason,)),)
        return Assessment(findings, checked_at)
    return Assessment(tuple(row.check(use, artifact) for row in records), checked_at)
