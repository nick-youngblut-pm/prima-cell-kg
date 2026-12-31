"""Minimal reader for one restored synthetic snapshot under a restricted login.

It covers exact contexts and lineage only. The pinned identifiers select the
expected copy and grant no access. PostgreSQL view grants enforce that.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction

from psycopg.pq import TransactionStatus
from psycopg.rows import class_row

from prima_cell_kg.export import SERVING
from prima_cell_kg.schema import Database, verify_revision


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: str
    release_id: str
    audience: str


@dataclass(frozen=True)
class Result:
    assertion_id: str
    predicate: str
    source_id: str
    source_kind: str
    source_taxon: int | None
    target_id: str
    target_kind: str
    target_taxon: int | None
    scope_id: str
    sign: int | None
    support: int
    opposition: int
    qualified_null: int
    unresolved: int
    inconclusive: int
    unknown_origin: int
    overlapping: int
    sensitivity_low: int
    sensitivity_high: int
    eligible: int
    informative: int
    voting: int
    status: str
    replication: str
    captures_opposition: str
    captures_qualified_null: str

    @property
    def counts(self) -> tuple[int, ...]:
        return self.support, self.opposition, self.qualified_null, self.unresolved

    @property
    def fractions(self) -> tuple[Fraction | None, ...]:
        total = sum(self.counts)
        return tuple(Fraction(value, total) if total else None for value in self.counts)


@dataclass(frozen=True)
class Origin:
    locator: str
    outcome: str
    group_id: str | None
    relative_stance: str | None
    artifact_id: str
    observation_version: str
    publication: str | None
    experiment_publications: list[str] | None
    experiment_id: str | None
    selected_experiment: bool
    ci_low: Decimal | None
    ci_high: Decimal | None
    margin_low: Decimal | None
    margin_high: Decimal | None
    quality_assessment: str
    sample_size: int | None
    technical_id: str | None
    confounded: bool | None
    study_id: str | None
    file_sha256: str
    reporting_id: str
    resource: str
    reporting_version: str
    reporting_sha256: str


@contextmanager
def _open(db: Database, pin: Snapshot) -> Iterator[None]:
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("The reader requires an idle connection")
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        db.execute("SET LOCAL statement_timeout = '5s'")
        verify_revision(db, "serving", SERVING)
        if db.execute(
            """SELECT snapshot_id, release_id, serving_revision, audience
               FROM serving.snapshot"""
        ).fetchall() != [(pin.snapshot_id, pin.release_id, SERVING, pin.audience)]:
            raise LookupError("Unexpected snapshot")
        yield


def lookup(db: Database, pin: Snapshot, source: str, scope: str) -> tuple[Result, ...]:
    """Return directed relationships from one source in one exact context."""
    with _open(db, pin), db.cursor(row_factory=class_row(Result)) as cursor:
        if (
            db.execute(
                "SELECT 1 FROM serving.context WHERE scope_id = %s", (scope,)
            ).fetchone()
            is None
        ):
            raise LookupError("Unknown context")
        cursor.execute(
            """
            SELECT assertion_id, predicate, source_id, source_kind, source_taxon, target_id,
                   target_kind, target_taxon, scope_id, sign, support,
                   opposition, qualified_null, unresolved, inconclusive, unknown_origin,
                   overlapping, sensitivity_low, sensitivity_high,
                   eligible, informative, voting, status, replication,
                   captures_opposition, captures_qualified_null
            FROM serving.relationship
            WHERE snapshot_id = %s AND source_id = %s AND scope_id = %s
            ORDER BY target_id COLLATE "C", predicate COLLATE "C", sign, assertion_id COLLATE "C"
            """,
            (pin.snapshot_id, source, scope),
        )
        return tuple(cursor)


def lineage(db: Database, pin: Snapshot, claim: Result) -> tuple[Origin, ...]:
    """Return the input artifacts for a claim, with the direct source first."""
    with _open(db, pin), db.cursor(row_factory=class_row(Origin)) as cursor:
        cursor.execute(
            """
            SELECT e.locator, e.outcome, e.group_id, e.relative_stance,
                   l.artifact_id, l.release_version AS observation_version, e.publication,
                   l.publications AS experiment_publications,
                   l.experiment_id, l.selected_experiment,
                   e.ci_low::numeric, e.ci_high::numeric,
                   e.margin_low::numeric, e.margin_high::numeric,
                   e.quality_assessment, e.sample_size,
                   e.technical_id, e.confounded,
                   l.study_id, l.file_sha256, e.reporting_id,
                   f.resource, f.release_version AS reporting_version,
                   f.file_sha256 AS reporting_sha256
            FROM serving.relationship r
            JOIN serving.evidence e ON (r.snapshot_id,r.assertion_id) = (e.snapshot_id,e.claim_id)
            JOIN serving.lineage l ON l.evidence_id = e.evidence_id
            JOIN serving.reporting f ON f.evidence_id=e.evidence_id AND f.artifact_id=e.reporting_id
            WHERE r.snapshot_id = %s AND r.assertion_id = %s AND r.scope_id = %s
              AND r.source_id = %s AND r.target_id = %s AND r.predicate = %s
              AND r.sign IS NOT DISTINCT FROM %s::bigint
              AND r.source_kind = %s AND r.target_kind = %s
              AND r.source_taxon IS NOT DISTINCT FROM %s::bigint
              AND r.target_taxon IS NOT DISTINCT FROM %s::bigint
            ORDER BY e.locator COLLATE "C", e.evidence_id COLLATE "C", (e.artifact_id = l.artifact_id) DESC,
                     l.artifact_id COLLATE "C", l.experiment_id COLLATE "C"
            """,
            (
                pin.snapshot_id,
                claim.assertion_id,
                claim.scope_id,
                claim.source_id,
                claim.target_id,
                claim.predicate,
                claim.sign,
                claim.source_kind,
                claim.target_kind,
                claim.source_taxon,
                claim.target_taxon,
            ),
        )
        return tuple(cursor)
