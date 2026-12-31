"""Restricted synthetic publisher. No production catalog or reader grants.

Only Request crosses the agent boundary. A dedicated job independently
resolves all other inputs from trusted, immutable storage. Never execute
producer code, deserialize producer objects or use a producer connection.
"""

from __future__ import annotations

import json
import re
from collections import Counter, defaultdict
from contextlib import suppress
from dataclasses import KW_ONLY, asdict, dataclass
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID

from psycopg.pq import TransactionStatus
from psycopg.rows import class_row

from prima_cell_kg.adapter_validation import Adapter, CodeReview, verify_adapter
from prima_cell_kg.authority import AUTHORITY_REVISION
from prima_cell_kg.calibration import Calibration, Drill, DrillKind, Scope
from prima_cell_kg.checkpoint import Manifest
from prima_cell_kg.evidence_review import Readers, Review, _require_correction
from prima_cell_kg.operations import (
    IntegrityChecks,
    ReleaseProfile,
    Removal,
    Stage,
    compare_releases,
    measured,
    observe,
)
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import Database, verify_revision

if TYPE_CHECKING:
    from prima_cell_kg.export import VerifiedRelease
    from prima_cell_kg.snapshot import Snapshot


def _digest(*parts: object) -> str:
    data = json.dumps(parts, sort_keys=True, separators=(",", ":"), default=str)
    return sha256(data.encode()).hexdigest()


@dataclass(frozen=True)
class Request:
    manifest_sha256: str
    expected_generation: int
    _: KW_ONLY
    automatic: bool = False
    rollback: bool = False

    def __post_init__(self) -> None:
        if (
            type(self.manifest_sha256) is not str
            or not re.fullmatch("[0-9a-f]{64}", self.manifest_sha256)
            or type(self.expected_generation) is not int
            or not 0 <= self.expected_generation < 2**63 - 1
            or type(self.automatic) is not bool
            or type(self.rollback) is not bool
        ):
            raise ValueError("Invalid publication request")

    @property
    def digest(self) -> str:
        """Approval subject for each contributing scope, including on rollback."""
        return _digest("synthetic-publication-v1", asdict(self))


@dataclass(frozen=True)
class Validation:
    """Independent operational evidence, including separate SDK comparison."""

    request: Request
    previous: ReleaseProfile | None
    candidate: ReleaseProfile
    checks: IntegrityChecks

    @property
    def digest(self) -> str:
        return _digest("synthetic-validation-v1", asdict(self))

    @property
    def previous_profile(self) -> str | None:
        if self.previous is None:
            return None
        return _digest("synthetic-profile-v1", asdict(self.previous))

    @property
    def candidate_profile(self) -> str:
        return _digest("synthetic-profile-v1", asdict(self.candidate))


@dataclass(frozen=True)
class Reviews:
    """Retained records for one admission batch."""

    manifest: Manifest
    code: CodeReview
    evidence: Review
    previous: tuple[Review, ...] = ()
    previous_adapters: tuple[Adapter, ...] = ()
    other_denials: tuple[tuple[Review, Adapter], ...] = ()


@dataclass(frozen=True)
class _Member:
    evidence_id: str
    batch_sha256: str
    code_review_sha256: str
    evidence_review_sha256: str
    scope_id: str
    policy_sha256: str
    rules_sha256: str
    reporting_id: str
    source_form: str
    predicate: str
    epistemic_status: str
    study_design: str
    method: str
    stance: str
    quality_rule: str
    quality_assessment: str
    independence: str


def _check_history(db: Database, record: Reviews) -> None:
    """Compare the admission mapping pin to current rights and other scopes."""
    batch = record.evidence.batch
    negatives = db.execute(
        """SELECT v.scope_id, v.record_digest, v.subject, v.kind, v.decision,
                  v.recorded_at <= b.recorded_at
           FROM authority.verdict v JOIN authority.route r USING (scope_id)
           JOIN kg.admission_batch b ON b.batch_sha256 = %s
           WHERE r.route='model' AND v.scope_id<>%s AND v.decision<>'accept'""",
        (batch.digest, batch.access.scope_id),
    ).fetchall()
    expected = {row[:5] for row in negatives}
    original = {row[1] for row in negatives if row[5]}
    retained: set[tuple[str, str, str, str, str]] = set()
    related = []
    for prior, adapter in record.other_denials:
        if prior.batch.adapter_sha256 != adapter.digest or (
            any(p.component == "adapter" for p in prior.inspection.problems)
            and adapter.executable_digest == record.code.adapter.executable_digest
        ):
            raise PermissionError("Rejected or mismatched adapter")
        retained.update(
            (prior.batch.access.scope_id, prior.digest, subject, kind, decision)
            for subject, kind, decision in prior.verdicts()
            if decision != "accept"
        )
        same = db.execute(
            """SELECT a.resource = b.resource FROM public.source_release a,
               public.source_release b WHERE a.artifact_id = %s AND b.artifact_id = %s""",
            (prior.batch.source.artifact_id, batch.source.artifact_id),
        ).fetchone()
        if same is None:
            raise PermissionError("Unknown reporting source")
        if same[0]:
            # A later rejection can dispute an earlier claim but cannot
            # retroactively change the admission-time mapping digest.
            _require_correction(prior, batch)
            # Apply the same coverage rule as admission, including to a
            # later dispute on a differently sized or renumbered batch.
            systematic = any(p.component != "sample" for p in prior.inspection.problems)
            disputed = {p.row_id for p in prior.inspection.problems}
            disputed.update(c.row_id for c in prior.comparisons if c.differences)
            locators = {r.locator for r in prior.batch.rows if r.row_id in disputed}
            compared = {
                c.row_id for c in record.evidence.comparisons if not c.differences
            }
            for row in batch.rows:
                if row.row_id in compared:
                    continue
                if systematic:
                    raise PermissionError(
                        "Missing individual review after systematic rejection"
                    )
                if row.row_id in disputed:
                    raise PermissionError(
                        "Missing individual review for disputed record"
                    )
                if row.locator in locators:
                    raise PermissionError(
                        "Missing individual review for disputed locator"
                    )
            if prior.digest not in record.manifest.notes.reviews:
                raise PermissionError("Missing linked rejection")
            if prior.digest in original:
                related.append(prior.digest)
    if retained != expected:
        raise PermissionError("Missing or changed cross-scope review history")

    with db.cursor(row_factory=class_row(Artifact)) as cursor:
        cursor.execute(
            """SELECT s.artifact_id, s.release_version, s.file_sha256
               FROM kg.admission_batch b JOIN kg.artifact a ON a.id = b.artifact_id
               JOIN public.source_release s ON s.artifact_id = a.stable_id
               WHERE b.batch_sha256 = %s""",
            (batch.digest,),
        )
        origin = cursor.fetchone()
    if origin is None:
        raise PermissionError("Unknown observation source")
    result = assess_rights(
        db,
        origin,
        Use(
            batch.access.audience,
            frozenset({Operation.RETENTION, Operation.ADAPTATION}),
        ),
    )
    # Admission binds observation rights independently of reporting rights.
    # A decision changed between review and freeze must invalidate the review.
    pins = _digest("origin-rights-v1", [asdict(item) for item in result.findings])
    mapping = json.dumps(["canonical-v1", pins, sorted(related)], separators=(",", ":"))
    if not result.allowed or batch.mapping_version != mapping:
        raise PermissionError("Changed observation rights or related rejections")


def requirements(
    db: Database, snapshot_id: str, records: tuple[Reviews, ...]
) -> frozenset[tuple[str, str]]:
    """Review scope and coverage key for every calibration the release needs."""
    needed = calibration_scopes(db, snapshot_id, records)
    return frozenset((scope_id, scope.coverage) for scope_id, scope in needed)


def calibration_scopes(
    db: Database, snapshot_id: str, records: tuple[Reviews, ...]
) -> frozenset[tuple[str, Scope]]:
    """Reconstruct calibration scopes from admitted members and verified reviews."""
    from prima_cell_kg.snapshot import load_snapshot

    frozen = load_snapshot(db, snapshot_id)
    with db.cursor(row_factory=class_row(_Member)) as cursor:
        cursor.execute(
            """
            SELECT m.evidence_id, b.batch_sha256, b.code_review_sha256,
                   b.evidence_review_sha256, b.scope_id, b.policy_sha256, b.rules_sha256,
                   e.reporting_id, e.source_form, a.predicate, e.epistemic_status, e.study_design,
                   e.method, e.stance, e.quality_rule, e.quality_assessment, e.independence
            FROM kg.snapshot_membership m
            JOIN kg.evidence e ON e.stable_id = m.evidence_id
            JOIN kg.assertion a ON a.id = e.assertion_id
            JOIN kg.admission_change c ON c.evidence_id = m.evidence_id
            JOIN kg.admission_batch b ON b.id = c.batch_id AND b.reporting_id = e.reporting_id
             AND b.artifact_id = e.artifact_id AND b.rules_sha256 = m.rules_sha256
            WHERE m.snapshot_id = %s AND b.audience = %s
            """,
            (snapshot_id, frozen.audience),
        )
        members = cursor.fetchall()
    if not members or {m.evidence_id for m in members} != frozen.evidence_ids:
        raise ValueError("Expected complete nonempty admission history")
    by_batch = {r.evidence.batch.digest: r for r in records}
    if len(by_batch) != len(records) or by_batch.keys() != {
        m.batch_sha256 for m in members
    }:
        raise ValueError("Missing or unexpected reviews")
    for record in records:
        verify_adapter(
            Readers(db, db),
            record.manifest,
            record.code.adapter,
            record.evidence.batch,
            record.code,
            record.evidence,
            previous=record.previous,
            previous_adapters=record.previous_adapters,
        )
        _check_history(db, record)
    needed = set()
    for member in members:
        retained = by_batch[member.batch_sha256]
        access = retained.evidence.batch.access
        if (
            access.data_class != "synthetic"
            or retained.evidence.batch.source.artifact_id != member.reporting_id
            or access.scope_id != member.scope_id
            or access.audience != frozen.audience
            or access.policy_version != member.policy_sha256
            or retained.code.adapter.rules_sha256 != member.rules_sha256
            or retained.evidence.digest != member.evidence_review_sha256
            or retained.code.digest != member.code_review_sha256
        ):
            raise PermissionError("Changed admission or review scope")
        scope = Scope.of(
            asdict(member),
            member.predicate,
            access,
            member.rules_sha256,
            frozen.policy_sha256,
        )
        needed.add((member.scope_id, scope))
    return frozenset(needed)


def derive_profile(db: Database, snapshot_id: str, release: UUID) -> ReleaseProfile:
    """Count frozen rows only. The caller supplies nothing but the release label."""
    from prima_cell_kg.snapshot import load_snapshot

    frozen = load_snapshot(db, snapshot_id)
    members = db.execute(
        """
        SELECT e.reporting_id, a.predicate, a.scope_id, e.stance,
               CASE WHEN kg.match_context(a.scope_id, a.scope_id) = 'exact'
                    THEN 'complete' ELSE 'missing' END,
               CASE WHEN c.voting = 0 THEN 'no_votes'
                    WHEN c.voting IN (c.support, c.opposition, c.qualified_null)
                    THEN 'unanimous' ELSE 'mixed' END,
               h.coverage
        FROM kg.snapshot_membership m
        JOIN kg.evidence e ON e.stable_id = m.evidence_id
        JOIN kg.assertion a ON a.id = e.assertion_id
        JOIN kg.admission_change h ON h.evidence_id = m.evidence_id
        JOIN kg.consensus c ON c.snapshot_id = m.snapshot_id AND c.assertion_id = a.stable_id
        WHERE m.snapshot_id = %s
        """,
        (snapshot_id,),
    ).fetchall()
    # Admitted at this cutoff but withheld from the frozen population.
    withheld = db.execute(
        """
        SELECT count(*) FROM kg.admitted_at(%s) e
        JOIN kg.admission_change h ON h.evidence_id = e.stable_id
        JOIN kg.admission_batch b ON b.id = h.batch_id
        WHERE b.audience = %s AND e.stable_id <> ALL(%s)
        """,
        (frozen.source_cutoff, frozen.audience, sorted(frozen.evidence_ids)),
    ).fetchone()
    pins: dict[str, list[str]] = defaultdict(list)
    for source, artifact, terms, decision in db.execute(
        """
        SELECT DISTINCT e.reporting_id, p.artifact_id, p.terms_version, p.decision_version
        FROM (SELECT * FROM kg.snapshot_origin UNION ALL
              SELECT * FROM kg.snapshot_reporting) p
        JOIN kg.evidence e ON e.stable_id = p.evidence_id
        WHERE p.snapshot_id = %s
        """,
        (snapshot_id,),
    ):
        pins[str(source)].append(f"{artifact}@{terms}.{decision}")
    if withheld is None or type(withheld[0]) is not int:
        raise ValueError("Invalid withheld count")

    def count(column: int) -> dict[str, int]:
        return dict(Counter(str(row[column]) for row in members))

    profile = ReleaseProfile(
        release=release,
        accepted=len(frozen.evidence_ids),
        rejected=withheld[0],
        source=count(0),
        predicate=count(1),
        context=count(2),
        support=count(3),
        missingness=count(4),
        disagreement=count(5),
        coverage=count(6),
        rights_by_source={k: " ".join(sorted(v)) for k, v in pins.items()},
    )
    profile.validate()
    return profile


def removals(
    db: Database, previous_id: str, candidate_id: str, *, rollback: bool = False
) -> dict[Removal, int]:
    """Look up a recorded reason for every released record the candidate lacks."""
    from prima_cell_kg.snapshot import load_snapshot

    previous = load_snapshot(db, previous_id)
    candidate = load_snapshot(db, candidate_id)
    rows = db.execute(
        """
        SELECT ARRAY(
                   SELECT artifact_id::text FROM kg.snapshot_origin
                   WHERE snapshot_id = %(previous)s AND evidence_id = h.evidence_id
                   UNION
                   SELECT artifact_id::text FROM kg.snapshot_reporting
                   WHERE snapshot_id = %(previous)s AND evidence_id = h.evidence_id
               ) AS sources,
               -- A candidate frozen before the correction cannot contain it.
               EXISTS (SELECT FROM kg.admission_change n
                       WHERE n.previous_sha256 = h.version_sha256 AND n.batch_id <= %(cutoff)s),
               ARRAY(SELECT a.stable_id::text FROM kg.artifact a
                     JOIN kg.artifact_exclusion x ON x.artifact_id = a.id
                     WHERE x.policy_sha256 IN (%(policy)s, b.policy_sha256, b.rules_sha256))
        FROM kg.admission_change h JOIN kg.admission_batch b ON b.id = h.batch_id
        WHERE h.evidence_id = ANY(%(lost)s)
        """,
        {
            "previous": previous_id,
            "cutoff": candidate.source_cutoff,
            "policy": previous.policy_sha256,
            "lost": sorted(previous.evidence_ids - candidate.evidence_ids),
        },
    ).fetchall()
    names = {str(name) for row in rows for name in _names(row[0])}
    superseded = {
        str(row[0])
        for row in db.execute(
            """SELECT a.stable_id FROM kg.artifact a
               JOIN kg.artifact_supersession s ON s.previous_id = a.id
               WHERE a.stable_id = ANY(%s)""",
            (sorted(names),),
        )
    }
    # A newer decision explains nothing if it still permits the release.
    use = Use(
        previous.audience,
        frozenset({Operation.RETENTION, Operation.ADAPTATION, Operation.EXPORT}),
    )
    with db.cursor(row_factory=class_row(Artifact)) as cursor:
        cursor.execute(
            """SELECT artifact_id, release_version, file_sha256
               FROM public.source_release WHERE artifact_id = ANY(%s)""",
            (sorted(names),),
        )
        denied = {
            pin.artifact_id
            for pin in cursor.fetchall()
            if not assess_rights(db, pin, use).allowed
        }
    found: Counter[Removal] = Counter()
    for sources, corrected, excluded in rows:
        pins = _names(sources)
        if corrected is True:
            reason = Removal.CORRECTION
        elif pins & _names(excluded):
            reason = Removal.EXCLUSION
        elif pins & superseded:
            reason = Removal.SUPERSESSION
        elif pins & denied:
            reason = Removal.RIGHTS
        else:
            # Returning to a published release drops later additions by design.
            reason = Removal.ROLLBACK if rollback else Removal.UNEXPLAINED
        found[reason] += 1
    return dict(found)


def _names(value: object) -> set[str]:
    if not isinstance(value, list):
        raise TypeError("Expected artifact names")
    return {str(item) for item in value}


def _observe(request: Request, frozen: Snapshot) -> None:
    observe(
        request.manifest_sha256,
        frozen.membership_sha256,
        frozen.policy_sha256,
        len(frozen.evidence_ids),
    )


def _check_drift(db: Database, validation: Validation, snapshot_id: str) -> None:
    """Rebuild both profiles and explain every loss from the working history."""
    previous, removed = validation.previous, None
    if previous is not None:
        active = db.execute(
            "SELECT snapshot_id FROM rehearsal.history WHERE generation = %s",
            (validation.request.expected_generation,),
        ).fetchone()
        if active is None:
            raise PermissionError("Unknown previous generation")
        baseline = str(active[0])
        if derive_profile(db, baseline, previous.release) != previous:
            raise ValueError("Previous profile differs from its frozen snapshot")
        removed = removals(
            db, baseline, snapshot_id, rollback=validation.request.rollback
        )
    candidate = validation.candidate
    if derive_profile(db, snapshot_id, candidate.release) != candidate:
        raise ValueError("Candidate profile differs from the frozen snapshot")
    compare_releases(
        previous, candidate, validation.checks, removed=removed
    ).require_integrity()


def _check_proof(
    db: Database,
    validation: Validation,
    records: tuple[Reviews, ...],
    *,
    restored: VerifiedRelease | None = None,
) -> str:
    from prima_cell_kg.snapshot import load_snapshot, verify_lineage

    request = validation.request
    registration = db.execute(
        """
        SELECT v.snapshot_id, v.release_id, m.logical_sha256
        FROM rehearsal.validation v JOIN snapshot_catalog.manifest m USING (snapshot_id)
        WHERE v.request = %s AND v.report = %s
          AND v.manifest = %s AND m.manifest_sha256 = v.manifest
          AND v.expected_generation = %s
          AND v.previous_profile IS NOT DISTINCT FROM %s AND v.candidate_profile = %s
          AND v.automatic = %s AND v.rollback = %s AND v.expires_at > clock_timestamp()
        """,
        (
            request.digest,
            validation.digest,
            request.manifest_sha256,
            request.expected_generation,
            validation.previous_profile,
            validation.candidate_profile,
            request.automatic,
            request.rollback,
        ),
    ).fetchone()
    if registration is None or not isinstance(registration[0], str):
        raise PermissionError("Unverified catalog or report")
    snapshot_id = registration[0]
    release_id, logical = registration[1:]
    frozen = load_snapshot(db, snapshot_id)
    _observe(request, frozen)
    if frozen.release_id != release_id or (validation.previous is None) != (
        request.expected_generation == 0
    ):
        raise ValueError("Release or validation mismatch")
    if restored is None:
        # Refuse even a private copy if either source history has changed.
        # The READ COMMITTED path locks mutable inputs until publication.
        verify_lineage(db, snapshot_id)
    elif (
        restored.snapshot_id != snapshot_id
        or restored.manifest_sha256 != request.manifest_sha256
        or restored.logical_sha256 != logical
        or restored.release_id != release_id
        or restored.membership_sha256 != frozen.membership_sha256
        or restored.policy_sha256 != frozen.policy_sha256
    ):
        raise ValueError("Restored release mismatch")
    _check_drift(db, validation, snapshot_id)
    needed = requirements(db, snapshot_id, records)
    rules = {r.code.access.scope_id: r.code.adapter.rules_scope for r in records}
    approved = db.execute(
        "SELECT scope_id, coverage, rules_scope FROM rehearsal.requirement WHERE request = %s",
        (request.digest,),
    ).fetchall()
    if set(approved) != {(s, coverage, rules[s]) for s, coverage in needed}:
        raise PermissionError("Changed publication scope")
    return snapshot_id


def _authorize(
    db: Database,
    validation: Validation,
    records: tuple[Reviews, ...],
    *,
    restored: VerifiedRelease | None = None,
) -> None:
    snapshot_id = _check_proof(db, validation, records, restored=restored)
    request = validation.request
    # In both phases carry the earliest rights or review expiry through
    # the last potentially blocking authorization and accounting checks.
    scopes = [r.code.adapter.rules_scope for r in records] + [
        r.code.access.scope_id for r in records
    ]
    result = db.execute(
        """
        SELECT rehearsal.record(%s, %s, least(
            (SELECT min(d.expires_at) FROM (
                SELECT artifact_id, terms_version, decision_version
                FROM kg.snapshot_origin WHERE snapshot_id = %s
                UNION ALL
                SELECT artifact_id, terms_version, decision_version
                FROM kg.snapshot_reporting WHERE snapshot_id = %s
             ) pins JOIN public.license_decision d
               USING (artifact_id, terms_version, decision_version)),
            (SELECT min(expires_at) FROM authority.scope WHERE scope_id = ANY(%s))
        ), %s)
        """,
        (
            request.digest,
            validation.digest,
            snapshot_id,
            snapshot_id,
            scopes,
            restored is not None,
        ),
    ).fetchone()
    expected = None if restored is None else request.expected_generation + 1
    if result != (expected,):
        raise RuntimeError("Unexpected publication generation")


def _check_unattended(
    db: Database,
    request: Request,
    records: tuple[Reviews, ...],
    reports: tuple[bytes, ...],
) -> None:
    """Match every protected digest to a retained report and repeat its result."""
    retained = {sha256(data).hexdigest(): data for data in reports}
    scopes = {r.code.access.scope_id: r.code.access for r in records}
    rows = db.execute(
        """
        SELECT x.scope_id, x.coverage, c.custodian, c.producer,
               c.maximum_false_acceptance, c.minimum_confidence,
               c.challenge_report, d.recovery_report, d.denial_report
        FROM rehearsal.requirement x
        LEFT JOIN rehearsal.calibration c USING (scope_id, coverage)
        LEFT JOIN rehearsal.unattended d USING (scope_id, request)
        WHERE x.request = %s
        """,
        (request.digest,),
    ).fetchall()
    for scope_id, coverage, custodian, producer, limit, confidence, *digests in rows:
        access = scopes[str(scope_id)]
        agents = {access.producer.login, access.reviewer.login}
        try:
            challenge, *drills = [(str(key), retained[str(key)]) for key in digests]
        except KeyError as error:
            raise PermissionError("Missing retained unattended report") from error
        calibration = Calibration.decode(challenge[1], challenge[0])
        if (
            not calibration.report.within_limit
            or calibration.report.plan.scope.coverage != coverage
            or (calibration.custodian, calibration.producer) != (custodian, producer)
            or calibration.producer != access.producer.login
            or calibration.custodian in agents
        ):
            raise PermissionError("Failed or mismatched calibration report")
        plan = calibration.report.plan
        if (
            not isinstance(limit, Decimal)
            or not isinstance(confidence, Decimal)
            or plan.maximum_false_acceptance > Fraction(limit)
            or plan.confidence < Fraction(confidence)
        ):
            raise PermissionError("Calibration is looser than the approved limits")
        for kind, (digest, data) in zip(DrillKind, drills, strict=True):
            drill = Drill.decode(data, digest)
            if (
                not drill.passed
                or drill.kind is not kind
                or drill.scope_id != scope_id
                or drill.policy_version != access.policy_version
                or drill.operator in agents
            ):
                raise PermissionError(f"Failed or mismatched {kind} report")


def _published(db: Database, request: Request) -> bool:
    from prima_cell_kg.snapshot import load_snapshot

    db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
    db.execute("SET LOCAL row_security = off")
    verify_revision(db, "protected", AUTHORITY_REVISION)
    if db.execute("SELECT session_user = current_user").fetchone() != (True,):
        raise PermissionError("Dedicated publisher login required")
    db.execute("SELECT rehearsal.begin_change()")
    row = db.execute(
        "SELECT snapshot_id FROM rehearsal.history WHERE request = %s AND generation = %s",
        (request.digest, request.expected_generation + 1),
    ).fetchone()
    if row is None:
        return False
    # Only telemetry needs this read. It cannot fail a completed request.
    with suppress(Exception), db.transaction():
        _observe(request, load_snapshot(db, str(row[0])))
    return True


@measured(Stage.PROMOTION)
def promote(
    db: Database,
    request: Request,
    *,
    directory: Path,
    target: Database,
    validation: Validation,
    records: tuple[Reviews, ...],
    reports: tuple[bytes, ...] = (),
) -> int:
    """Publish once or return the original generation for a completed request.

    A successful replay says nothing about current availability. An interrupted
    restore can leave a private scratch database. Retry with a fresh empty one.
    An automatic request also needs the retained calibration and drill reports.
    """
    # Keep request construction independent of the restore stack.
    from prima_cell_kg.export import restore_release, verify_projection

    if (
        db.info.transaction_status != TransactionStatus.IDLE
        or type(request) is not Request
    ):
        raise ValueError("Expected idle publisher and exact request")
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        db.execute("SELECT pg_catalog.pg_advisory_xact_lock_shared(735856, 1)")
        if _published(db, request):
            return request.expected_generation + 1
        if validation.request != request:
            raise ValueError("Report belongs to another request")
        verify_revision(db, "working")
        _authorize(db, validation, records)
        if request.automatic:
            # The locks from the first call hold these records until commit.
            _check_unattended(db, request, records, reports)
        release = restore_release(target, directory, request.manifest_sha256)
        with target.transaction():
            target.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            target.execute("SET LOCAL row_security = off")
            target.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
            verify_projection(db, target, release)
        _authorize(db, validation, records, restored=release)
        return request.expected_generation + 1
