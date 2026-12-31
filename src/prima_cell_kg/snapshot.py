"""Private, synthetic default snapshots for scoring and export.

Use a trusted working connection with full visibility. Never treat a reservation
or a frozen membership as reader access, current rights or publication approval.
"""

import json
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256

from psycopg import sql
from psycopg.pq import TransactionStatus
from psycopg.rows import class_row

from prima_cell_kg.admission import cutoff
from prima_cell_kg.lineage import trace_artifacts
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import Database, verify_revision


def default_policy(audience: str) -> bytes:
    """Canonical bytes for this builder's sole policy. Use their SHA-256 as the key."""
    if not isinstance(audience, str) or not audience or audience != audience.strip():
        raise ValueError("Invalid snapshot audience")
    policy = {
        "version": "default-v1",
        "audience": audience,
        "purpose": "exploration",
        "access_tier": "public_sources",
        "operations": ["adaptation", "commercial", "export", "retention", "storage"],
        "exclude_descendants": True,
        "unknown_lineage": "exclude",
        "recompute_consensus": True,
    }
    return json.dumps(policy, sort_keys=True, separators=(",", ":")).encode("utf-8")


@dataclass(frozen=True)
class Snapshot:
    snapshot_id: str
    release_id: str
    source_cutoff: int
    working_revision: str
    scoring_version: str
    policy_sha256: str
    audience: str
    purpose: str
    access_tier: str
    membership_sha256: str
    evidence_ids: frozenset[str]


def _digest(ids: frozenset[str]) -> str:
    # Admission version IDs are fixed-width lowercase SHA-256 strings.
    return sha256("".join(sorted(ids)).encode("ascii")).hexdigest()


def load_snapshot(db: Database, snapshot_id: str) -> Snapshot:
    """Load immutable builder inputs by exact name, including an empty population."""
    verify_revision(db, "working")
    row = db.execute(
        """
        SELECT s.release_id, r.source_cutoff, r.working_revision, r.scoring_version,
               s.policy_sha256, s.audience, s.purpose, s.access_tier, s.membership_sha256,
               ARRAY(SELECT m.evidence_id::text FROM kg.snapshot_membership m
                     WHERE m.snapshot_id = s.snapshot_id)
        FROM kg.snapshot s JOIN kg.release r USING (release_id)
        WHERE s.snapshot_id = %s
        """,
        (snapshot_id,),
    ).fetchone()
    if row is None:
        raise LookupError("Unknown working snapshot")
    release, at, schema, scoring, policy, audience, purpose, tier, digest, ids = row
    if not isinstance(ids, list) or type(at) is not int:
        raise ValueError("Invalid snapshot types")
    if sha256(default_policy(str(audience))).hexdigest() != policy:
        raise ValueError("Invalid snapshot policy")
    members = frozenset(str(item) for item in ids)
    if _digest(members) != digest:
        raise ValueError("Incomplete or corrupt membership")
    return Snapshot(
        snapshot_id,
        str(release),
        at,
        str(schema),
        str(scoring),
        str(policy),
        str(audience),
        str(purpose),
        str(tier),
        str(digest),
        members,
    )


def require_membership(
    db: Database,
    snapshot_id: str,
    evidence_ids: Iterable[str],
    *,
    exact: bool = False,
) -> Snapshot:
    """Check proposed inputs against the database. Require equality for export."""
    frozen = load_snapshot(db, snapshot_id)
    values = tuple(evidence_ids)
    selected = frozenset(values)
    if len(selected) != len(values) or not selected <= frozen.evidence_ids:
        raise ValueError("Duplicate or out-of-snapshot input")
    if exact and selected != frozen.evidence_ids:
        raise ValueError("Incomplete snapshot export")
    return frozen


@dataclass(frozen=True)
class _Report:
    evidence_id: str
    policy_sha256: str
    rules_sha256: str
    artifact_id: str
    reporting_id: str
    independence: str
    experiment_ids: list[str]
    cited: list[str] | None


def _reports(db: Database, at: int, audience: str) -> list[_Report]:
    # The admission change and batch pin the mapping, code and evidence reviews.
    # A citation has to clear every linked experiment in the reviewed source.
    # An empty citation is unresolved. NULL means a direct report.
    with db.cursor(row_factory=class_row(_Report)) as cursor:
        cursor.execute(
            """
            SELECT e.stable_id AS evidence_id, b.policy_sha256, b.rules_sha256,
                   a.stable_id AS artifact_id, e.reporting_id,
                   e.independence, e.experiment_ids,
                   CASE WHEN e.independence = 'publication_only' THEN ARRAY(
                       SELECT x.stable_id::text FROM kg.experiment_publication p
                       JOIN kg.experiment x ON x.id = p.experiment_id
                       WHERE p.publication_id = e.publication_id
                   ) END AS cited
            FROM kg.admitted_at(%s) e
            JOIN kg.admission_change c ON c.version_sha256 = e.stable_id
            JOIN kg.admission_batch b ON b.id = c.batch_id
            JOIN kg.artifact a ON a.id = e.artifact_id
            WHERE b.audience = %s AND (
                (e.independence IN ('traceable','unknown') AND e.publication_id IS NULL)
                OR e.independence = 'publication_only'
            )
            """,
            (at, audience),
        )
        return cursor.fetchall()


type _Pin = tuple[str, int, int]


type _Row = tuple[str, str, int, int]
type Pins = frozenset[_Row]


@dataclass(frozen=True)
class _Population:
    origins: Pins
    reporting: Pins
    assessed: frozenset[_Pin]
    candidates: frozenset[str]

    @property
    def ids(self) -> frozenset[str]:
        return frozenset(row[0] for row in self.origins)


def _clearance(
    db: Database, root: Artifact, use: Use, assessed: set[_Pin], *, observation: bool
) -> set[_Pin]:
    assessment = assess_rights(db, root, use)
    # Include denied sources and inherited terms. Missing decisions cannot
    # become eligible through the passage of time alone.
    assessed.update(
        (item.artifact.artifact_id, item.terms_version, item.decision_version)
        for item in assessment.findings
        if item.terms_version is not None and item.decision_version is not None
    )
    if not assessment.allowed:
        return set()
    if observation:
        pins = trace_artifacts(db, root.artifact_id)
        if pins != tuple(item.artifact for item in assessment.findings):
            raise ValueError("Inconsistent source and artifact lineage")
    result = set()
    for item in assessment.findings:
        if item.terms_version is None or item.decision_version is None:
            raise ValueError("Missing rights versions")
        result.add(
            (item.artifact.artifact_id, item.terms_version, item.decision_version)
        )
    return result


def _population(
    db: Database,
    at: int,
    audience: str,
    policy_sha256: str,
    only: frozenset[str] | None = None,
) -> _Population:
    use = Use(
        audience,
        frozenset({Operation.RETENTION, Operation.ADAPTATION, Operation.EXPORT}),
    )
    reports = [
        r for r in _reports(db, at, audience) if only is None or r.evidence_id in only
    ]
    assessed: set[_Pin] = set()
    observations = {r.artifact_id for r in reports}
    roots = observations | {r.reporting_id for r in reports}
    with db.cursor(row_factory=class_row(Artifact)) as cursor:
        cursor.execute(
            """SELECT artifact_id, release_version, file_sha256
               FROM public.source_release WHERE artifact_id = ANY(%s)""",
            (sorted(roots),),
        )
        cleared = {
            p.artifact_id: _clearance(
                db, p, use, assessed, observation=p.artifact_id in observations
            )
            for p in cursor.fetchall()
        }
    all_inputs = {name for closure in cleared.values() for name, _, _ in closure}
    blocked = {
        (str(name), policy)
        for name, policy in db.execute(
            """
            SELECT a.stable_id, x.policy_sha256 FROM kg.artifact a
            JOIN kg.artifact_exclusion x ON x.artifact_id = a.id
            WHERE a.stable_id = ANY(%s)
            UNION ALL
            SELECT a.stable_id, NULL FROM kg.artifact a
            JOIN kg.artifact_supersession s ON s.previous_id = a.id
            WHERE a.stable_id = ANY(%s)
            """,
            (sorted(all_inputs), sorted(all_inputs)),
        )
    }
    experiments: dict[str, set[str]] = {}
    for source, experiment in db.execute(
        """SELECT a.stable_id, x.stable_id FROM kg.artifact a
           JOIN kg.artifact_experiment ae ON ae.artifact_id = a.id
           JOIN kg.experiment x ON x.id = ae.experiment_id
           WHERE a.stable_id = ANY(%s)""",
        (sorted(all_inputs),),
    ):
        if not isinstance(experiment, str):
            raise TypeError("Invalid experiment key")
        experiments.setdefault(str(source), set()).add(experiment)
    origins: set[_Row] = set()
    reporting: set[_Row] = set()
    for report in reports:
        pins = cleared.get(report.artifact_id)
        reporters = cleared.get(report.reporting_id)
        if not pins or not reporters:
            continue
        covered = {exp for name, _, _ in pins for exp in experiments.get(name, set())}
        if report.independence == "traceable":
            # Selection determines votes, never a smaller rights closure.
            if not report.experiment_ids or not covered.issuperset(
                report.experiment_ids
            ):
                raise ValueError("Invalid traceable experiment selection")
        elif report.independence == "publication_only" and (
            not report.cited or not covered.issuperset(report.cited)
        ):
            continue
        # Unknown independence is authorized coverage without a voting unit.
        # It never waives either complete, eligible source closure.
        if not any(
            (name, policy) in blocked
            for name, _, _ in pins | reporters
            for policy in (
                None,
                policy_sha256,
                report.policy_sha256,
                report.rules_sha256,
            )
        ):
            origins.update((report.evidence_id, *pin) for pin in pins)
            reporting.update((report.evidence_id, *pin) for pin in reporters)
    return _Population(
        frozenset(origins),
        frozenset(reporting),
        frozenset(assessed),
        frozenset(r.evidence_id for r in reports),
    )


def _publications(db: Database, origins: Pins) -> list[tuple[object, ...]]:
    return db.execute(
        """SELECT DISTINCT p.experiment_id, p.publication_id
           FROM kg.experiment_publication p JOIN kg.artifact_experiment ae USING (experiment_id)
           JOIN kg.artifact a ON a.id = ae.artifact_id
           WHERE a.stable_id = ANY(%s)""",
        (sorted({row[1] for row in origins}),),
    ).fetchall()


def _write_pins(db: Database, table: str, snapshot_id: str, pins: Pins) -> None:
    db.execute(
        sql.SQL("""INSERT INTO {}
                   SELECT %s, * FROM unnest(%s::text[], %s::text[], %s::integer[], %s::integer[])""").format(
            sql.Identifier("kg", table)
        ),
        (snapshot_id, *([row[i] for row in pins] for i in range(4))),
    )


def freeze_default(
    db: Database,
    *,
    release_id: str,
    snapshot_id: str,
    audience: str,
    policy_sha256: str,
    scoring_version: str,
) -> Snapshot:
    """Atomically reserve fresh names and freeze the public-source exploration set."""
    if sha256(default_policy(audience)).hexdigest() != policy_sha256:
        raise ValueError("Policy digest does not match the audience and default rules")
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("Freeze needs an idle working connection")
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        db.execute("SET LOCAL row_security = off")
        db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
        db.execute("SET LOCAL statement_timeout = '30s'")
        revision = verify_revision(db, "working")
        at = cutoff(db)
        db.execute(
            """INSERT INTO kg.release
               (release_id, source_cutoff, working_revision, scoring_version)
               VALUES (%s, %s, %s, %s)""",
            (release_id, at, revision, scoring_version),
        )
        members = _population(db, at, audience, policy_sha256)
        ids = members.ids
        publications = _publications(db, members.origins)
        db.execute(
            """INSERT INTO kg.snapshot
               (snapshot_id, release_id, audience, policy_sha256, membership_sha256,
                member_count, origin_count, reporting_count, publication_count)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (
                snapshot_id,
                release_id,
                audience,
                policy_sha256,
                _digest(ids),
                len(ids),
                len(members.origins),
                len(members.reporting),
                len(publications),
            ),
        )
        db.execute(
            """INSERT INTO kg.snapshot_membership
               SELECT %s, c.evidence_id, b.rules_sha256
               FROM kg.admission_change c JOIN kg.admission_batch b ON b.id = c.batch_id
               WHERE c.version_sha256 = ANY(%s)""",
            (snapshot_id, sorted(ids)),
        )
        # Keep these totals with the owner. No export or reader may see them.
        db.execute(
            """INSERT INTO kg.snapshot_exclusion
               SELECT %s, assertion_id, count(*) FROM kg.evidence
               WHERE stable_id = ANY(%s) GROUP BY assertion_id""",
            (snapshot_id, sorted(members.candidates - ids)),
        )
        _write_pins(db, "snapshot_origin", snapshot_id, members.origins)
        _write_pins(db, "snapshot_reporting", snapshot_id, members.reporting)
        db.execute(
            """INSERT INTO kg.snapshot_publication
               SELECT %s, * FROM unnest(%s::bigint[], %s::bigint[])""",
            (snapshot_id, [p[0] for p in publications], [p[1] for p in publications]),
        )
        _check_interval(db, members.assessed)
        return load_snapshot(db, snapshot_id)


def _check_interval(db: Database, assessed: frozenset[_Pin]) -> None:
    # Each rights call uses statement time. Reject any transition in the
    # interval, including on excluded inputs, so all assessments also hold
    # at transaction start. Keep one stable iteration order for the arrays.
    crossed = db.execute(
        """
        SELECT FROM unnest(%s::text[], %s::integer[], %s::integer[])
            AS pins(artifact_id, terms_version, decision_version)
        JOIN public.source_release s USING (artifact_id)
        JOIN public.terms_observation t USING (artifact_id, terms_version)
        JOIN public.license_decision d USING (artifact_id, terms_version, decision_version)
        CROSS JOIN LATERAL unnest(ARRAY[s.file_retrieved_at, t.terms_retrieved_at,
                                       d.effective_at, d.expires_at]) AS boundary(at_time)
        WHERE at_time > transaction_timestamp() AND at_time <= statement_timestamp()
        LIMIT 1
        """,
        tuple([row[i] for row in assessed] for i in range(3)),
    ).fetchone()
    if crossed is not None:
        raise PermissionError("Rights boundary crossed during assessment")


def verify_lineage(db: Database, snapshot_id: str) -> tuple[Pins, Pins]:
    """Recheck frozen sources in a fresh consistent transaction before export.

    Return evidence ID, artifact ID, terms version and decision version. Current
    authority, review verdicts and promotion remain separate publisher checks.
    """
    if db.info.transaction_status != TransactionStatus.INTRANS or db.execute(
        "SHOW row_security"
    ).fetchone() != ("off",):
        raise RuntimeError("Use an explicit transaction with row_security off")
    if db.execute("SHOW statement_timeout").fetchone() == ("0",):
        db.execute("SET LOCAL statement_timeout = '30s'")
    isolation = db.execute("SHOW transaction_isolation").fetchone()
    if isolation == ("read committed",):
        db.execute("SELECT kg.lock_snapshot_inputs()")
    elif isolation not in (("repeatable read",), ("serializable",)):
        raise RuntimeError("Unsupported snapshot isolation")
    frozen = load_snapshot(db, snapshot_id)
    successor = db.execute(
        """SELECT FROM kg.snapshot_membership m
           JOIN kg.admission_change c ON c.previous_sha256 = m.evidence_id
           WHERE m.snapshot_id = %s LIMIT 1""",
        (snapshot_id,),
    ).fetchone()
    if successor is not None:
        raise PermissionError("Frozen evidence corrected or withdrawn")
    members = _population(
        db,
        frozen.source_cutoff,
        frozen.audience,
        frozen.policy_sha256,
        frozen.evidence_ids,
    )
    if members.ids != frozen.evidence_ids:
        raise PermissionError("Changed rights, exclusions or source lineage")
    for table, pins in (
        ("snapshot_origin", members.origins),
        ("snapshot_reporting", members.reporting),
    ):
        stored = db.execute(
            sql.SQL("""SELECT evidence_id, artifact_id, terms_version, decision_version
                       FROM {} WHERE snapshot_id = %s""").format(
                sql.Identifier("kg", table)
            ),
            (snapshot_id,),
        )
        if pins != frozenset(stored):
            raise PermissionError("Changed rights, exclusions or source lineage")
    _check_interval(db, members.assessed)
    return members.origins, members.reporting


def verify_origins(db: Database, snapshot_id: str) -> Pins:
    """Check both lineages and return only the observation pins."""
    return verify_lineage(db, snapshot_id)[0]


def verify_reporting(db: Database, snapshot_id: str) -> Pins:
    """Check both lineages and return only the reporting pins."""
    return verify_lineage(db, snapshot_id)[1]
