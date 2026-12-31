"""Transactional admission of synthetic, normalized associations.

This offline integration requires both independently migrated tracks in one
disposable PostgreSQL database. The working migration alone installs no
protected objects. In development the trusted job uses a dedicated login in
the private database. The working owner can invoke the protected lock
function and cannot change the protected records. Keep all readers separate.

Use a dedicated trusted writer with full ledger visibility and an idle connection.
Only this service may insert admission records. Producers supply staged bytes and
cannot write working tables, approve scopes or record verdicts. The service loads
the current run, adapter, source bytes and retained reviews independently.

Call project_batch before review on an idle connection. A failed projection
records stage 'projection' with no review digest. Admission failures record
stage 'admission'. Only the staged digest and bounded diagnostics are retained.
Limit a delta to 10,000 rows and 100,000 expanded sample rows before review.
Each nontraceable report contributes one expanded row.
Use review_strength on the independently reconstructed Observation, including
resolved experiment IDs. Access pins reporting rights. Batch.mapping_version
pins the origin rights digest and the applicable cross-scope review digests.
Batch.mapping_sha256 identifies the mappings alone. Exclude both Access.policy_version and the standing
Adapter.rules_sha256 across all scopes authorized under those rules. Set that
digest to rules_digest(). Projection and admission refuse any other value, so
changed rules need a separate approval.

Submit the same Inputs to admit after review. Keep retry histories in their
original scopes. For a ledger with other model scopes, retrieve every negative
evidence review and its matching adapter into Inputs.other_denials. Admission
checks these records against the locked protected ledger. Link denials for the
same reporting resource in manifest.notes.reviews and correct every dispute.
Without retained records even an unrelated opaque denial requires a hold.
Code verdicts use distinct routeless rules scopes and their own retry policy.

A null report withdraws a specific record and previous version. Use
withdrawal_strength with the independently verified predecessor locator.
For corrections, wrap the new caveats with correction_caveats using the old
record, version, locator and assertion. A change of locator, assertion or artifact
requires a trusted registrar to bind kg.replacement_record and authorize the
exact version in kg.replacement_target before projection. A renumbered report
with changed content still requires independent reconstruction.
Inputs are deltas. Omitting a record leaves its last version in force.
Use one reporting release (source and source_bytes) and one pinned observation
artifact (origin) per batch. Pre-register their joint assertion links and locators.
The review sees the reporting release. Origin bytes stay outside this interface.
A publication_only observation references a publication stable ID and requires
every linked experiment in the authorized observation ancestry.
It contributes coverage only. A traceable observation uses a null publication
and selects the contributing experiment IDs in sorted order. Only an artifact
with one ancestral experiment permits implicit selection. Quality and sample
size belong to the immutable observation. Apply the quality rule when scoring.

For candidate freeze, capture cutoff(connection) and read kg.admitted_at(cutoff)
within a consistent snapshot. It returns kg.evidence rows with stable_id equal
to the immutable version digest. kg.admission_change joins versions to source
record IDs, predecessor versions and batch receipts, including withdrawals.
kg.changed_assertion lists both sides of corrections. Filter the population
again by current rights, scope and exclusions on both the reporting release
and the observation ancestry before grouping or publication.
"""

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from psycopg import IntegrityError
from psycopg.pq import TransactionStatus
from psycopg.rows import class_row

from prima_cell_kg.adapter_validation import Adapter, CodeReview, verify_adapter
from prima_cell_kg.checkpoint import Manifest
from prima_cell_kg.evidence import RULE, Stance, load_reports
from prima_cell_kg.evidence_review import (
    Access,
    Batch,
    Claim,
    Database,
    Readers,
    Review,
    Row,
    _require_correction,
)
from prima_cell_kg.lineage import trace_artifacts
from prima_cell_kg.rights import Artifact, Finding, Operation, Use, assess_rights
from prima_cell_kg.schema import head_revision, verify_revision

# Admission and every package module it imports. The revision heads below pin
# the database constraints because committed migrations never change.
_PACKAGE = Path(__file__).parent
_RULES = (
    "adapter_validation",
    "admission",
    "checkpoint",
    "evidence",
    "evidence_review",
    "images",
    "lineage",
    "rights",
    "schema",
)


def _package_rules() -> str:
    files = [
        (name, sha256((_PACKAGE / f"{name}.py").read_bytes()).hexdigest())
        for name in _RULES
    ]
    heads = head_revision("working"), head_revision("protected")
    return _digest("admission-rules-v1", files, heads)


def rules_digest() -> str:
    """Identify the admission rules in force. The approver pins this value."""
    return _IN_FORCE


@dataclass(frozen=True)
class Observation:
    source_form: str
    study_design: str
    method: str
    epistemic_status: str
    quality_rule: str
    quality_assessment: str
    sample_size: int | None
    experiment_ids: tuple[str, ...]
    readout: str
    conditions: str
    independence: str
    publication: str | None
    stance: Stance
    ci_low: Decimal | None
    ci_high: Decimal | None
    margin_low: Decimal | None
    margin_high: Decimal | None
    technical: str | None = None


def review_strength(report: Observation) -> str:
    """Encode all report fields for blind comparison, including exact bounds."""

    def fixed(value: Decimal) -> str:
        # Keep exact fixed point independent of the ambient decimal context.
        text = format(value, "f") if value else "0"
        return text.rstrip("0").rstrip(".") if "." in text else text

    fields = asdict(report)
    if report.technical is None:
        del fields["technical"]  # Keep the digests of earlier reports.
    return json.dumps(fields, sort_keys=True, separators=(",", ":"), default=fixed)


def correction_caveats(
    caveats: str, record: str, previous: str, locator: str, assertion: str
) -> str:
    """Bind the corrected claim to its independently resolved predecessor."""
    return json.dumps(
        ["correction", record, previous, locator, assertion, caveats],
        separators=(",", ":"),
    )


def withdrawal_strength(record: str, previous: str, locator: str) -> str:
    """Identify the prior record, version and original source locator."""
    return json.dumps(["withdrawal", record, previous, locator], separators=(",", ":"))


@dataclass(frozen=True)
class Change:
    record: str
    previous: str | None
    assertion: str
    locator: str
    report: Observation | None


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate field")
    return result


def _fields(value: object, *keys: str) -> dict[str, object]:
    if type(value) is not dict or value.keys() != set(keys):
        raise ValueError("Unexpected or missing fields")
    return value


def _label(value: object) -> str:
    if type(value) is not str or not re.fullmatch(
        r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}", value
    ):
        raise ValueError("Expected a bounded identifier")
    return value


def _choice(value: object, *allowed: str) -> str:
    if type(value) is not str or value not in allowed:
        raise ValueError("Unknown observation category")
    return value


def _number(value: object) -> Decimal:
    # Fixed-point decimal strings avoid rounding a wide interval into a null.
    if type(value) is not str or not re.fullmatch(
        r"-?(0|[1-9][0-9]{0,11})(\.[0-9]{1,12})?", value
    ):
        raise ValueError("Expected a bounded decimal")
    return Decimal(value)


def _observation(value: object) -> Observation:
    # Omit the technical key when the source describes no technical record.
    linked = type(value) is dict and "technical" in value
    fields = _fields(
        value,
        "source_form",
        "study_design",
        "method",
        "epistemic_status",
        "quality_rule",
        "quality_assessment",
        "sample_size",
        "experiment_ids",
        "readout",
        "conditions",
        "stance",
        "precision",
        "independence",
        "publication",
        *(["technical"] if linked else []),
    )
    independence = _choice(
        fields["independence"], "traceable", "publication_only", "unknown"
    )
    selected = fields["experiment_ids"]
    if type(selected) is not list or len(selected) > 1000:
        raise ValueError("Expected an experiment ID array")
    experiments = tuple(_label(value) for value in selected)
    if experiments != tuple(sorted(set(experiments))) or (
        experiments and independence != "traceable"
    ):
        raise ValueError("Invalid experiment selection")
    size = fields["sample_size"]
    if size is not None and (type(size) is not int or not 1 <= size <= 2147483647):
        raise ValueError("Invalid sample size")
    publication = fields["publication"]
    if (independence == "publication_only") != (publication is not None):
        raise ValueError("Expected a publication exactly for citation-only coverage")
    status = _choice(fields["epistemic_status"], "observed", "inferred", "hypothesis")
    # Stance on the report's own proposition. Opposition is query-relative.
    stance = Stance(
        _choice(fields["stance"], "support", "qualified_null", "inconclusive")
    )
    if status == "hypothesis" and stance != Stance.INCONCLUSIVE:
        raise ValueError("A hypothesis cannot vote")
    low = high = left = right = None
    if fields["precision"] is not None:
        stats = _fields(
            fields["precision"], "ci_low", "ci_high", "margin_low", "margin_high"
        )
        low, high = _number(stats["ci_low"]), _number(stats["ci_high"])
        left, right = _number(stats["margin_low"]), _number(stats["margin_high"])
        if low > high or not left < 0 < right:
            raise ValueError("Invalid precision bounds")
    if stance == Stance.NULL and not (
        low is not None
        and high is not None
        and left is not None
        and right is not None
        and left <= low <= high <= right
    ):
        raise ValueError("Unqualified null")
    return Observation(
        _choice(fields["source_form"], "curated", "study", "analysis"),
        _choice(
            fields["study_design"], "observational", "interventional", "unreported"
        ),
        _choice(fields["method"], "direct", "inference", "interpretation"),
        status,
        _label(fields["quality_rule"]),
        _choice(fields["quality_assessment"], "pass", "fail", "unavailable"),
        size,
        experiments,
        _label(fields["readout"]),
        _label(fields["conditions"]),
        independence,
        _label(publication) if publication is not None else None,
        stance,
        low,
        high,
        left,
        right,
        _label(fields["technical"]) if linked else None,
    )


def parse_changes(payload: bytes) -> tuple[Change, ...]:
    """Decode a versioned JSON delta. Reject the entire input on any bad row."""
    if type(payload) is not bytes:
        raise ValueError("Expected staged bytes")
    try:
        raw = json.loads(payload.decode("utf-8"), object_pairs_hook=_object)
    except RecursionError as exc:
        raise ValueError("Excessive nesting") from exc
    root = _fields(raw, "schema", "rows")
    rows = root["rows"]
    if root["schema"] != "association-v1" or type(rows) is not list or not rows:
        raise ValueError("Unknown schema or empty batch")
    if len(rows) > 10_000:
        raise ValueError("Too many changes")
    result: list[Change] = []
    for item in rows:
        row = _fields(item, "record", "previous", "assertion", "locator", "report")
        record = _label(row["record"])
        if result and result[-1].record >= record:
            raise ValueError("Expected unique records in ID order")
        previous = row["previous"]
        if previous is not None and (
            type(previous) is not str or not re.fullmatch("[0-9a-f]{64}", previous)
        ):
            raise ValueError("Invalid predecessor")
        report = None if row["report"] is None else _observation(row["report"])
        if report is None and previous is None:
            raise ValueError("Withdrawal requires a predecessor")
        result.append(
            Change(
                record,
                previous,
                _label(row["assertion"]),
                _label(row["locator"]),
                report,
            )
        )
    return tuple(result)


@dataclass(frozen=True)
class Inputs:
    """Trusted pins and current bytes, independently retrieved for each attempt."""

    access: Access
    source: Artifact
    source_bytes: bytes = field(repr=False)
    staged: bytes = field(repr=False)
    adapter: Adapter
    origin: Artifact
    previous_reviews: tuple[Review, ...] = ()
    previous_adapters: tuple[Adapter, ...] = ()
    other_denials: tuple[tuple[Review, Adapter], ...] = ()


def _digest(*parts: object) -> str:
    raw = json.dumps(parts, sort_keys=True, separators=(",", ":"), default=str)
    return sha256(raw.encode()).hexdigest()


# Read once at import. A later in-place upgrade cannot give this process, which
# still runs the earlier code, the digest of the new rules.
_IN_FORCE = _package_rules()


@dataclass(frozen=True)
class _Identity:
    record: str
    resource: str
    artifact_id: int
    assertion_id: int
    source: str
    target: str
    predicate: str
    sign: int | None
    sign_rule: str
    scope: str
    missing: bool
    design: str
    qualifiers: str
    mechanism: str | None
    source_state: str | None
    target_state: str | None
    sequence_ref: str | None
    residue: str | None
    site: int | None
    after_state: str | None
    publication_id: int | None
    technical_id: int | None
    confounded: bool | None
    experiments: list[str]
    prior_locator: str | None
    prior_assertion: str | None
    prior_content: str | None


@dataclass(frozen=True)
class _Entry:
    change: Change
    identity: _Identity
    content: str
    version: str

    def review_row(self, *, disputed: bool) -> Row:
        row, key = self.change, self.identity
        report = row.report
        if report is None:
            if key.prior_locator is None or row.previous is None:
                raise ValueError("Unregistered withdrawal target")
            caveats = "withdrawal"
            strength = withdrawal_strength(row.record, row.previous, key.prior_locator)
        else:
            if (
                key.design in ("observational", "interventional")
                and key.design != report.study_design
            ):
                raise ValueError("Inconsistent study design")
            caveats = f"{report.readout}/{report.conditions}"
            if report.publication is not None:
                if key.publication_id is None or not key.experiments:
                    raise ValueError("Unknown or unlinked publication")
                caveats += f"/{report.independence}/{report.publication}"
            if report.technical is not None:
                if key.technical_id is None:
                    raise ValueError("Unknown or out-of-scope technical record")
                state = {True: "confounded", False: "unconfounded", None: "unassessed"}
                caveats += f"/technical/{report.technical}/{state[key.confounded]}"
            strength = review_strength(report)
            if row.previous is not None:
                if key.prior_locator is None or key.prior_assertion is None:
                    raise ValueError(
                        "Stale predecessor or unregistered correction target"
                    )
                caveats = correction_caveats(
                    caveats,
                    row.record,
                    row.previous,
                    key.prior_locator,
                    key.prior_assertion,
                )
        claim = Claim(
            key.source,
            key.target,
            key.predicate,
            key.sign,
            key.scope,
            row.locator,
            caveats,
            strength,
            key.mechanism,
            key.source_state,
            key.target_state,
            key.sequence_ref,
            key.residue,
            key.site,
            key.after_state,
        )
        return Row(
            row.record,
            row.locator,
            claim,
            key.sign_rule,
            "changed" if row.previous else "new",
            # Only canonical assertions with resolved endpoints reach this path.
            ambiguous=False,
            missing_context=key.missing,
            exception=disputed
            or row.previous is not None
            or (key.prior_content is not None and key.prior_content != self.content),
            interpreted=report is not None and report.method == "interpretation",
        )


def _check_expansion(rows: int) -> None:
    if rows > 100_000:
        raise ValueError("Too many expanded sample rows")


def _project(db: Database, inputs: Inputs) -> tuple[Batch, list[_Entry]]:
    # The caller supplies the approved digest. Never admit under other rules.
    if inputs.adapter.rules_sha256 != rules_digest():
        raise PermissionError("Admission rules differ from the approved digest")
    changes = parse_changes(inputs.staged)
    if sha256(inputs.source_bytes).hexdigest() != inputs.source.file_sha256:
        raise ValueError("Changed source bytes")
    # Resolve each exact assertion, scope and locator from immutable graph
    # identities. Never accept a caller's projection, risk flags or sample.
    with db.cursor(row_factory=class_row(_Identity)) as cursor:
        cursor.execute(
            """
            SELECT i.record, s.resource, f.id AS artifact_id, a.id AS assertion_id,
                   x.stable_id AS source, y.stable_id AS target,
                   a.predicate, a.sign, a.sign_rule, a.scope_id AS scope,
                   kg.match_context(c.stable_id,c.stable_id) <> 'exact' AS missing,
                   c.design::text AS design,
                   jsonb_build_array(encode(c.digest, 'hex'), x.kind, x.taxon,
                     y.kind, y.taxon, a.mechanism, a.source_state, a.target_state,
                     a.sequence_ref, a.residue, a.site, a.after_state)::text AS qualifiers,
                   a.mechanism, a.source_state, a.target_state,
                   a.sequence_ref, a.residue, a.site, a.after_state,
                   p.id AS publication_id, t.id AS technical_id,
                   t.confounded, prior.locator AS prior_locator,
                   old.stable_id AS prior_assertion,
                   -- Look strictly before this record's first version so that
                   -- later renumberings cannot change the review on replay.
                   (SELECT c.content_sha256 FROM kg.admission_change c
                    WHERE i.predecessor IS NULL AND c.resource = s.resource
                      AND c.assertion_id = a.id AND c.artifact_id = f.id
                      AND c.locator = i.locator AND c.evidence_id IS NOT NULL
                      AND NOT EXISTS (
                          SELECT FROM kg.admission_change first_change
                          WHERE first_change.resource = s.resource
                            AND first_change.record_id = i.record
                            AND first_change.batch_id <= c.batch_id
                      )
                    ORDER BY c.batch_id DESC LIMIT 1) AS prior_content,
                   ARRAY(SELECT e.stable_id::text FROM kg.experiment_publication ep
                         JOIN kg.experiment e ON e.id = ep.experiment_id
                         WHERE ep.publication_id = p.id
                         ORDER BY e.stable_id COLLATE "C") AS experiments
            FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::text[], %s::text[])
                WITH ORDINALITY
                AS i(record, assertion, locator, publication, technical, predecessor, pos)
            LEFT JOIN kg.publication p ON p.stable_id = i.publication
            JOIN kg.assertion a ON a.stable_id = i.assertion
            JOIN kg.entity x ON x.id = a.source_id
            JOIN kg.entity y ON y.id = a.target_id
            JOIN kg.context c ON c.stable_id = a.scope_id AND c.digest IS NOT NULL
            LEFT JOIN kg.technical_context t
              ON t.stable_id = i.technical AND t.context_id = c.id
            JOIN kg.assertion_artifact o ON o.assertion_id = a.id AND o.locator = i.locator
            JOIN kg.artifact f ON f.id = o.artifact_id
            JOIN public.source_release s ON s.artifact_id = o.reporting_id
            JOIN public.source_release origin ON origin.artifact_id = f.stable_id
            LEFT JOIN kg.admission_change prior ON prior.version_sha256 = i.predecessor
              AND prior.record_id = i.record AND prior.resource = s.resource
              AND ((prior.assertion_id = a.id AND prior.locator = i.locator AND prior.artifact_id = f.id
                    AND prior.reporting_id = s.artifact_id) OR EXISTS (
                  SELECT FROM kg.replacement_target t
                  WHERE t.previous_sha256 = prior.version_sha256
                    AND t.assertion_id = a.id AND t.artifact_id = f.id
                    AND t.locator = i.locator AND t.reporting_id = s.artifact_id
              ))
            LEFT JOIN kg.assertion old ON old.id = prior.assertion_id
            WHERE s.artifact_id = %s AND s.release_version = %s AND s.file_sha256 = %s
              AND origin.artifact_id = %s AND origin.release_version = %s
              AND origin.file_sha256 = %s
            ORDER BY i.pos
        """,
            (
                [r.record for r in changes],
                [r.assertion for r in changes],
                [r.locator for r in changes],
                [r.report.publication if r.report else None for r in changes],
                [r.report.technical if r.report else None for r in changes],
                [r.previous for r in changes],
                inputs.source.artifact_id,
                inputs.source.release_version,
                inputs.source.file_sha256,
                inputs.origin.artifact_id,
                inputs.origin.release_version,
                inputs.origin.file_sha256,
            ),
        )
        identities = cursor.fetchall()
    if len(identities) != len(changes):
        raise ValueError("Missing canonical assertion, context or lineage")
    # Resolve implicit selections before hashing. The exact staged bytes
    # and the canonical stored selection are both covered by the review.
    pins = trace_artifacts(db, inputs.origin.artifact_id)
    available = {}
    for experiment, count in db.execute(
        """
        SELECT DISTINCT e.stable_id, e.sample_count FROM kg.experiment e
        JOIN kg.artifact_experiment ae ON ae.experiment_id = e.id
        JOIN kg.artifact a ON a.id = ae.artifact_id
        WHERE a.stable_id = ANY(%s) LIMIT 1001
        """,
        ([pin.artifact_id for pin in pins],),
    ):
        if type(count) is not int:
            raise ValueError("Invalid sample count")
        available[str(experiment)] = count
    entries = []
    mappings = []
    expanded = 0
    for change, key in zip(changes, identities, strict=True):
        report = change.report
        if report and report.independence == "traceable":
            selected = report.experiment_ids
            if not selected and len(available) == 1:
                selected = tuple(available)
                change = replace(
                    change, report=replace(report, experiment_ids=selected)
                )
            if (
                not selected
                or len(available) > 1000
                or not set(selected) <= available.keys()
            ):
                raise ValueError("Select the contributing experiments")
            expanded += sum(available[name] for name in selected)
        elif report:
            expanded += 1
        _check_expansion(expanded)
        mapping = (
            change.assertion,
            key.source,
            key.target,
            key.predicate,
            key.sign,
            key.sign_rule,
            key.scope,
            key.qualifiers,
            key.experiments,
        )
        mappings.append((change.record, change.locator, mapping))
        content = _digest(
            "observation-v1",
            asdict(inputs.source),
            asdict(inputs.origin),
            mapping,
            change.locator,
            review_strength(change.report) if change.report else None,
        )
        version = _digest(
            "version-v1", key.resource, change.record, change.previous, content
        )
        entries.append(_Entry(change, key, content, version))
    # Access pins the reporting decisions. Bind the independent observation
    # rights chain to review as well, even when both versions remain allowed.
    origin = assess_rights(db, inputs.origin, _use(inputs.access))
    other = _related_denials(db, inputs, identities[0].resource)
    attempts = (*inputs.previous_reviews, *other)
    # A systematic failure requires a blind comparison of every proposed row,
    # even if a different scope would ordinarily sample only a subset. Individual
    # disputes follow both their record ID and locator through renames and edits.
    systematic = any(
        p.component != "sample" for prior in attempts for p in prior.inspection.problems
    )
    disputed_ids: set[str] = set()
    disputed_locations: set[str] = set()
    for prior in attempts:
        disputed = {p.row_id for p in prior.inspection.problems}
        disputed.update(c.row_id for c in prior.comparisons if c.differences)
        for row in prior.batch.rows:
            if row.row_id in disputed:
                disputed_locations.add(row.locator)
                disputed_ids.add(row.row_id)
    rows = tuple(
        entry.review_row(
            disputed=(
                systematic
                or entry.change.record in disputed_ids
                or entry.change.locator in disputed_locations
            )
        )
        for entry in entries
    )
    bindings = json.dumps(
        [
            "canonical-v1",
            _digest("origin-rights-v1", [asdict(item) for item in origin.findings]),
            sorted(prior.digest for prior in other),
        ],
        separators=(",", ":"),
    )
    batch = Batch(
        inputs.access,
        inputs.source,
        sha256(inputs.staged).hexdigest(),
        inputs.adapter.run.revision,
        inputs.adapter.digest,
        bindings,
        _digest("canonical-v1", mappings),
        _digest("delta-v1", [e.version for e in entries]),
        rows,
        tuple(r.digest for r in inputs.previous_reviews),
    )
    return batch, entries


def project_batch(db: Database, inputs: Inputs) -> Batch:
    """Construct the exact target for independent synthetic review."""
    with _attempt(db, inputs, None):
        verify_revision(db, "working")
        return _project(db, inputs)[0]


def cutoff(db: Database) -> int:
    """Return a committed high water mark for kg.admitted_at, or zero if empty."""
    with db.transaction():
        verify_revision(db, "working")
        row = db.execute(
            "SELECT coalesce(max(batch_id), 0) FROM kg.admission_change"
        ).fetchone()
    if row is None or type(row[0]) is not int:
        raise ValueError("Unavailable cutoff")
    return row[0]


def _use(access: Access) -> Use:
    return Use(access.audience, frozenset({Operation.RETENTION, Operation.ADAPTATION}))


def _eligible(
    db: Database, inputs: Inputs, entries: list[_Entry]
) -> tuple[Finding, ...]:
    use = _use(inputs.access)
    reporting = assess_rights(db, inputs.source, use)
    origin = assess_rights(db, inputs.origin, use)
    if not reporting.allowed or not origin.allowed:
        raise PermissionError("Insufficient admission rights")
    pins = trace_artifacts(db, inputs.origin.artifact_id)
    if pins != tuple(item.artifact for item in origin.findings):
        raise ValueError("Inconsistent lineage")
    # A paper can link several independent experiments. Never treat a
    # convenient subset of them as the citation's complete provenance.
    cited = {name for entry in entries for name in entry.identity.experiments}
    origins = [pin.artifact_id for pin in pins]
    if cited:
        covered = db.execute(
            """
            SELECT DISTINCT e.stable_id FROM kg.experiment e
            JOIN kg.artifact_experiment ae ON ae.experiment_id = e.id
            JOIN kg.artifact a ON a.id = ae.artifact_id
            WHERE e.stable_id = ANY(%s) AND a.stable_id = ANY(%s)
            """,
            (sorted(cited), origins),
        )
        if cited != {row[0] for row in covered}:
            raise PermissionError("Publication outside authorized lineage")
    if (
        db.execute(
            """
        SELECT 1 FROM kg.artifact f
        WHERE f.stable_id = ANY(%s) AND (
            EXISTS (SELECT FROM kg.artifact_supersession s WHERE s.previous_id = f.id)
            OR EXISTS (SELECT FROM kg.artifact_exclusion x
                       WHERE x.artifact_id = f.id AND x.policy_sha256 IN (%s,%s))
        )
    """,
            (
                origins + [item.artifact.artifact_id for item in reporting.findings],
                inputs.access.policy_version,
                inputs.adapter.rules_sha256,
            ),
        ).fetchone()
        is not None
    ):
        raise PermissionError("Excluded or superseded input")
    return reporting.findings + origin.findings


def _check_deadlines(
    db: Database, inputs: Inputs, findings: tuple[Finding, ...]
) -> None:
    # Writes to the relevant ledgers remain locked. Time still advances during
    # lineage resolution and history checks. Compare the earliest expiry to the
    # database clock only after resolving every applicable deadline.
    valid = db.execute(
        """
        WITH deadlines AS MATERIALIZED (
            SELECT expires_at FROM authority.scope
            WHERE scope_id IN (%s,%s) AND NOT held
            UNION ALL
            SELECT d.expires_at FROM unnest(%s::text[],%s::int[],%s::int[])
                AS pins(artifact_id,terms_version,decision_version)
            JOIN public.license_decision d USING (artifact_id,terms_version,decision_version)
        )
        SELECT count(*) = %s AND min(expires_at) > clock_timestamp() FROM deadlines
    """,
        (
            inputs.access.scope_id,
            inputs.adapter.rules_scope,
            [item.artifact.artifact_id for item in findings],
            [item.terms_version for item in findings],
            [item.decision_version for item in findings],
            len(findings) + 2,
        ),
    ).fetchone()
    if valid != (True,):
        raise PermissionError("Expired admission authorization")


def _related_denials(db: Database, inputs: Inputs, resource: str) -> tuple[Review, ...]:
    if not inputs.other_denials:
        return ()
    sources = {
        str(key): name
        for key, name in db.execute(
            "SELECT artifact_id, resource FROM public.source_release WHERE artifact_id = ANY(%s)",
            ([prior.batch.source.artifact_id for prior, _ in inputs.other_denials],),
        )
    }
    applicable = []
    for prior, _ in inputs.other_denials:
        key = prior.batch.source.artifact_id
        if key not in sources:
            raise PermissionError("Unresolved earlier reporting resource")
        if sources[key] == resource:
            applicable.append(prior)
    return tuple(applicable)


def _check_other_scopes(
    db: Database, inputs: Inputs, batch: Batch, manifest: Manifest, resource: str
) -> None:
    # The protected ledger stores digests, not locators or proposal text. Match
    # every negative before using retained records to decide which ones apply.
    required = set(
        db.execute(
            """
        SELECT v.scope_id, v.record_digest, v.subject, v.kind, v.decision
        FROM authority.verdict v JOIN authority.route r USING (scope_id)
        WHERE r.route = 'model' AND v.scope_id <> %s AND v.decision <> 'accept'
        """,
            (batch.access.scope_id,),
        )
    )
    retained: set[tuple[str, str, str, str, str]] = set()
    for prior, adapter in inputs.other_denials:
        if prior.batch.adapter_sha256 != adapter.digest:
            raise ValueError("Mismatched retained adapter")
        digest = prior.digest
        retained.update(
            (prior.batch.access.scope_id, digest, subject, kind, decision)
            for subject, kind, decision in prior.verdicts()
            if decision != "accept"
        )
    if retained != required:
        raise PermissionError("Incomplete cross-scope review history")

    for prior, adapter in inputs.other_denials:
        if any(p.component == "adapter" for p in prior.inspection.problems) and (
            inputs.adapter.executable_digest == adapter.executable_digest
        ):
            raise ValueError("Uncorrected adapter from another scope")
    for prior in _related_denials(db, inputs, resource):
        _require_correction(prior, batch)
        if prior.digest not in manifest.notes.reviews:
            raise PermissionError("Missing linked rejection from another scope")


def _changes(db: Database, entries: list[_Entry]) -> list[_Entry]:
    heads = {
        record: (version, content, assertion, evidence)
        for record, version, content, assertion, evidence in db.execute(
            """
            SELECT DISTINCT ON (record_id)
                record_id, version_sha256, content_sha256, assertion_id, evidence_id
            FROM kg.admission_change
            WHERE resource = %s AND record_id = ANY(%s)
            ORDER BY record_id, batch_id DESC
        """,
            (entries[0].identity.resource, [e.change.record for e in entries]),
        )
    }
    changed = []
    for entry in entries:
        item = entry.change
        version, content, assertion, evidence = heads.get(
            item.record, (None, None, None, None)
        )
        if version == entry.version:
            continue
        if version != item.previous:
            raise ValueError("Stale predecessor")
        if item.report is None and (
            not evidence or assertion != entry.identity.assertion_id
        ):
            raise ValueError("Invalid withdrawal")
        if entry.content != content:
            changed.append(entry)
    return changed


def _write(
    db: Database,
    key: _Identity,
    entries: list[_Entry],
    code: CodeReview,
    review: Review,
) -> None:
    batch = review.batch
    receipt = db.execute(
        """
        INSERT INTO kg.admission_batch
            (batch_sha256, staged_sha256, adapter_sha256, mapping_sha256, diff_sha256,
             code_review_sha256, evidence_review_sha256, policy_sha256, scope_id,
             run_id, audience, artifact_id, resource, reporting_id, rules_sha256)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id
    """,
        (
            batch.digest,
            batch.staged_sha256,
            batch.adapter_sha256,
            batch.mapping_sha256,
            batch.release_diff_sha256,
            code.digest,
            review.digest,
            batch.access.policy_version,
            batch.access.scope_id,
            code.adapter.run.run_id,
            batch.access.audience,
            key.artifact_id,
            key.resource,
            batch.source.artifact_id,
            code.adapter.rules_sha256,
        ),
    ).fetchone()
    assert receipt is not None
    if not entries:
        return  # Keep a replay receipt without advancing the evidence cutoff.
    sampled = set(review.sample.selected)
    individual = set(review.sample.individual)
    reports = []
    changes = []
    for entry in entries:
        item, key = entry.change, entry.identity
        report = item.report
        coverage = (
            "individual"
            if item.record in individual
            else "sample"
            if item.record in sampled
            else "batch"
        )
        changes.append(
            (
                entry.version,
                entry.content,
                key.resource,
                item.record,
                receipt[0],
                key.artifact_id,
                key.assertion_id,
                item.locator,
                item.previous,
                entry.version if report else None,
                coverage,
                batch.source.artifact_id,
            )
        )
        if report:
            reports.append(
                (
                    entry.version,
                    key.assertion_id,
                    key.artifact_id,
                    item.locator,
                    report.source_form,
                    report.study_design,
                    report.method,
                    report.epistemic_status,
                    report.quality_rule,
                    report.stance.value,
                    report.ci_low,
                    report.ci_high,
                    report.margin_low,
                    report.margin_high,
                    report.readout,
                    report.conditions,
                    RULE,
                    {
                        "traceable": "selected experiments",
                        "publication_only": "citation only",
                        "unknown": "unresolved observation units",
                    }[report.independence],
                    report.independence,
                    key.publication_id,
                    batch.source.artifact_id,
                    report.quality_assessment,
                    report.sample_size,
                    list(report.experiment_ids),
                    key.technical_id,
                )
            )
    with db.cursor() as cursor:
        if reports:
            cursor.executemany(
                """
                INSERT INTO kg.evidence
                   (stable_id, assertion_id, artifact_id, locator, source_form, study_design,
                    method, epistemic_status, quality_rule, stance, ci_low, ci_high, margin_low,
                    margin_high, readout, conditions, grouping_rule, grouping_reason, independence, publication_id, reporting_id,
                    quality_assessment, sample_size, experiment_ids, technical_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,
                        %s,%s,%s,%s,%s,%s,%s,%s)
            """,
                reports,
            )
            load_reports(db, frozenset(e.version for e in entries if e.change.report))
        cursor.executemany(
            """
            INSERT INTO kg.admission_change
                (version_sha256,content_sha256,resource,record_id,batch_id,artifact_id,
                 assertion_id,locator,previous_sha256,evidence_id,coverage,reporting_id)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        """,
            changes,
        )


def _lock_ledger(db: Database) -> None:
    # One connection holds all locks through commit. A working-only database
    # fails here, before any admission writes or reads of protected controls.
    db.execute("SELECT pg_catalog.pg_advisory_xact_lock_shared(735856, 1)")
    verify_revision(db, "working")
    verify_revision(db, "protected")
    db.execute("SELECT kg.lock_admission()")


@contextmanager
def _attempt(db: Database, inputs: Inputs, review: Review | None) -> Iterator[None]:
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("Admission must own its transaction")
    try:
        with db.transaction():
            db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            db.execute("SET LOCAL row_security = off")
            yield
    except (ValueError, PermissionError, LookupError, IntegrityError) as exc:
        if type(inputs.staged) is not bytes:
            raise
        reason = "invalid"
        if isinstance(exc, PermissionError):
            reason = "ineligible"
        elif isinstance(exc, IntegrityError):
            reason = "integrity"
        with db.transaction():
            db.execute(
                """
                INSERT INTO kg.admission_rejection (staged_sha256,review_sha256,reason,stage)
                VALUES (%s,%s,%s,%s)
            """,
                (
                    sha256(inputs.staged).hexdigest(),
                    review.digest if review else None,
                    reason,
                    "admission" if review else "projection",
                ),
            )
        raise


def admit(
    db: Database,
    inputs: Inputs,
    manifest: Manifest,
    code: CodeReview,
    review: Review,
) -> int:
    """Commit a complete delta or retain only a rejection receipt. Return cutoff.

    Replaying a committed batch rechecks authority and leaves later changes
    intact. An edited payload needs new review and the current predecessor.
    """
    with _attempt(db, inputs, review):
        _lock_ledger(db)
        batch, entries = _project(db, inputs)
        verify_adapter(
            Readers(db, db),
            manifest,
            inputs.adapter,
            batch,
            code,
            review,
            previous=inputs.previous_reviews,
            previous_adapters=inputs.previous_adapters,
        )
        findings = _eligible(db, inputs, entries)
        _check_other_scopes(db, inputs, batch, manifest, entries[0].identity.resource)
        replay = db.execute(
            "SELECT 1 FROM kg.admission_batch WHERE batch_sha256 = %s",
            (batch.digest,),
        ).fetchone()
        if replay is None:
            _write(db, entries[0].identity, _changes(db, entries), code, review)
            db.execute("SET CONSTRAINTS ALL IMMEDIATE")
            # Recheck expiring grants after all potentially blocking writes.
            verify_adapter(
                Readers(db, db),
                manifest,
                inputs.adapter,
                batch,
                code,
                review,
                previous=inputs.previous_reviews,
                previous_adapters=inputs.previous_adapters,
            )
            findings = _eligible(db, inputs, entries)
        at = cutoff(db)
        _check_deadlines(db, inputs, findings)
        return at
