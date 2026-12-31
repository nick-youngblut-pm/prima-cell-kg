"""Descriptive agreement over immutable working snapshots.

See docs/consensus.md for grants and scoring rules. Export uses verify_consensus in
its own repeatable-read transaction. Counts describe selected reports only.
An exclusion here is a failed scoring rule inside that selection. Never infer
or expose counts for studies outside the snapshot.
"""

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from typing import NamedTuple

from psycopg.rows import class_row

from prima_cell_kg.evidence import (
    RULE,
    Claim,
    Report,
    Scope,
    Stance,
    classify,
    group_reports,
    load_reports,
)
from prima_cell_kg.schema import Database, ensure_working
from prima_cell_kg.snapshot import load_snapshot

SCORING_VERSION = "descriptive-v1"


class Input(NamedTuple):
    evidence_id: str
    group_id: str | None
    stance: str | None
    outcome: str


@dataclass(frozen=True)
class Consensus:
    assertion_id: str
    input_sha256: str
    support: int
    opposition: int
    qualified_null: int
    unresolved: int
    inconclusive: int
    unknown_origin: int
    overlapping: int
    excluded: int
    inputs: tuple[Input, ...]

    @property
    def informative(self) -> int:
        return self.support + self.opposition + self.qualified_null

    @property
    def voting(self) -> int:
        return self.informative + self.unresolved

    @property
    def eligible(self) -> int:
        return self.voting + self.inconclusive

    @property
    def fractions(self) -> tuple[Fraction | None, ...]:
        """Support, opposition, qualified null and unresolved, in that order."""
        votes = self.support, self.opposition, self.qualified_null, self.unresolved
        return tuple(Fraction(n, self.voting) if self.voting else None for n in votes)

    @property
    def replication(self) -> str:
        return "multiple_estimates" if self.informative >= 2 else "unassessed"


@dataclass(frozen=True)
class _Metadata:
    evidence_id: str
    assertion_id: str
    source: str
    target: str
    source_kind: str
    target_kind: str
    predicate: str
    scope_id: str
    scope_state: str
    exact_scope: bool
    sign: int | None
    mechanism: str | None
    source_state: str | None
    target_state: str | None
    conditions: str
    readout: str
    epistemic_status: str
    quality_rule: str
    quality_assessment: str
    margin_low: Decimal | None
    margin_high: Decimal | None
    origin_id: str
    reporting_id: str

    def eligible(self, stance: Stance) -> bool:
        # The synthetic regulation assay is the only validated rule here.
        # Evidence already checks interval containment. A wider margin
        # cannot establish equivalence under this version.
        return (
            self.predicate == "regulates"
            and (
                self.scope_state == "independent"
                or (self.scope_state == "specified" and self.exact_scope)
            )
            and self.epistemic_status == "observed"
            and self.quality_rule == "assay-v1"
            and self.quality_assessment == "pass"
            and self.readout == "activity"
            and self.conditions.casefold()
            not in {"unknown", "unreported", "inapplicable", "withheld"}
            and (
                stance != Stance.NULL
                or (self.margin_low, self.margin_high)
                == (Decimal("-0.1"), Decimal("0.1"))
            )
        )

    def exclusive_claim(self) -> Claim | None:
        # Only the synthetic direct binding assay establishes exclusivity.
        if (
            self.mechanism != "direct_binding"
            or self.source_kind != "protein"
            or self.target_kind != "protein"
            or self.sign is None
            or self.source_state is None
            or self.target_state is None
            or self.scope_state != "specified"
        ):
            return None
        return Claim(
            Scope(
                self.source,
                self.target,
                self.predicate,
                self.scope_id,
                self.mechanism,
                self.source_state,
                self.target_state,
                self.conditions,
                self.readout,
            ),
            self.sign,
        )


def _digest(value: object) -> str:
    return sha256(
        json.dumps(value, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def _summarize(
    assertion_id: str,
    reports: list[Report],
    excluded: list[str],
    overlaps: list[str],
    comparisons: list[str],
    sources: dict[str, _Metadata],
    sample_ids: dict[str, list[str]],
) -> Consensus:
    result = group_reports(reports)
    stances = {r.stable_id: r.stance for r in reports}
    counts = Counter(group.stance for group in result.groups)
    rows: list[Input] = []
    for group in result.groups:
        group_id = _digest((RULE, group.units))
        for key in group.reports:
            rows.append(Input(key, group_id, stances[key].value, group.stance.value))
    for ids, reason in (
        (result.unknown, "unknown_origin"),
        (overlaps, "overlapping"),
        (excluded, "excluded"),
        (comparisons, "comparison_only"),
    ):
        rows.extend(Input(key, None, None, reason) for key in ids)
    inputs = tuple(sorted(rows))
    # Bind both sources and the resolved samples, even for withheld pools
    # and comparison-only reports that have no group ID.
    provenance = []
    for row in inputs:
        m = sources[row.evidence_id]
        provenance.append(
            (
                row,
                m.origin_id,
                m.reporting_id,
                m.readout,
                m.conditions,
                sample_ids[row.evidence_id],
            )
        )
    return Consensus(
        assertion_id,
        _digest((SCORING_VERSION, RULE, assertion_id, provenance)),
        counts[Stance.SUPPORT],
        counts[Stance.OPPOSITION],
        counts[Stance.NULL],
        counts[Stance.CONFLICT],
        counts[Stance.INCONCLUSIVE],
        len(result.unknown),
        len(overlaps),
        len(excluded),
        inputs,
    )


def _score(
    metadata: list[_Metadata], reports: dict[str, Report]
) -> tuple[Consensus, ...]:
    sources = {m.evidence_id: m for m in metadata}
    if len(metadata) != len(reports) or sources.keys() != reports.keys():
        raise ValueError("Incomplete or duplicate consensus metadata")
    sample_ids = {key: sorted(r.units) for key, r in reports.items()}
    selected: dict[str, list[Report]] = defaultdict(list)
    excluded: dict[str, list[str]] = defaultdict(list)
    # The storage key represents one proposition. Mixing eligible assays cannot
    # produce a unique answer, even when both reports use the same sign.
    assays: dict[str, tuple[str, str]] = {}
    for m in metadata:
        items = selected[m.assertion_id]
        report = reports[m.evidence_id]
        if not m.eligible(report.stance):
            excluded[m.assertion_id].append(m.evidence_id)
            continue
        assay = m.readout, m.conditions
        if assays.setdefault(m.assertion_id, assay) != assay:
            raise ValueError("Mixed readouts or conditions on one assertion")
        items.append(report)

    # Resolve footprints jointly across matched signs, before converting
    # either sign to opposition. A smaller estimate on one side can resolve
    # ambiguous pools on the other. Only attributable reports define queries.
    claims: dict[str, Claim] = {}
    owners: dict[Claim, str] = {}
    for key, items in selected.items():
        for report in items:
            if report.units and (claim := sources[report.stable_id].exclusive_claim()):
                claims[key] = claim
                owners[claim] = key
                break

    summaries = []
    for key in sorted(selected):
        own = selected[key]
        opposite: list[Report] = []
        if query := claims.get(key):
            other = replace(query, sign=-query.sign)
            if (
                other in owners
                and classify(query, other, exclusive=True) == Stance.OPPOSITION
            ):
                opposite = selected[owners[other]]

        # Only the sample partition matters here. Stances on different
        # assertions are not yet comparable.
        partition = group_reports(own + opposite)
        withheld = set(partition.overlapping)
        overlaps = [r.stable_id for r in own if r.stable_id in withheld]
        items = [r for r in own if r.stable_id not in withheld]
        comparisons = [
            r.stable_id for r in opposite if r.units and r.stance != Stance.SUPPORT
        ]
        if opposite:
            overlaps.extend(
                r.stable_id
                for r in opposite
                if r.stable_id in withheld and r.stance == Stance.SUPPORT
            )
            # Disputed support cannot establish a clean opposing vote.
            # It still contradicts a local support or null on the same samples.
            local = {
                r.units for r in items if r.stance in (Stance.SUPPORT, Stance.NULL)
            }
            independent = [r for r in opposite if r.stable_id not in withheld]
            for group in group_reports(independent).groups:
                for evidence_id in group.reports:
                    report = reports[evidence_id]
                    if report.stance != Stance.SUPPORT:
                        continue
                    if group.stance == Stance.CONFLICT and report.units not in local:
                        excluded[key].append(evidence_id)
                    else:
                        items.append(replace(report, stance=Stance.OPPOSITION))
        summaries.append(
            _summarize(
                key, items, excluded[key], overlaps, comparisons, sources, sample_ids
            )
        )
    return tuple(summaries)


def _compute(db: Database, snapshot_id: str) -> tuple[Consensus, ...]:
    # Grouping needs complete visibility even for an apparently empty set.
    # Preserve any finite timeout already set by an export transaction.
    db.execute("SET LOCAL row_security = off")
    if db.execute("SHOW statement_timeout").fetchone() == ("0",):
        db.execute("SET LOCAL statement_timeout = '30s'")
    snapshot = load_snapshot(db, snapshot_id)
    if snapshot.scoring_version != SCORING_VERSION:
        raise ValueError("Unsupported consensus version")
    reports = load_reports(db, snapshot.evidence_ids)
    with db.cursor(row_factory=class_row(_Metadata)) as cursor:
        cursor.execute(
            """
            SELECT m.evidence_id, a.stable_id AS assertion_id,
                   src.stable_id AS source, dst.stable_id AS target,
                   a.source_kind, a.target_kind,
                   a.predicate, a.scope_id, c.state AS scope_state,
                   kg.match_context(a.scope_id, a.scope_id) = 'exact' AS exact_scope,
                   a.sign, a.mechanism,
                   a.source_state, a.target_state, e.conditions, e.readout,
                   e.epistemic_status, e.quality_rule, e.quality_assessment,
                   e.margin_low, e.margin_high,
                   o.artifact_id AS origin_id, r.artifact_id AS reporting_id
            FROM kg.snapshot_membership m
            JOIN kg.evidence e ON e.stable_id = m.evidence_id
            JOIN kg.artifact f ON f.id = e.artifact_id
            JOIN kg.snapshot_origin o ON o.snapshot_id = m.snapshot_id
                AND o.evidence_id = m.evidence_id AND o.artifact_id = f.stable_id
            JOIN kg.snapshot_reporting r ON r.snapshot_id = m.snapshot_id
                AND r.evidence_id = m.evidence_id AND r.artifact_id = e.reporting_id
            JOIN kg.assertion a ON a.id = e.assertion_id
            JOIN kg.context c ON c.stable_id = a.scope_id
            JOIN kg.entity src ON src.id = a.source_id
            JOIN kg.entity dst ON dst.id = a.target_id
            WHERE m.snapshot_id = %s
            """,
            (snapshot_id,),
        )
        return _score(cursor.fetchall(), reports)


def install_consensus(db: Database) -> None:
    ensure_working(db, "w009_consensus")


def _rows(
    snapshot_id: str, results: tuple[Consensus, ...]
) -> tuple[list[tuple[object, ...]], list[tuple[object, ...]]]:
    headers: list[tuple[object, ...]] = []
    inputs: list[tuple[object, ...]] = []
    for c in results:
        key = snapshot_id, c.assertion_id, SCORING_VERSION
        headers.append(
            (
                *key,
                c.input_sha256,
                len(c.inputs),
                c.support,
                c.opposition,
                c.qualified_null,
                c.unresolved,
                c.inconclusive,
                c.unknown_origin,
                c.overlapping,
                c.excluded,
            )
        )
        inputs.extend((*key, *row) for row in c.inputs)
    return headers, inputs


def _check(
    db: Database,
    snapshot_id: str,
    headers: list[tuple[object, ...]],
    inputs: list[tuple[object, ...]],
) -> None:
    actual = db.execute(
        """
        SELECT snapshot_id, assertion_id, scoring_version, input_sha256, input_count,
               support, opposition, qualified_null, unresolved, inconclusive,
               unknown_origin, overlapping, excluded
        FROM kg.consensus WHERE snapshot_id = %s ORDER BY assertion_id COLLATE "C"
        """,
        (snapshot_id,),
    ).fetchall()
    details = db.execute(
        """
        SELECT snapshot_id, assertion_id, scoring_version, evidence_id, group_id, stance, outcome
        FROM kg.consensus_input WHERE snapshot_id = %s
        ORDER BY assertion_id COLLATE "C", evidence_id COLLATE "C"
        """,
        (snapshot_id,),
    ).fetchall()
    if headers != actual or inputs != details:
        raise ValueError("Missing or inconsistent frozen consensus")


def verify_consensus(db: Database, snapshot_id: str) -> tuple[Consensus, ...]:
    """Check all frozen scores and inputs without repairing rows or granting access.

    Export must also call snapshot.verify_lineage in the same repeatable-read
    transaction to validate both full closures and current rights.
    """
    with db.transaction():
        results = _compute(db, snapshot_id)
        _check(db, snapshot_id, *_rows(snapshot_id, results))
        return results


def build_consensus(db: Database, snapshot_id: str) -> tuple[Consensus, ...]:
    """Atomically append the entire result or verify an identical replay."""
    with db.transaction():
        results = _compute(db, snapshot_id)
        headers, inputs = _rows(snapshot_id, results)
        # Serialize first writes for this snapshot. Any existing header
        # means replay, including an incomplete or corrupt prior build.
        db.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 9009))",
            (snapshot_id,),
        )
        if (
            not headers
            or db.execute(
                "SELECT FROM kg.consensus WHERE snapshot_id = %s LIMIT 1",
                (snapshot_id,),
            ).fetchone()
            is not None
        ):
            _check(db, snapshot_id, headers, inputs)
            return results
        with db.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO kg.consensus
                    (snapshot_id, assertion_id, scoring_version, input_sha256, input_count,
                     support, opposition, qualified_null, unresolved, inconclusive,
                     unknown_origin, overlapping, excluded)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                """,
                headers,
            )
            cursor.execute(
                """
                INSERT INTO kg.consensus_input
                    (snapshot_id, assertion_id, scoring_version, evidence_id, group_id, stance, outcome)
                SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[],
                                     %s::text[], %s::text[], %s::text[])
                """,
                tuple([row[i] for row in inputs] for i in range(7)),
            )
        _check(db, snapshot_id, headers, inputs)
        return results
