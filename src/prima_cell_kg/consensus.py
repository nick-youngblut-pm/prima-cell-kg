"""Descriptive agreement over immutable working snapshots.

Only an authorized builder may run this code. Export uses verify_consensus in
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
    sources: dict[str, _Metadata],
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
        (result.overlapping, "overlapping"),
        (excluded, "excluded"),
    ):
        rows.extend(Input(key, None, None, reason) for key in ids)
    inputs = tuple(sorted(rows))
    # Bind both sources to the input digest. Neither the reporting release
    # nor a mirror artifact participates in the observation group key.
    provenance = []
    for row in inputs:
        m = sources[row.evidence_id]
        provenance.append((row, m.origin_id, m.reporting_id, m.readout, m.conditions))
    return Consensus(
        assertion_id,
        _digest((SCORING_VERSION, RULE, assertion_id, provenance)),
        counts[Stance.SUPPORT],
        counts[Stance.OPPOSITION],
        counts[Stance.NULL],
        counts[Stance.CONFLICT],
        counts[Stance.INCONCLUSIVE],
        len(result.unknown),
        len(result.overlapping),
        len(excluded),
        inputs,
    )


def _score(
    metadata: list[_Metadata], reports: dict[str, Report]
) -> tuple[Consensus, ...]:
    sources = {m.evidence_id: m for m in metadata}
    if len(metadata) != len(reports) or sources.keys() != reports.keys():
        raise ValueError("Incomplete or duplicate consensus metadata")
    selected: dict[str, list[Report]] = defaultdict(list)
    excluded: dict[str, list[str]] = defaultdict(list)
    # The storage key represents one proposition. Mixing assays cannot
    # produce a unique answer, even when both reports use the same sign.
    assays: dict[str, tuple[str, str]] = {}
    for m in metadata:
        assay = m.readout, m.conditions
        if assays.setdefault(m.assertion_id, assay) != assay:
            raise ValueError("Mixed readouts or conditions on one assertion")
        items = selected[m.assertion_id]
        report = reports[m.evidence_id]
        if not m.eligible(report.stance):
            excluded[m.assertion_id].append(m.evidence_id)
            continue
        items.append(report)

    # A citation or ambiguous pool cannot supply a missing condition or
    # vote against another claim. Re-group after adding comparable reports
    # so a shared sample across signs still contributes at most one vote.
    resolved = {
        key
        for items in selected.values()
        for group in group_reports(items).groups
        for key in group.reports
    }
    by_scope: dict[Scope, list[tuple[Claim, Report]]] = defaultdict(list)
    comparisons: dict[str, Claim] = {}
    for m in metadata:
        if m.evidence_id not in resolved:
            continue
        report = reports[m.evidence_id]
        claim = m.exclusive_claim()
        if claim and report.stance != Stance.INCONCLUSIVE:
            comparisons[m.assertion_id] = claim
            if report.stance == Stance.SUPPORT:
                by_scope[claim.scope].append((claim, report))

    summaries = []
    for key in sorted(selected):
        items = selected[key]
        if query := comparisons.get(key):
            for observation, report in by_scope[query.scope]:
                stance = classify(query, observation, exclusive=True)
                if stance == Stance.OPPOSITION:
                    items.append(replace(report, stance=stance))
        summaries.append(_summarize(key, items, excluded[key], sources))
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
                   a.predicate, a.scope_id, c.state AS scope_state,
                   kg.match_context(a.scope_id, a.scope_id) = 'exact' AS exact_scope,
                   a.sign, a.mechanism,
                   a.source_state, a.target_state, e.conditions, e.readout,
                   e.quality_rule, e.quality_assessment, e.margin_low, e.margin_high,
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
    """Reconstruct and compare the entire selection without repairing any rows."""
    with db.transaction():
        results = _compute(db, snapshot_id)
        _check(db, snapshot_id, *_rows(snapshot_id, results))
        return results


def build_consensus(db: Database, snapshot_id: str) -> tuple[Consensus, ...]:
    """Atomically append the entire result or verify an identical replay."""
    with db.transaction():
        results = _compute(db, snapshot_id)
        headers, inputs = _rows(snapshot_id, results)
        if not headers:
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
                ON CONFLICT DO NOTHING
                """,
                headers,
            )
            cursor.execute(
                """
                INSERT INTO kg.consensus_input
                    (snapshot_id, assertion_id, scoring_version, evidence_id, group_id, stance, outcome)
                SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[],
                                     %s::text[], %s::text[], %s::text[])
                ON CONFLICT DO NOTHING
                """,
                tuple([row[i] for row in inputs] for i in range(7)),
            )
        _check(db, snapshot_id, headers, inputs)
        return results
