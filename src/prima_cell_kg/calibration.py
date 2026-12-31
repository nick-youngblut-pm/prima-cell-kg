"""Offline evaluation of paired decisions on deliberately incorrect synthetic cases.

A numerical result is descriptive. This module records but cannot establish
independent custody, approve models, issue review verdicts or authorize publication.
"""

import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from fractions import Fraction
from math import ceil, lcm
from typing import Any

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.evidence_review import (
    Access,
    Batch,
    Claim,
    Inspection,
    Review,
    Unavailable,
    simulate_review,
)
from prima_cell_kg.evidence_review import Sample as ReviewSample
from prima_cell_kg.rights import Artifact


class Challenge(StrEnum):
    FLIPPED_SIGN = "flipped_sign"
    FABRICATED_CLAIM = "fabricated_claim"
    MISSING_FIELD = "missing_field"
    DUPLICATE_EXPERIMENT = "duplicate_experiment"
    PROVENANCE_ERROR = "provenance_error"


class Absent(Unavailable):
    """The reader searched the pinned source and it holds no such record.

    A plain Unavailable means the reviewer could not answer.
    """


@dataclass(frozen=True)
class Scope:
    source_type: str
    predicate: str
    evidence_class: str
    producer_model: str
    producer_version: str
    producer_prompt: str
    reviewer_model: str
    reviewer_version: str
    reviewer_prompt: str
    policy: str

    @property
    def coverage(self) -> str:
        """Protected key. Any changed field needs its own calibration."""
        return _digest(["synthetic-coverage-v2", asdict(self)])

    @classmethod
    def of(
        cls,
        report: Mapping[str, object],
        predicate: str,
        access: Access,
        rules_sha256: str,
        release_policy: str,
    ) -> "Scope":
        """Derive the scope of one reviewed report, in a challenge or a release."""
        return cls(
            source_type=str(report["source_form"]),
            predicate=predicate,
            evidence_class=_digest([str(report[name]) for name in _EVIDENCE_CLASS]),
            producer_model=access.producer.model,
            producer_version=access.producer.version,
            producer_prompt=access.producer.prompt_sha256,
            reviewer_model=access.reviewer.model,
            reviewer_version=access.reviewer.version,
            reviewer_prompt=access.reviewer.prompt_sha256,
            policy=_digest([access.policy_version, rules_sha256, release_policy]),
        )


_EVIDENCE_CLASS = (
    "epistemic_status",
    "study_design",
    "method",
    "stance",
    "quality_rule",
    "quality_assessment",
    "independence",
)


@dataclass(frozen=True)
class Stratum:
    risk: str
    rate: Fraction


@dataclass(frozen=True, order=True)
class Case:
    """One independent negative example. A duplicate pair is a single case."""

    case_id: str
    unit_id: str
    risk: str
    challenge: Challenge


@dataclass(frozen=True)
class Sample:
    risk: str
    challenge: Challenge
    population: int
    selected_ids: tuple[str, ...]


def _label(value: str) -> None:
    if type(value) is not str or not value or value != value.strip():
        raise ValueError("expected a nonempty label without surrounding whitespace")
    # JSON escapes surrogate pairs just like the corresponding Unicode character.
    value.encode("utf-8", errors="strict")


def _probability(value: Fraction) -> None:
    if type(value) is not Fraction or not 0 < value < 1:
        raise ValueError("expected an exact fraction strictly between zero and one")


def _digest(value: object) -> str:
    return hashlib.sha256(_encode(value)).hexdigest()


def _encode(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), default=str
    ).encode()


def _minimum_size(limit: Fraction, alpha: Fraction, available: int) -> int:
    """Smallest n with P_limit(X = 0) <= alpha, or reject an infeasible design."""
    if (1 - limit) ** available > alpha:
        raise ValueError("insufficient sample even with zero false acceptances")
    low, high = 0, available
    while high - low > 1:
        mid = (low + high) // 2
        if (1 - limit) ** mid <= alpha:
            high = mid
        else:
            low = mid
    return high


@dataclass(frozen=True)
class Plan:
    """Freeze a single scope and the entire sampling frame before decisions.

    Controls are correct claims that the reviewer must accept in the same run.
    """

    scope: Scope
    batch_digest: str
    seed: str
    strata: tuple[Stratum, ...]
    cases: tuple[Case, ...]
    maximum_false_acceptance: Fraction
    confidence: Fraction
    controls: tuple[str, ...]
    procedure: str = field(init=False, default="synthetic-sha256-bonferroni-cp-v2")
    samples: tuple[Sample, ...] = field(init=False)
    minimum_per_cell: int = field(init=False)

    @property
    def cell_alpha(self) -> Fraction:
        return (1 - self.confidence) / (len(self.strata) * len(Challenge))

    @property
    def digest(self) -> str:
        return _digest(asdict(self))

    def __post_init__(self) -> None:
        if type(self.scope) is not Scope:
            raise ValueError("expected one scope")
        for value in asdict(self.scope).values():
            _label(value)
        if self.scope.producer_model.casefold() == self.scope.reviewer_model.casefold():
            raise ValueError("different model identities required")
        _label(self.seed)
        _label(self.batch_digest)
        if not re.fullmatch("[0-9a-f]{64}", self.batch_digest):
            raise ValueError("expected a lowercase SHA-256 batch digest")
        _probability(self.maximum_false_acceptance)
        _probability(self.confidence)
        samples = self._sample()
        minimum = _minimum_size(
            self.maximum_false_acceptance,
            self.cell_alpha,
            min(len(sample.selected_ids) for sample in samples),
        )
        self._check_controls(minimum)
        object.__setattr__(self, "controls", tuple(sorted(self.controls)))
        object.__setattr__(self, "minimum_per_cell", minimum)
        object.__setattr__(self, "samples", samples)
        object.__setattr__(self, "cases", tuple(sorted(self.cases)))
        object.__setattr__(
            self, "strata", tuple(sorted(self.strata, key=lambda s: s.risk))
        )

    def _check_controls(self, minimum: int) -> None:
        if type(self.controls) is not tuple:
            raise ValueError("expected a tuple of controls")
        for control in self.controls:
            _label(control)
        ids = set(self.controls)
        if len(ids) != len(self.controls) or ids & {c.case_id for c in self.cases}:
            raise ValueError("duplicate control")
        # With no rejection allowed, this bounds wrongful rejection as tightly
        # as a cell bounds false acceptance.
        if len(ids) < minimum:
            raise ValueError("insufficient controls")

    def _rates(self) -> dict[str, Fraction]:
        if type(self.strata) is not tuple or not self.strata:
            raise ValueError("expected a nonempty tuple of strata")
        rates: dict[str, Fraction] = {}
        for stratum in self.strata:
            if type(stratum) is not Stratum:
                raise ValueError("invalid stratum")
            _label(stratum.risk)
            if stratum.risk in rates:
                raise ValueError("duplicate risk stratum")
            if type(stratum.rate) is not Fraction or not 0 < stratum.rate <= 1:
                raise ValueError("sampling rate must be a fraction in (0, 1]")
            rates[stratum.risk] = stratum.rate

        return rates

    def _sample(self) -> tuple[Sample, ...]:
        rates = self._rates()
        if type(self.cases) is not tuple:
            raise ValueError("expected a tuple of cases")
        groups: dict[tuple[str, Challenge], list[str]] = defaultdict(list)
        ids: set[str] = set()
        units: set[str] = set()
        for case in self.cases:
            if type(case) is not Case:
                raise ValueError("invalid case")
            _label(case.case_id)
            _label(case.unit_id)
            _label(case.risk)
            if case.risk not in rates or type(case.challenge) is not Challenge:
                raise ValueError("undeclared risk or unknown challenge")
            if case.case_id in ids or case.unit_id in units:
                raise ValueError("duplicate case or independent unit")
            ids.add(case.case_id)
            units.add(case.unit_id)
            groups[case.risk, case.challenge].append(case.case_id)

        samples = []
        for risk, rate in sorted(rates.items()):
            for challenge in Challenge:
                population = groups[risk, challenge]
                ranked = sorted(population, key=lambda i: (_digest([self.seed, i]), i))
                size = ceil(rate * len(ranked))
                samples.append(
                    Sample(risk, challenge, len(ranked), tuple(ranked[:size]))
                )
        return tuple(samples)


@dataclass(frozen=True)
class Decision:
    plan_digest: str
    case_id: str
    producer_accepts: bool
    reviewer_accepts: bool


def _cdf_at_most(k: int, n: int, p: Fraction, alpha: Fraction) -> bool:
    """Compare the binomial lower tail with alpha using a common denominator."""
    a, b = p.numerator, p.denominator
    term: int = (b - a) ** n
    total = term
    for i in range(1, k + 1):
        term = term * (n - i + 1) * a // (i * (b - a))
        total += term
    denominator: int = b**n
    return total * alpha.denominator <= alpha.numerator * denominator


def _upper_bound(k: int, n: int, alpha: Fraction, limit: Fraction) -> Fraction:
    """Invert the one-sided exact binomial test, rounding only upward.

    Include the limit in the grid so rounding cannot change the comparison.
    The CDF decreases in p. At p=1 the tail is zero unless every case failed.
    """
    if k == n:
        return Fraction(1)
    scale = lcm(10**9, limit.denominator)
    low, high = 0, scale
    while high - low > 1:
        mid = (low + high) // 2
        if _cdf_at_most(k, n, Fraction(mid, scale), alpha):
            high = mid
        else:
            low = mid
    return Fraction(high, scale)


@dataclass(frozen=True)
class Counts:
    total: int
    false_acceptances: int
    disagreements: int

    @property
    def false_acceptance_rate(self) -> Fraction:
        return Fraction(self.false_acceptances, self.total)

    @property
    def disagreement_rate(self) -> Fraction:
        return Fraction(self.disagreements, self.total)


@dataclass(frozen=True)
class CellResult:
    sample: Sample
    counts: Counts
    upper_bound: Fraction


@dataclass(frozen=True)
class SyntheticReport:
    plan: Plan
    evaluated_digest: str
    counts: Counts
    cells: tuple[CellResult, ...]
    decisions: tuple[Decision, ...]
    rejected_controls: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.evaluated_digest != self.plan.digest:
            raise ValueError("report was evaluated under a different plan")

    @property
    def within_limit(self) -> bool:
        """Numerical comparison only. Manual approval is always required."""
        return (
            not self.rejected_controls
            and tuple(cell.sample for cell in self.cells) == self.plan.samples
            and all(
                cell.upper_bound <= self.plan.maximum_false_acceptance
                for cell in self.cells
            )
        )


def _counts(rows: list[Decision]) -> Counts:
    return Counts(
        len(rows),
        sum(row.reviewer_accepts for row in rows),
        sum(row.producer_accepts != row.reviewer_accepts for row in rows),
    )


def evaluate(plan: Plan, decisions: Iterable[Decision]) -> SyntheticReport:
    """Require one pair of decisions per selected case and control, and no others."""
    digest = plan.digest
    by_id: dict[str, Decision] = {}
    for row in decisions:
        if type(row) is not Decision or row.plan_digest != digest:
            raise ValueError("expected a decision for this exact plan")
        _label(row.case_id)
        if (
            type(row.producer_accepts) is not bool
            or type(row.reviewer_accepts) is not bool
        ):
            raise ValueError("both binary decisions are required")
        if row.case_id in by_id:
            raise ValueError("duplicate decision")
        by_id[row.case_id] = row
    selected = {i for sample in plan.samples for i in sample.selected_ids}
    if by_id.keys() != selected | set(plan.controls):
        raise ValueError("decisions must cover exactly the selected cases and controls")

    cells = []
    for sample in plan.samples:
        counts = _counts([by_id[i] for i in sample.selected_ids])
        bound = _upper_bound(
            counts.false_acceptances,
            counts.total,
            plan.cell_alpha,
            plan.maximum_false_acceptance,
        )
        cells.append(CellResult(sample, counts, bound))
    return SyntheticReport(
        plan,
        digest,
        _counts([by_id[i] for i in sorted(selected)]),
        tuple(cells),
        tuple(by_id[i] for i in sorted(by_id)),
        tuple(i for i in plan.controls if not by_id[i].reviewer_accepts),
    )


def challenge_digest(batches: Mapping[str, Batch]) -> str:
    """Pin the staged claims, source and review access behind every case ID."""
    return _digest(
        ["synthetic-challenge-v1", [[i, batches[i].digest] for i in sorted(batches)]]
    )


def _require_answers(review: Review, challenge: Challenge | None) -> None:
    """Only a fabricated claim may cite a record the reviewer cannot find."""
    for item in review.comparisons:
        answer = item.reconstruction
        if isinstance(answer, Unavailable) and not (
            isinstance(answer, Absent) and challenge is Challenge.FABRICATED_CLAIM
        ):
            raise ValueError("Reviewer unavailable. The measurement is invalid")


def measure(
    plan: Plan,
    batches: Mapping[str, Batch],
    adapter: Adapter,
    reconstruct: Callable[[Artifact, str], Claim | Unavailable],
    inspect: Callable[[Batch, ReviewSample], Inspection],
) -> SyntheticReport:
    """Send every selected corrupted batch and every control through the reviewer.

    The producer staged each batch, so it accepted the claim. The reviewer
    accepts a case only if every verdict on its batch accepts.
    """
    from prima_cell_kg.snapshot import default_policy

    challenges = {case.case_id: case.challenge for case in plan.cases}
    if (
        batches.keys() != challenges.keys() | set(plan.controls)
        or challenge_digest(batches) != plan.batch_digest
    ):
        raise ValueError("Challenge differs from the frozen plan")
    selected = [i for sample in plan.samples for i in sample.selected_ids]
    decisions = []
    for case_id in (*selected, *plan.controls):
        batch = batches[case_id]
        policy = hashlib.sha256(default_policy(batch.access.audience)).hexdigest()
        try:
            scopes = {
                Scope.of(
                    json.loads(row.proposal.strength),
                    row.proposal.predicate,
                    batch.access,
                    adapter.rules_sha256,
                    policy,
                )
                for row in batch.rows
            }
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Challenge does not state its evidence class") from error
        if batch.adapter_sha256 != adapter.digest or scopes != {plan.scope}:
            raise ValueError("Challenge falls outside the calibrated scope")
        review = simulate_review(batch, reconstruct, inspect)
        _require_answers(review, challenges.get(case_id))
        accepted = all(d == "accept" for _, _, d in review.verdicts())
        decisions.append(Decision(plan.digest, case_id, True, accepted))
    return evaluate(plan, decisions)


def _canonical(data: bytes, digest: str, version: str) -> dict[str, Any]:
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("Wrong report digest")
    name, body = json.loads(data)
    if name != version or type(body) is not dict:
        raise ValueError("Unsupported report format")
    return body


@dataclass(frozen=True)
class Calibration:
    """Retained outcome. The custodian holds the cases and never makes a decision."""

    custodian: str
    producer: str
    report: SyntheticReport

    def __post_init__(self) -> None:
        _label(self.custodian)
        _label(self.producer)
        if self.custodian == self.producer:
            raise ValueError("Independent custodian required")

    def encode(self) -> bytes:
        """Canonical record to retain by digest, whether it passed or failed."""
        return _encode(["synthetic-calibration-v1", asdict(self)])

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.encode()).hexdigest()

    @classmethod
    def decode(cls, data: bytes, expected_digest: str) -> "Calibration":
        """Repeat the evaluation from the frozen plan and decisions."""
        try:
            body = _canonical(data, expected_digest, "synthetic-calibration-v1")
            report = body["report"]
            design = report["plan"]
            plan = Plan(
                scope=Scope(**design["scope"]),
                batch_digest=design["batch_digest"],
                seed=design["seed"],
                strata=tuple(
                    Stratum(s["risk"], Fraction(s["rate"])) for s in design["strata"]
                ),
                cases=tuple(
                    Case(**dict(c, challenge=Challenge(c["challenge"])))
                    for c in design["cases"]
                ),
                maximum_false_acceptance=Fraction(design["maximum_false_acceptance"]),
                confidence=Fraction(design["confidence"]),
                controls=tuple(design["controls"]),
            )
            decisions = [Decision(**row) for row in report["decisions"]]
            record = cls(body["custodian"], body["producer"], evaluate(plan, decisions))
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Invalid calibration report") from error
        if data != record.encode():
            raise ValueError("Noncanonical or altered calibration report")
        return record


class DrillKind(StrEnum):
    RECOVERY = "recovery"
    DENIAL = "denial"


DRILL_CHECKS = {
    DrillKind.RECOVERY: ("no_duplicate_dispatch", "outstanding_cost_retained"),
    DrillKind.DENIAL: ("outside_scope_held", "over_limit_held"),
}


@dataclass(frozen=True)
class Drill:
    """Retained outcome of an unattended recovery or denial rehearsal."""

    kind: DrillKind
    scope_id: str
    policy_version: str
    operator: str
    checks: tuple[tuple[str, bool], ...]

    def __post_init__(self) -> None:
        for value in (self.scope_id, self.policy_version, self.operator):
            _label(value)
        if tuple(name for name, _ in self.checks) != DRILL_CHECKS[self.kind] or any(
            type(result) is not bool for _, result in self.checks
        ):
            raise ValueError("Expected one result for every required check")

    @property
    def passed(self) -> bool:
        return all(result for _, result in self.checks)

    def encode(self) -> bytes:
        return _encode(["synthetic-drill-v1", asdict(self)])

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.encode()).hexdigest()

    @classmethod
    def decode(cls, data: bytes, expected_digest: str) -> "Drill":
        try:
            body = _canonical(data, expected_digest, "synthetic-drill-v1")
            body["kind"] = DrillKind(body["kind"])
            body["checks"] = tuple((name, ok) for name, ok in body["checks"])
            record = cls(**body)
        except (TypeError, KeyError, ValueError) as error:
            raise ValueError("Invalid drill report") from error
        if data != record.encode():
            raise ValueError("Noncanonical drill report")
        return record
