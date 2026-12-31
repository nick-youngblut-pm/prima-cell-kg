from dataclasses import fields, replace
from fractions import Fraction
from hashlib import sha256
from math import comb
from typing import Any

import pytest

from prima_cell_kg.calibration import (
    Calibration,
    Case,
    Challenge,
    Counts,
    Decision,
    Drill,
    DrillKind,
    Plan,
    Scope,
    Stratum,
    evaluate,
)

SCOPE = Scope("toy", "sign", "support", "p", "1", "a", "r", "1", "b", "v1")


def frame(size: int, *risks: str) -> tuple[Case, ...]:
    return tuple(
        Case(f"{risk}-{c}-{i}", f"{risk}-{c}-u{i}", risk, c)
        for risk in risks
        for c in Challenge
        for i in range(size)
    )


@pytest.fixture
def plan() -> Plan:
    return Plan(
        SCOPE,
        "a" * 64,
        "demo",
        (Stratum("new", Fraction(1)), Stratum("common", Fraction(1, 2))),
        frame(15, "new", "common"),
        Fraction(1, 2),
        Fraction(19, 20),
        controls(8),
    )


def controls(size: int) -> tuple[str, ...]:
    return tuple(f"control-{i}" for i in range(size))


def rejections(plan: Plan) -> list[Decision]:
    digest = plan.digest
    return [
        Decision(digest, i, False, False)
        for sample in plan.samples
        for i in sample.selected_ids
    ] + [Decision(digest, i, True, True) for i in plan.controls]


def test_replay_and_risk_coverage(plan: Plan) -> None:
    assert plan.cell_alpha == Fraction(1, 200)
    assert plan.minimum_per_cell == 8
    assert {s.challenge.value for s in plan.samples} == {
        "flipped_sign",
        "fabricated_claim",
        "missing_field",
        "duplicate_experiment",
        "provenance_error",
    }
    assert len(plan.samples) == 10
    for sample in plan.samples:
        assert sample.population == 15
        assert len(sample.selected_ids) == (8 if sample.risk == "common" else 15)
    assert plan.samples[0].selected_ids == tuple(
        f"common-flipped_sign-{i}" for i in (6, 12, 3, 10, 14, 2, 5, 7)
    )
    replay = replace(plan, cases=plan.cases[::-1], strata=plan.strata[::-1])
    assert replay.digest == plan.digest
    assert replay.samples == plan.samples
    assert replace(plan, seed="other").samples != plan.samples


@pytest.mark.parametrize("category", list(Challenge))
def test_one_failing_cell_cannot_hide_in_class_total(
    plan: Plan, category: Challenge
) -> None:
    rows = rejections(plan)
    report = evaluate(plan, rows)
    assert report.within_limit
    assert report.plan.scope.evidence_class == "support"
    assert report.counts == Counts(115, 0, 0)
    # Each common-risk category contributes eight cases. Exercise all
    # combinations of paired decisions, including agreement on an error.
    start = list(Challenge).index(category) * 8
    # Three producer accepts, four reviewer accepts, one shared acceptance.
    for i in range(8):
        rows[start + i] = replace(
            rows[start + i], producer_accepts=i < 3, reviewer_accepts=2 <= i < 6
        )
    report = evaluate(plan, reversed(rows))
    assert report.counts.false_acceptance_rate == Fraction(4, 115)
    assert report.counts.disagreement_rate == Fraction(5, 115)
    failed = [
        cell
        for cell in report.cells
        if cell.upper_bound > plan.maximum_false_acceptance
    ]
    assert len(failed) == 1
    assert failed[0].sample.challenge == category
    assert failed[0].counts == Counts(8, 4, 5)
    assert not report.within_limit


def test_exact_tail_against_direct_binomial_sum(plan: Plan) -> None:
    for k in range(9):
        rows = rejections(plan)
        for i in range(k):
            rows[i] = replace(rows[i], reviewer_accepts=True)
        bound = evaluate(plan, rows).cells[0].upper_bound
        if k == 8:
            assert bound == 1
            continue

        def tail(p: Fraction, k: int = k) -> Fraction:
            return sum(
                (comb(8, i) * p**i * (1 - p) ** (8 - i) for i in range(k + 1)),
                Fraction(0),
            )

        assert tail(bound) <= plan.cell_alpha < tail(bound - Fraction(1, 10**9))


def test_nonzero_exact_boundary_and_tighter_limit(plan: Plan) -> None:
    # At p=2/3 and n=8, P(X<=1) = (1 + 8*2)/3**8.
    limit = Fraction(2, 3)
    exact = replace(
        plan,
        confidence=1 - 10 * Fraction(17, 3**8),
        maximum_false_acceptance=limit,
    )
    for design in (
        exact,
        replace(exact, maximum_false_acceptance=limit - Fraction(1, 10**15)),
    ):
        rows = rejections(design)
        rows[0] = replace(rows[0], reviewer_accepts=True)
        report = evaluate(design, rows)
        assert report.cells[0].upper_bound == limit
        assert report.within_limit == (design == exact)


def test_zero_errors_need_59_cases_at_five_percent(plan: Plan) -> None:
    # Five cells with 75% simultaneous confidence give 95% per cell.
    design = replace(
        plan,
        strata=(Stratum("new", Fraction(1)),),
        cases=frame(59, "new"),
        controls=controls(59),
        maximum_false_acceptance=Fraction(1, 20),
        confidence=Fraction(3, 4),
    )
    assert design.minimum_per_cell == 59
    report = evaluate(design, rejections(design))
    assert report.cells[0].upper_bound == Fraction(49_507_610, 10**9)
    assert report.within_limit
    with pytest.raises(ValueError, match="insufficient"):
        replace(design, cases=design.cases[:-1])


def test_reject_incomplete_or_reused_frame(plan: Plan) -> None:
    cases = plan.cases
    with pytest.raises(ValueError, match="insufficient"):
        replace(
            plan,
            cases=tuple(c for c in cases if c.challenge != Challenge.MISSING_FIELD),
        )
    for case in (
        replace(cases[0], risk="unknown"),
        replace(cases[0], unit_id=cases[1].unit_id),
        replace(cases[0], case_id=cases[1].case_id),
    ):
        with pytest.raises(ValueError):
            replace(plan, cases=(case, *cases[1:]))


@pytest.mark.parametrize(
    "change",
    [
        {"seed": " "},
        {"batch_digest": "bad"},
        {"confidence": 0.95},
        {"confidence": Fraction(1)},
        {"maximum_false_acceptance": Fraction(0)},
        {"maximum_false_acceptance": Fraction(2)},
        {"strata": ()},
        {"strata": (Stratum("new", Fraction(1)),) * 2},
        {"strata": (Stratum("new", Fraction(0)),)},
        {"strata": (Stratum("new", Fraction(2)),)},
        {"scope": replace(SCOPE, reviewer_model="P")},
        {"scope": replace(SCOPE, producer_prompt="")},
        {"controls": controls(7)},
        {"controls": (*controls(7), "control-0")},
        {"controls": (*controls(7), "new-flipped_sign-0")},
    ],
)
def test_invalid_design(plan: Plan, change: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        replace(plan, **change)


def test_changed_scope_or_procedure_requires_fresh_decisions(plan: Plan) -> None:
    rows = rejections(plan)
    designs = [
        replace(plan, scope=replace(SCOPE, **{f.name: "changed"}))
        for f in fields(Scope)
    ]
    designs.extend(
        [
            replace(plan, seed="v2"),
            replace(plan, batch_digest="b" * 64),
            replace(plan, maximum_false_acceptance=Fraction(3, 4)),
            replace(plan, confidence=Fraction(9, 10)),
            replace(
                plan, strata=(Stratum("common", Fraction(51, 100)), plan.strata[1])
            ),
            replace(
                plan, cases=(*plan.cases[:-1], replace(plan.cases[-1], unit_id="fresh"))
            ),
        ]
    )
    for changed in designs:
        with pytest.raises(ValueError, match="exact plan"):
            evaluate(changed, rows)


def test_rejecting_a_clean_control_fails_the_run(plan: Plan) -> None:
    rows = rejections(plan)
    rows[-1] = replace(rows[-1], reviewer_accepts=False)
    report = evaluate(plan, rows)
    assert report.counts == Counts(115, 0, 0)
    assert report.rejected_controls == ("control-7",)
    assert not report.within_limit
    record = Calibration("custodian", "producer", report)
    assert Calibration.decode(record.encode(), record.digest) == record


def test_require_exact_complete_pairs(plan: Plan) -> None:
    rows = rejections(plan)
    extra = replace(rows[0], case_id="common-flipped_sign-0")
    for invalid in (
        rows[:-1],
        rows + [rows[0]],
        rows + [extra],
        [extra, *rows[1:]],
        [replace(rows[0], reviewer_accepts=0), *rows[1:]],  # type: ignore[arg-type]
        [replace(rows[0], producer_accepts=None), *rows[1:]],  # type: ignore[arg-type]
    ):
        with pytest.raises(ValueError):
            evaluate(plan, invalid)


def test_report_cannot_be_relabelled_with_stricter_confidence(plan: Plan) -> None:
    relaxed = replace(plan, confidence=Fraction(3, 5))
    assert relaxed.samples == plan.samples

    def one_error(design: Plan) -> list[Decision]:
        rows = rejections(design)
        rows[0] = replace(rows[0], reviewer_accepts=True)
        return rows

    report = evaluate(relaxed, one_error(relaxed))
    assert report.within_limit
    assert not evaluate(plan, one_error(plan)).within_limit
    with pytest.raises(ValueError, match="different plan"):
        replace(report, plan=plan)


def test_unit_labels_must_be_valid_unicode(plan: Plan) -> None:
    first, *rest = plan.cases
    valid = replace(first, unit_id="unit-\U0001f331")
    assert replace(plan, cases=(valid, *rest)).digest != plan.digest
    malformed = replace(first, unit_id="unit-\ud83c\udf31")
    with pytest.raises(ValueError):
        replace(plan, cases=(malformed, *rest))


def test_retained_report_repeats_the_evaluation(plan: Plan) -> None:
    rows = rejections(plan)
    record = Calibration("custodian", "producer", evaluate(plan, rows))
    data = record.encode()
    assert Calibration.decode(data, record.digest) == record
    # Decision order cannot change the retained digest.
    replay = replace(record, report=evaluate(plan, reversed(rows)))
    assert replay.digest == record.digest
    failed = replace(
        record, report=evaluate(plan, [replace(r, reviewer_accepts=True) for r in rows])
    )
    assert not Calibration.decode(failed.encode(), failed.digest).report.within_limit
    with pytest.raises(ValueError, match="calibration"):
        Calibration.decode(data, failed.digest)
    # A digest only proves which bytes were kept. The totals must also follow
    # from the frozen plan and decisions.
    accepted, rejected = b'"false_acceptances":115', b'"false_acceptances":0'
    for before, after in (
        (accepted, rejected),
        (b'"upper_bound":"1"', b'"upper_bound":"1/4"'),
        (b'"seed":"demo"', b'"seed":"other"'),
        (b'"custodian":"custodian"', b'"custodian":"producer"'),
        (b"calibration-v1", b"calibration-v2"),
        (b"{", b" {"),
    ):
        forged = failed.encode().replace(before, after)
        assert forged != failed.encode()
        with pytest.raises(ValueError, match="calibration"):
            Calibration.decode(forged, sha256(forged).hexdigest())


def test_drill_requires_every_check() -> None:
    checks = (("outside_scope_held", True), ("over_limit_held", True))
    drill = Drill(DrillKind.DENIAL, "scope", "v1", "operator", checks)
    assert drill.passed and Drill.decode(drill.encode(), drill.digest) == drill
    failed = replace(drill, checks=(checks[0], ("over_limit_held", False)))
    assert not Drill.decode(failed.encode(), failed.digest).passed
    for invalid in ((), checks[:1], checks[::-1]):
        with pytest.raises(ValueError, match="every required check"):
            replace(drill, checks=invalid)
    with pytest.raises(ValueError, match="every required check"):
        replace(drill, kind=DrillKind.RECOVERY)
    forged = failed.encode().replace(b"false", b"1")
    with pytest.raises(ValueError, match="drill"):
        Drill.decode(forged, sha256(forged).hexdigest())
