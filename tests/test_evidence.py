from dataclasses import replace
from math import nan

import pytest

from prima_cell_kg.evidence import Claim, Report, Scope, Stance, classify, group_reports

BASE = Scope(
    "alpha",
    "beta",
    "regulates",
    "rest",
    "binding",
    "native",
    "native",
    "constant",
    "activity",
)
INHIBITION = Claim(BASE, -1)
ACTIVATION = Claim(BASE, 1)


def test_comparable_effects() -> None:
    assert classify(INHIBITION, INHIBITION, exclusive=True) == Stance.SUPPORT
    assert classify(INHIBITION, ACTIVATION, exclusive=True) == Stance.OPPOSITION
    assert classify(INHIBITION, ACTIVATION, exclusive=False) is None
    for field in vars(BASE):
        other = replace(BASE, **{field: "different"})
        assert classify(INHIBITION, Claim(other, 1), exclusive=True) is None
    with pytest.raises(ValueError):
        Claim(BASE, 0)


@pytest.mark.parametrize(
    "placeholder", ["unknown", "WITHHELD", "inapplicable", "unreported"]
)
def test_missing_detail_never_establishes_exclusivity(placeholder: str) -> None:
    for field in vars(BASE):
        scope = replace(BASE, **{field: placeholder})
        assert classify(Claim(scope, 1), Claim(scope, -1), exclusive=True) is None


def test_precision() -> None:
    for extent, stance in [(0.04, Stance.NULL), (0.4, Stance.INCONCLUSIVE)]:
        assert (
            classify(
                INHIBITION,
                INHIBITION,
                exclusive=True,
                null_interval=(-extent, extent),
                equivalence=(-0.1, 0.1),
            )
            == stance
        )
    assert (
        classify(ACTIVATION, ACTIVATION, exclusive=True, null_interval=(-0.01, 0.01))
        == Stance.INCONCLUSIVE
    )
    for invalid in [(0.5, -0.5), (nan, 0.1)]:
        with pytest.raises(ValueError):
            classify(INHIBITION, INHIBITION, exclusive=True, null_interval=invalid)


def test_grouping_is_order_independent() -> None:
    original = Report("original", Stance.SUPPORT, frozenset({"a"}))
    duplicate = replace(original, stable_id="mirror")
    conflict = replace(original, stable_id="contrary", stance=Stance.OPPOSITION)
    citation = Report("citation", Stance.SUPPORT, frozenset())
    rows = [original, duplicate, conflict, citation]
    result = group_reports(rows)
    assert result == group_reports(rows[::-1])
    assert [group.stance for group in result.groups] == [Stance.CONFLICT]
    assert result.unknown == ("citation",)
    assert result.sensitivity_bounds == (0, 1)
    with pytest.raises(ValueError):
        group_reports([original, original])


def test_pools_do_not_bridge_independent_observations() -> None:
    first = Report("first", Stance.SUPPORT, frozenset({"a"}))
    second = Report("second", Stance.OPPOSITION, frozenset({"b"}))
    pooled = Report("pooled", Stance.SUPPORT, frozenset({"a", "b"}))
    assert len(group_reports([pooled]).groups) == 1
    for singles in ([first], [second], [first, second]):
        result = group_reports([pooled, *singles])
        assert result.groups == group_reports(singles).groups
        assert result.overlapping == ("pooled",)
    other = Report("other", Stance.SUPPORT, frozenset({"b", "c"}))
    result = group_reports([pooled, other])
    assert not result.groups
    assert result.overlapping == ("other", "pooled")


def test_multisample_overlap() -> None:
    first = Report("first", Stance.SUPPORT, frozenset({"a1", "a2"}))
    second = Report("second", Stance.OPPOSITION, frozenset({"b1", "b2"}))
    pooled = Report("pooled", Stance.SUPPORT, first.units | second.units)
    assert (
        group_reports([first, second, pooled]).groups
        == group_reports([first, second]).groups
    )


def test_nested_and_partial_overlap_with_an_independent_group() -> None:
    rows = [
        Report(key, Stance.SUPPORT, frozenset(key))
        for key in ("ab", "bc", "abc", "abcd", "d", "e")
    ]
    result = group_reports(rows)
    assert result == group_reports(list(reversed(rows)))
    assert result.overlapping == ("ab", "abc", "abcd", "bc")
    assert [g.units for g in result.groups] == [("d",), ("e",)]


def test_invalid_scope_and_precision_cannot_establish_a_vote() -> None:
    with pytest.raises(ValueError):
        replace(BASE, readout=" activity")
    with pytest.raises(ValueError):
        classify(ACTIVATION, INHIBITION, exclusive=True, equivalence=(-1, 1))
    with pytest.raises(ValueError):
        classify(ACTIVATION, ACTIVATION, exclusive=True, null_interval=(False, True))
    with pytest.raises(ValueError):
        Report("id", Stance.SUPPORT, frozenset({" a"}))


def test_inconclusive_subset_still_precedes_a_pool() -> None:
    subset = Report("single", Stance.INCONCLUSIVE, frozenset({"a"}))
    pooled = Report("pooled", Stance.SUPPORT, frozenset({"a", "b"}))
    result = group_reports([pooled, subset])
    assert result.groups == group_reports([subset]).groups
    assert result.overlapping == ("pooled",)


def test_null_test_outside_equivalence_is_not_directional() -> None:
    assert (
        classify(
            ACTIVATION,
            ACTIVATION,
            exclusive=True,
            null_interval=(0.5, 0.9),
            equivalence=(-0.1, 0.1),
        )
        == Stance.INCONCLUSIVE
    )
    assert (
        classify(INHIBITION, ACTIVATION, exclusive=True, null_interval=(0.5, 0.9))
        is None
    )
