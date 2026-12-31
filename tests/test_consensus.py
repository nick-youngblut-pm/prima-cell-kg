"""Known-answer checks on selected synthetic reports, without PostgreSQL."""

from dataclasses import replace
from decimal import Decimal
from fractions import Fraction

import pytest

from prima_cell_kg.consensus import Consensus, _Metadata, _score
from prima_cell_kg.evidence import Report, Stance
from tests.test_evidence_fixture import DATA, EXPECTED, lineage


def _metadata(key: str) -> _Metadata:
    report = DATA["reports"][key]
    claim = DATA["claims"][report["claim"]]
    return _Metadata(
        key,
        report["claim"],
        claim["regulator"],
        claim["target"],
        "protein",
        "protein",
        DATA["predicate"]["id"],
        claim["context"],
        "specified",
        True,
        1 if claim["sign"] == "activate" else -1,
        DATA["predicate"]["mechanism"],
        DATA["proteins"][claim["regulator"]]["state"],
        DATA["proteins"][claim["target"]]["state"],
        DATA["contexts"][claim["context"]]["condition"],
        DATA["predicate"]["readout"],
        "observed",
        "assay-v1",
        "pass",
        Decimal("-0.1") if "null_ci95" in report else None,
        Decimal("0.1") if "null_ci95" in report else None,
        report.get("origin", report.get("paper")),
        report["source"],
    )


def _reports(*keys: str) -> dict[str, Report]:
    classified = {"weak": Stance.INCONCLUSIVE, "precise": Stance.NULL}
    result = {}
    for key in keys:
        row = DATA["reports"][key]
        units = (
            frozenset(path[-1] for path in lineage(row["origin"]))
            if "origin" in row
            else frozenset()
        )
        result[key] = Report(key, classified.get(key, Stance.SUPPORT), units)
    return result


@pytest.mark.parametrize("name", ["default", "holdout"])
def test_hand_counted_snapshot(name: str) -> None:
    snapshot = EXPECTED["snapshots"][name]
    reports = _reports(*snapshot["authorized"])
    selected = [_metadata(key) for key in reports]
    results = _score(selected, reports)
    assert results == _score(selected[::-1], reports)
    assert [r.assertion_id for r in results] == sorted(
        {m.assertion_id for m in selected}
    )
    assert {row.evidence_id for r in results for row in r.inputs} == reports.keys()
    by_id = {r.assertion_id: r for r in results}
    for answer in snapshot["answers"]:
        expected = EXPECTED["answers"][answer]
        r = by_id[expected["claim"]]
        assert [r.support, r.opposition, r.qualified_null, r.unresolved] == expected[
            "counts"
        ]
        assert [
            str(f) if f is not None else "undefined" for f in r.fractions
        ] == expected["fractions"]
        assert r.eligible == expected["eligible"]
        assert r.informative == expected["informative"]
        assert r.voting == expected["voting"]
        assert r.inconclusive == len(expected["inconclusive"])
        assert r.unknown_origin == len(expected["publication_only"])
        assert not r.excluded  # The audit-only held-out count is outside the selection.
    assert by_id["reverse"].replication == "unassessed"
    assert by_id["up"].replication == "multiple_estimates"
    if name == "default":
        rows = {row.evidence_id: row for row in by_id["up"].inputs}
        assert rows["original"].group_id == rows["repeat"].group_id
        assert rows["contrary"].stance == "opposition"
        assert rows["mention"].stance is rows["mention"].group_id is None
        down = {row.evidence_id: row for row in by_id["down"].inputs}
        assert "mention" not in down
        assert {k for k, row in down.items() if row.outcome == "comparison_only"} == {
            "precise",
            "weak",
        }
        assert by_id["next"].replication == "unassessed"


def _fits(*reports: Report) -> Consensus:
    metadata = [
        replace(_metadata("original"), evidence_id=r.stable_id) for r in reports
    ]
    (result,) = _score(metadata, {r.stable_id: r for r in reports})
    return result


def test_repeated_fits_and_pools() -> None:
    a = Report("a", Stance.SUPPORT, frozenset({"a"}))
    b = Report("b", Stance.SUPPORT, frozenset({"b"}))
    pool = Report("pool", Stance.SUPPORT, a.units | b.units)
    for single in (a, pool):
        first = _fits(single)
        assert first.voting == 1 and first.replication == "unassessed"
        assert first.fractions == (Fraction(1),) + (Fraction(0),) * 3
    repeated = replace(a, stable_id="again")
    assert _fits(a, repeated, pool).voting == 1
    result = _fits(a, b, pool)
    assert result.support == result.voting == 2
    assert result.overlapping == 1 and result.unknown_origin == 0
    assert result.inputs[-1].group_id is result.inputs[-1].stance is None
    other = replace(pool, stable_id="other", units=frozenset({"b", "c"}))
    ambiguous = _fits(other, pool)
    assert ambiguous.overlapping == 2
    assert ambiguous.fractions == (None,) * 4


def test_filter_before_grouping_and_comparison() -> None:
    reports = _reports("original", "repeat", "mention", "contrary", "precise")
    selected = [
        replace(_metadata("original"), quality_rule="unknown"),
        replace(_metadata("repeat"), predicate="inferred_to_regulate"),
        _metadata("mention"),
        _metadata("contrary"),
        replace(_metadata("precise"), margin_high=Decimal(1)),
    ]
    down, up = _score(selected, reports)
    assert down.support == 1 and not down.opposition
    assert up.excluded == 3 and up.unknown_origin == 1 and not up.eligible
    assert all(row.group_id is row.stance is None for row in up.inputs)
    assert up.fractions == (None,) * 4
    with pytest.raises(ValueError):
        _score(selected + selected[:1], reports)
    with pytest.raises(ValueError):
        _score(selected[:-1], reports)


@pytest.mark.parametrize(
    "observation",
    [
        replace(_metadata("contrary"), mechanism=None),
        replace(_metadata("contrary"), target_state=None),
        replace(_metadata("contrary"), source_state="altered"),
        replace(_metadata("contrary"), conditions="other"),
        replace(_metadata("contrary"), scope_id="pulse"),
        replace(_metadata("contrary"), target="gamma"),
    ],
)
def test_incomparable_signs(observation: _Metadata) -> None:
    results = _score(
        [observation, _metadata("original")], _reports("original", "contrary")
    )
    assert all(r.support == r.voting == 1 for r in results)


def test_unknown_scope_and_unknown_origins_cannot_authorize_comparisons() -> None:
    reports = _reports("original", "contrary")
    metadata = [_metadata(key) for key in reports]
    results = _score([replace(m, scope_state="unknown") for m in metadata], reports)
    assert all(r.excluded == 1 and not r.voting for r in results)
    results = _score([replace(m, exact_scope=False) for m in metadata], reports)
    assert all(r.excluded == 1 and not r.voting for r in results)
    results = _score([replace(m, source_state="Withheld") for m in metadata], reports)
    assert all(r.support == r.voting == 1 for r in results)
    reports["original"] = replace(reports["original"], units=frozenset())
    down, up = _score(metadata, reports)
    assert down.support == down.voting == 1
    assert up.unknown_origin == 1 and not up.voting


def test_unresolved_overlap_cannot_cast_an_opposite_sign_vote() -> None:
    reports = _reports("original", "repeat", "contrary")
    reports["original"] = replace(reports["original"], units=frozenset({"a", "d"}))
    reports["repeat"] = replace(reports["repeat"], units=frozenset({"a", "b"}))
    selected = [
        _metadata("original"),
        _metadata("repeat"),
        _metadata("contrary"),
    ]
    down, up = _score(selected, reports)
    assert up.overlapping == down.overlapping == 2
    assert up.opposition == up.voting == down.support == down.voting == 1


def test_replay_binds_both_sources_without_counting_reporters() -> None:
    reports = _reports("original", "repeat")
    first = _metadata("original")
    mirror = _metadata("repeat")
    (answer,) = _score([first, mirror], reports)
    assert answer.support == answer.voting == 1
    for changed in (
        replace(mirror, reporting_id=first.reporting_id),
        replace(mirror, origin_id=first.origin_id),
    ):
        (replay,) = _score([first, changed], reports)
        assert replay.inputs == answer.inputs
        assert replay.input_sha256 != answer.input_sha256


@pytest.mark.parametrize("assessment", ["fail", "unavailable"])
def test_quality_requires_explicit_pass_before_comparison(assessment: str) -> None:
    reports = _reports("original", "contrary")
    selected = [
        _metadata("original"),
        replace(_metadata("contrary"), quality_assessment=assessment),
    ]
    down, up = _score(selected, reports)
    assert down.excluded == 1 and not down.voting
    assert down.inputs[0].group_id is down.inputs[0].stance is None
    assert up.support == up.voting == 1 and not up.opposition


def test_one_assertion_cannot_mix_eligible_assays() -> None:
    reports = _reports("original", "second")
    second = replace(_metadata("second"), conditions="stimulated")
    for metadata in ([_metadata("original"), second], [second, _metadata("original")]):
        with pytest.raises(ValueError, match="Mixed readouts or conditions"):
            _score(metadata, reports)


@pytest.mark.parametrize(
    "second",
    [
        replace(_metadata("second"), readout="other"),
        replace(_metadata("second"), conditions="unreported"),
        replace(
            _metadata("second"), conditions="stimulated", quality_assessment="fail"
        ),
    ],
)
def test_ineligible_assay_cannot_block_the_snapshot(second: _Metadata) -> None:
    reports = _reports("original", "second")
    for metadata in ([_metadata("original"), second], [second, _metadata("original")]):
        (result,) = _score(metadata, reports)
        assert result.support == result.voting == result.excluded == 1


def test_inconclusive_query_can_still_have_independent_opposition() -> None:
    reports = _reports("weak", "contrary")
    selected = [_metadata(k) for k in reports]
    down, up = _score(selected, reports)
    assert up.inconclusive == up.opposition == up.voting == 1
    assert down.support == down.voting == 1
    assert _score(selected[::-1], reports) == (down, up)


@pytest.mark.parametrize("status", ["inferred", "hypothesis"])
def test_only_observed_effects_vote_on_regulation(status: str) -> None:
    reports = _reports("original", "contrary")
    if status == "hypothesis":
        reports["original"] = replace(reports["original"], stance=Stance.INCONCLUSIVE)
    selected = [
        replace(_metadata("original"), epistemic_status=status),
        _metadata("contrary"),
    ]
    down, up = _score(selected, reports)
    assert up.excluded == 1 and not up.eligible
    assert down.support == down.voting == 1 and not down.opposition


def test_comparable_signs_share_one_observation_partition() -> None:
    reports = _reports("original", "repeat", "second", "contrary")
    for report, units in zip(reports.values(), ("ab", "bc", "d", "a"), strict=True):
        reports[report.stable_id] = replace(report, units=frozenset(units))
    selected = [_metadata(k) for k in reports]
    down, up = _score(selected, reports)
    assert _score(selected[::-1], reports) == (down, up)
    assert up.support == down.opposition == 2
    assert down.support == up.opposition == 1
    assert down.overlapping == up.overlapping == 1
    assert {r.group_id for r in up.inputs} == {r.group_id for r in down.inputs}
    assert [r.evidence_id for r in up.inputs if r.outcome == "overlapping"] == [
        "original"
    ]


def test_conflicting_support_does_not_transfer_as_clean_opposition() -> None:
    reports = _reports("original", "precise", "contrary")
    reports["precise"] = replace(reports["precise"], units=reports["original"].units)
    selected = [_metadata(k) for k in reports]
    down, up = _score(selected, reports)
    assert _score(selected[::-1], reports) == (down, up)
    assert up.unresolved == up.opposition == 1
    assert down.support == down.voting == 1 and not down.opposition
    assert down.excluded == 1


@pytest.mark.parametrize("stance", [Stance.SUPPORT, Stance.NULL])
def test_disputed_support_still_conflicts_with_a_local_vote(stance: Stance) -> None:
    reports = _reports("original", "contrary", "precise")
    own = _metadata("original")
    if stance == Stance.NULL:
        own = replace(own, margin_low=Decimal("-0.1"), margin_high=Decimal("0.1"))
    reports["original"] = replace(reports["original"], stance=stance)
    for key in ("precise", "contrary"):
        reports[key] = replace(reports[key], units=reports["original"].units)
    selected = [
        own,
        _metadata("contrary"),
        replace(_metadata("precise"), assertion_id="down", sign=-1),
    ]
    results = _score(selected, reports)
    assert _score(selected[::-1], reports) == results
    for result in results:
        assert result.unresolved == result.voting == 1
        assert result.informative == result.excluded == 0


@pytest.mark.parametrize("other", ["precise", "weak"])
def test_shared_partition_records_nonvoting_comparisons(other: str) -> None:
    reports = _reports("contrary", other)
    reports["contrary"] = replace(reports["contrary"], units=frozenset({"a", "b"}))
    reports[other] = replace(reports[other], units=frozenset({"a"}))
    selected = [_metadata(k) for k in reports]
    down, up = _score(selected, reports)
    assert _score(selected[::-1], reports) == (down, up)
    assert down.overlapping == up.overlapping == 1
    assert down.eligible == down.excluded == up.opposition == 0
    rows = {r.evidence_id: r for r in down.inputs}
    assert rows["contrary"].outcome == "overlapping"
    assert rows[other].outcome == "comparison_only"
    assert rows[other].group_id is rows[other].stance is None
    selected[1] = replace(selected[1], reporting_id="another")
    assert _score(selected, reports)[0].input_sha256 != down.input_sha256


@pytest.mark.parametrize(
    ("source", "target"), [("protein", "gene"), ("small_molecule", "protein")]
)
def test_exclusivity_requires_two_proteins(source: str, target: str) -> None:
    reports = _reports("original", "contrary")
    selected = [
        replace(_metadata(k), source_kind=source, target_kind=target) for k in reports
    ]
    results = _score(selected, reports)
    assert _score(selected[::-1], reports) == results
    assert all(r.support == r.voting == len(r.inputs) == 1 for r in results)


def test_same_sample_null_does_not_reverse() -> None:
    reports = _reports("contrary", "precise")
    reports["precise"] = replace(reports["precise"], units=reports["contrary"].units)
    selected = [_metadata(k) for k in reports]
    down, up = _score(selected, reports)
    assert _score(selected[::-1], reports) == (down, up)
    assert up.unresolved == up.voting == down.support == down.voting == 1
    null = next(row for row in down.inputs if row.evidence_id == "precise")
    assert null.outcome == "comparison_only"
    assert null.group_id is null.stance is None


def test_digest_binds_samples_without_group_ids() -> None:
    reports = _reports("contrary", "weak")
    reports["contrary"] = replace(reports["contrary"], units=frozenset({"a", "b"}))
    reports["weak"] = replace(reports["weak"], units=frozenset({"a", "c"}))
    selected = [_metadata(k) for k in reports]
    before = _score(selected, reports)
    reports["weak"] = replace(reports["weak"], units=frozenset({"b", "c"}))
    after = _score(selected, reports)
    for first, second in zip(before, after, strict=True):
        assert first.inputs == second.inputs
        assert all(row.group_id is row.stance is None for row in first.inputs)
        assert first.input_sha256 != second.input_sha256
