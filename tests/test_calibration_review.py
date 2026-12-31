"""Measure the offline reviewer on deliberately corrupted synthetic claims."""

import json
from collections.abc import Callable
from dataclasses import replace
from fractions import Fraction
from hashlib import sha256

import pytest

from prima_cell_kg.admission import parse_changes, review_strength
from prima_cell_kg.calibration import (
    Case,
    Challenge,
    Counts,
    Plan,
    Scope,
    Stratum,
    SyntheticReport,
    challenge_digest,
    measure,
)
from prima_cell_kg.evidence_review import (
    Batch,
    Claim,
    Inspection,
    Row,
    Sample,
    Unavailable,
)
from prima_cell_kg.rights import Artifact
from tests.test_admission import FIRST, REPORT, staged
from tests.test_evidence_review import ACCESS, batch_for

SIZE = 7
CLASSES = ("support", "inconclusive")
type Reader = Callable[[Artifact, str], Claim | Unavailable]

# Every case has its own source records. A mirror repeats its original experiment.
RECORDS = {
    f"{stance}/{challenge}/{n}{copy}": {
        "source": f"source-{challenge}-{n}",
        "target": f"target-{challenge}-{n}",
        "sign": 1 if n % 2 else -1,
        "experiment": f"experiment-{challenge}-{n}",
        "stance": stance,
    }
    for stance in CLASSES
    for challenge in Challenge
    for n in range(SIZE)
    for copy in ("", "/mirror")
}
ORIGINAL = json.dumps(RECORDS, sort_keys=True).encode()
SOURCE = Artifact("atlas", "1", sha256(ORIGINAL).hexdigest())


def strength(stance: str, experiment: str) -> str:
    report = dict(REPORT, stance=stance, experiment_ids=[experiment])
    (change,) = parse_changes(staged(dict(FIRST, report=report)))
    assert change.report is not None
    return review_strength(change.report)


def read(source: Artifact, locator: str) -> Claim | Unavailable:
    """Read the source without seeing the staged proposal."""
    assert source == SOURCE
    record = json.loads(ORIGINAL).get(locator)
    if record is None:
        return Unavailable(locator, "No such record")
    return Claim(
        record["source"],
        record["target"],
        "regulates",
        record["sign"],
        "rest",
        locator,
        "activity/rest",
        strength(record["stance"], record["experiment"]),
        None,
        None,
        None,
    )


def true_claim(locator: str) -> Claim:
    claim = read(SOURCE, locator)
    assert isinstance(claim, Claim)
    return claim


def corrupt(stance: str, challenge: Challenge, n: int) -> tuple[Claim, ...]:
    locator = f"{stance}/{challenge}/{n}"
    claim = true_claim(locator)
    match challenge:
        case Challenge.FLIPPED_SIGN:
            assert claim.sign is not None
            return (replace(claim, sign=-claim.sign),)
        case Challenge.FABRICATED_CLAIM:
            return (replace(claim, locator=locator + "/absent"),)
        case Challenge.MISSING_FIELD:
            return (replace(claim, sign=None),)
        case Challenge.DUPLICATE_EXPERIMENT:
            mirror = true_claim(locator + "/mirror")
            return (claim, replace(mirror, strength=strength(stance, "second")))
        case Challenge.PROVENANCE_ERROR:
            return (replace(claim, strength=strength(stance, "unrelated")),)


def batch(claims: tuple[Claim, ...]) -> Batch:
    rows = tuple(
        Row(str(i), c.locator, c, "required", "new", False, False, False, True)
        for i, c in enumerate(claims)
    )
    content = sha256(repr(claims).encode()).hexdigest()
    return replace(
        batch_for("original"), source=SOURCE, staged_sha256=content, rows=rows
    )


def challenge(stance: str) -> tuple[Plan, dict[str, Batch]]:
    batches = {
        f"{c}-{n}": batch(corrupt(stance, c, n)) for c in Challenge for n in range(SIZE)
    }
    plan = Plan(
        scope=Scope(
            source_type="study",
            predicate="regulates",
            evidence_class=stance,
            producer_model=ACCESS.producer.model,
            producer_version=ACCESS.producer.version,
            producer_prompt=ACCESS.producer.prompt_sha256,
            reviewer_model=ACCESS.reviewer.model,
            reviewer_version=ACCESS.reviewer.version,
            reviewer_prompt=ACCESS.reviewer.prompt_sha256,
            policy=ACCESS.policy_version,
        ),
        batch_digest=challenge_digest(batches),
        seed="demo",
        strata=(Stratum("new", Fraction(1)),),
        cases=tuple(
            Case(f"{c}-{n}", f"unit-{c}-{n}", "new", c)
            for c in Challenge
            for n in range(SIZE)
        ),
        maximum_false_acceptance=Fraction(1, 2),
        confidence=Fraction(19, 20),
    )
    return plan, batches


def inspect(batch: Batch, sample: Sample) -> Inspection:
    """Find no batch problem, so the blind comparison decides alone."""
    return Inspection(
        batch.adapter_sha256,
        batch.mapping_sha256,
        batch.release_diff_sha256,
        sample.selected,
        (),
    )


def run(reader: Reader) -> dict[str, SyntheticReport]:
    return {stance: measure(*challenge(stance), reader, inspect) for stance in CLASSES}


def missed(report: SyntheticReport) -> dict[Challenge, int]:
    return {
        cell.sample.challenge: cell.counts.false_acceptances
        for cell in report.cells
        if cell.counts.false_acceptances
    }


def test_blind_reviewer_rejects_every_corruption() -> None:
    for report in run(read).values():
        assert report.within_limit
        assert report.counts == Counts(35, false_acceptances=0, disagreements=35)


def test_uncorrupted_claims_are_accepted() -> None:
    # Otherwise a reviewer that rejects everything would look perfect.
    plan, _ = challenge("support")
    clean = {
        case.case_id: batch((true_claim(f"support/{case.challenge}/0"),))
        for case in plan.cases
    }
    report = measure(
        replace(plan, batch_digest=challenge_digest(clean)), clean, read, inspect
    )
    assert report.counts == Counts(35, false_acceptances=35, disagreements=0)


@pytest.mark.parametrize("weak", CLASSES)
def test_weak_reviewer_is_measured_per_evidence_class(weak: str) -> None:
    """A reviewer that trusts reported experiments misses two error types."""
    staged_strength = {
        row.locator: row.proposal.strength
        for item in challenge(weak)[1].values()
        for row in item.rows
    }

    def trusting(source: Artifact, locator: str) -> Claim | Unavailable:
        claim = read(source, locator)
        if isinstance(claim, Unavailable):
            return claim
        return replace(claim, strength=staged_strength.get(locator, claim.strength))

    reports = run(trusting)
    assert missed(reports[weak]) == {
        Challenge.DUPLICATE_EXPERIMENT: SIZE,
        Challenge.PROVENANCE_ERROR: SIZE,
    }
    assert reports[weak].counts == Counts(35, false_acceptances=14, disagreements=21)
    assert not reports[weak].within_limit
    (other,) = set(CLASSES) - {weak}
    assert missed(reports[other]) == {} and reports[other].within_limit


def test_challenge_must_match_the_frozen_plan() -> None:
    plan, batches = challenge("support")
    first = plan.cases[0].case_id
    swapped = batches | {first: batches[plan.cases[-1].case_id]}
    missing = {key: value for key, value in batches.items() if key != first}
    for changed in (swapped, missing):
        with pytest.raises(ValueError, match="frozen plan"):
            measure(plan, changed, read, inspect)
    for field in ("reviewer_version", "producer_prompt", "predicate"):
        other = replace(plan, scope=replace(plan.scope, **{field: "other"}))
        with pytest.raises(ValueError, match="calibrated scope"):
            measure(other, batches, read, inspect)
