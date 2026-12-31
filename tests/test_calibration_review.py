"""Measure the offline reviewer on deliberately corrupted synthetic claims."""

import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from fractions import Fraction
from hashlib import sha256

import pytest

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.admission import parse_changes, review_strength
from prima_cell_kg.calibration import (
    Absent,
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
from tests.test_adapter_validation import implementation
from tests.test_admission import FIRST, REPORT, staged
from tests.test_evidence_review import BATCH
from tests.test_snapshot import POLICY

SIZE = 7
STANCES = ("support", "inconclusive")
type Reader = Callable[[Artifact, str], Claim | Unavailable]


def with_experiment(claim: Claim, name: str) -> Claim:
    report = json.loads(claim.strength) | {"experiment_ids": [name]}
    encoded = json.dumps(report, sort_keys=True, separators=(",", ":"))
    return replace(claim, strength=encoded)


def inspect(batch: Batch, sample: Sample) -> Inspection:
    """Find no batch problem, so the blind comparison decides alone."""
    return Inspection(
        batch.adapter_sha256,
        batch.mapping_sha256,
        batch.release_diff_sha256,
        sample.selected,
        (),
    )


@dataclass(frozen=True)
class Exam:
    """One custodian's challenge for the evidence class of an example claim."""

    plan: Plan
    batches: dict[str, Batch]
    adapter: Adapter
    source: Artifact
    original: bytes

    def read(self, source: Artifact, locator: str) -> Claim | Unavailable:
        """Read the source without seeing the staged proposal."""
        assert source == self.source
        record = json.loads(self.original).get(locator)
        if record is None:
            return Absent(locator, "No such record")
        return Claim(**record)

    def run(self, reader: Reader | None = None) -> SyntheticReport:
        return measure(
            self.plan, self.batches, self.adapter, reader or self.read, inspect
        )


def exam(example: Batch, claim: Claim, adapter: Adapter) -> Exam:
    # Every case has its own records. A mirror repeats its original experiment.
    truth = {
        f"{name}/{n}{copy}": with_experiment(
            replace(
                claim,
                source_id=f"source-{name}-{n}",
                target_id=f"target-{name}-{n}",
                sign=1 if n % 2 else -1,
                locator=f"{name}/{n}{copy}",
            ),
            f"experiment-{name}-{n}",
        )
        for name in (*Challenge, "control")
        for n in range(SIZE)
        for copy in ("", "/mirror")
    }
    original = json.dumps({k: asdict(v) for k, v in truth.items()}).encode()
    source = Artifact("hidden", "1", sha256(original).hexdigest())

    def corrupt(challenge: Challenge, n: int) -> tuple[Claim, ...]:
        correct = truth[f"{challenge}/{n}"]
        match challenge:
            case Challenge.FLIPPED_SIGN:
                assert correct.sign is not None
                return (replace(correct, sign=-correct.sign),)
            case Challenge.FABRICATED_CLAIM:
                return (replace(correct, locator=correct.locator + "/absent"),)
            case Challenge.MISSING_FIELD:
                return (replace(correct, sign=None),)
            case Challenge.DUPLICATE_EXPERIMENT:
                mirror = truth[f"{challenge}/{n}/mirror"]
                return (correct, with_experiment(mirror, "second"))
            case Challenge.PROVENANCE_ERROR:
                return (with_experiment(correct, "unrelated"),)

    def batch(*claims: Claim) -> Batch:
        return replace(
            example,
            source=source,
            staged_sha256=sha256(repr(claims).encode()).hexdigest(),
            adapter_sha256=adapter.digest,
            previous_records=(),
            rows=tuple(
                Row(str(i), c.locator, c, "required", "new", False, False, False, True)
                for i, c in enumerate(claims)
            ),
        )

    controls = {f"control-{n}": batch(truth[f"control/{n}"]) for n in range(SIZE)}
    batches = controls | {
        f"{c}-{n}": batch(*corrupt(c, n)) for c in Challenge for n in range(SIZE)
    }
    plan = Plan(
        scope=Scope.of(
            json.loads(claim.strength),
            claim.predicate,
            example.access,
            adapter.rules_sha256,
            POLICY,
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
        controls=tuple(controls),
    )
    return Exam(plan, batches, adapter, source, original)


@pytest.fixture(scope="module")
def exams() -> dict[str, Exam]:
    adapter = implementation(BATCH)
    found = {}
    for stance in STANCES:
        report = dict(REPORT, stance=stance, experiment_ids=["one"])
        (change,) = parse_changes(staged(dict(FIRST, report=report)))
        assert change.report is not None
        claim = Claim(
            source_id="x",
            target_id="y",
            predicate="regulates",
            sign=1,
            scope="rest",
            locator="alpha",
            caveats="activity/rest",
            strength=review_strength(change.report),
            mechanism=None,
            source_state=None,
            target_state=None,
        )
        found[stance] = exam(BATCH, claim, adapter)
    assert len({e.plan.scope.evidence_class for e in found.values()}) == 2
    return found


def test_blind_reviewer_rejects_every_corruption(exams: dict[str, Exam]) -> None:
    for item in exams.values():
        report = item.run()
        assert report.counts == Counts(35, false_acceptances=0, disagreements=35)
        assert report.rejected_controls == () and report.within_limit


@pytest.mark.parametrize("weak", STANCES)
def test_weak_reviewer_is_measured_per_evidence_class(
    exams: dict[str, Exam], weak: str
) -> None:
    """A reviewer that trusts reported experiments misses two error types."""
    reported = {
        row.locator: row.proposal.strength
        for batch in exams[weak].batches.values()
        for row in batch.rows
    }

    def trusting(item: Exam, claim: Claim | Unavailable) -> Claim | Unavailable:
        if isinstance(claim, Unavailable) or item is not exams[weak]:
            return claim
        return replace(claim, strength=reported.get(claim.locator, claim.strength))

    def run(item: Exam) -> SyntheticReport:
        return item.run(lambda source, loc: trusting(item, item.read(source, loc)))

    report = run(exams[weak])
    assert {
        cell.sample.challenge: cell.counts.false_acceptances
        for cell in report.cells
        if cell.counts.false_acceptances
    } == {Challenge.DUPLICATE_EXPERIMENT: SIZE, Challenge.PROVENANCE_ERROR: SIZE}
    assert report.counts == Counts(35, false_acceptances=14, disagreements=21)
    assert not report.within_limit
    (other,) = set(STANCES) - {weak}
    assert run(exams[other]).within_limit


def test_outage_is_never_a_pass(exams: dict[str, Exam]) -> None:
    item = exams["support"]

    def down(source: Artifact, locator: str) -> Claim | Unavailable:
        return Unavailable(locator, "model outage")

    def losing(source: Artifact, locator: str) -> Claim | Unavailable:
        # Claiming that a real record is absent also answers nothing.
        return Absent(locator, "No such record")

    def fails_once(lost: str) -> Reader:
        return lambda source, locator: (
            down(source, locator) if locator == lost else item.read(source, locator)
        )

    for reader in (
        down,
        losing,
        fails_once("flipped_sign/0"),
        fails_once("fabricated_claim/0/absent"),
        fails_once("control/0"),
    ):
        with pytest.raises(ValueError, match="Reviewer unavailable"):
            item.run(reader)


def test_reviewer_that_rejects_everything_fails(exams: dict[str, Exam]) -> None:
    item = exams["support"]

    def contrary(source: Artifact, locator: str) -> Claim | Unavailable:
        claim = item.read(source, locator)
        if isinstance(claim, Unavailable):
            return claim
        return replace(claim, caveats="disputed")

    report = item.run(contrary)
    assert report.counts.false_acceptances == 0
    assert report.rejected_controls == item.plan.controls
    assert not report.within_limit


def test_challenge_must_match_the_frozen_plan(exams: dict[str, Exam]) -> None:
    item = exams["support"]
    first, last = item.plan.cases[0].case_id, item.plan.cases[-1].case_id
    for changed in (
        item.batches | {first: item.batches[last]},
        {key: value for key, value in item.batches.items() if key != first},
        {key: value for key, value in item.batches.items() if key != "control-0"},
    ):
        with pytest.raises(ValueError, match="frozen plan"):
            replace(item, batches=changed).run()


@pytest.mark.parametrize("field", list(Scope.__dataclass_fields__))
def test_challenge_must_match_the_whole_scope(
    exams: dict[str, Exam], field: str
) -> None:
    item = exams["support"]
    scope = replace(item.plan.scope, **{field: "other"})
    with pytest.raises(ValueError, match="calibrated scope"):
        replace(item, plan=replace(item.plan, scope=scope)).run()


def test_challenge_must_use_the_reviewed_rules(exams: dict[str, Exam]) -> None:
    item = exams["support"]
    with pytest.raises(ValueError, match="calibrated scope"):
        replace(item, adapter=replace(item.adapter, rules_sha256="f" * 64)).run()
