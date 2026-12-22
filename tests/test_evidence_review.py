"""Simulated reviews against pinned reports in the two-context fixture."""

import hashlib
import tomllib
from dataclasses import asdict, replace
from pathlib import Path

import pytest

from prima_cell_kg.evidence_review import (
    Access,
    Agent,
    Batch,
    Claim,
    Inspection,
    Problem,
    Review,
    Row,
    Sample,
    Unavailable,
    simulate_review,
)
from prima_cell_kg.rights import Artifact

SOURCE_BYTES = (
    Path(__file__).with_name("fixtures").joinpath("evidence.toml").read_bytes()
)
DATA = tomllib.loads(SOURCE_BYTES.decode())
SOURCE = Artifact(
    "atlas",
    DATA["sources"]["atlas"]["release"],
    hashlib.sha256(SOURCE_BYTES).hexdigest(),
)
ACCESS = Access(
    "case",
    Agent("writer", "first", "1", "1" * 64),
    Agent("reader", "second", "2", "2" * 64),
    "team",
    "offline",
    "synthetic",
    "3" * 64,
    "8",
)


def reconstruct(source: Artifact, locator: str) -> Claim:
    assert source == SOURCE
    report = DATA["reports"][locator]
    assert report["source"] == source.artifact_id
    claim = DATA["claims"][report["claim"]]
    return Claim(
        claim["regulator"],
        claim["target"],
        DATA["predicate"]["id"],
        {"activate": 1, "inhibit": -1, None: None}[claim.get("sign")],
        claim["context"],
        locator,
        "one assay",
        "direct",
        DATA["predicate"]["mechanism"],
        DATA["proteins"].get(claim["regulator"], {}).get("state"),
        DATA["proteins"][claim["target"]]["state"],
    )


def inspect(batch: Batch, sample: Sample) -> Inspection:
    return Inspection(
        batch.adapter_sha256,
        batch.mapping_sha256,
        batch.release_diff_sha256,
        sample.selected,
        tuple(
            Problem(
                item.row_id,
                "systematic",
                "Mapped endpoints differ from source",
                "mapping",
            )
            for item in batch.rows
            if item.row_id in sample.selected
            and item.proposal != reconstruct(batch.source, item.locator)
        ),
    )


def row(name: str) -> Row:
    status = {"contrary": "new", "original": "changed"}.get(name, "unchanged")
    return Row(
        name,
        name,
        reconstruct(SOURCE, name),
        "required",
        status,
        name == "alias",
        name == "second",
        name == "link",
        name in ("shift", "missing"),
    )


def batch_for(*names: str) -> Batch:
    return Batch(
        ACCESS,
        SOURCE,
        "4" * 64,
        "a1",
        "5" * 64,
        "m1",
        "6" * 64,
        "7" * 64,
        tuple(row(name) for name in sorted(names)),
        (),
    )


BATCH = batch_for("agree", "alias", "contrary", "link", "original", "second", "shift")


def test_reproduce_sample_and_blind_order() -> None:
    seen: list[str] = []

    def blind(source: Artifact, locator: str) -> Claim:
        seen.append(locator)
        return reconstruct(source, locator)

    def reveal(batch: Batch, sample: Sample) -> Inspection:
        assert seen == ["alias", "link", "shift"]
        return inspect(batch, sample)

    record = simulate_review(BATCH, blind, reveal)
    assert record.sample.selected == ("contrary", "link", "original", "second")
    assert record.sample.individual == ("alias", "link", "shift")
    assert simulate_review(BATCH, reconstruct, inspect).digest == record.digest
    assert len(record.verdicts()) == 4
    assert hashlib.sha256(record.encode()).hexdigest() == record.digest
    with pytest.raises(ValueError):
        replace(record, comparisons=record.comparisons[1:])
    with pytest.raises(ValueError):
        replace(record, inspection=replace(record.inspection, checked_ids=("link",)))
    with pytest.raises(ValueError):
        replace(record, inspection=replace(record.inspection, adapter_sha256="a" * 64))
    with pytest.raises(ValueError):
        replace(record, sample=replace(record.sample, individual=()))


def test_rare_predicate_and_digest() -> None:
    first, *others = BATCH.rows
    rare = replace(
        first,
        proposal=replace(first.proposal, predicate="inferred_to_regulate"),
        sign_rule="optional",
    )
    changed = replace(BATCH, rows=(rare, *others))
    assert "agree" in changed.sample().selected
    for other in (
        changed,
        replace(BATCH, access=replace(ACCESS, seed="1")),
        replace(BATCH, staged_sha256="a" * 64),
        replace(BATCH, adapter_version="a2"),
        replace(BATCH, mapping_version="m2"),
        replace(BATCH, release_diff_sha256="a" * 64),
        replace(BATCH, rows=(replace(first, exception=True), *others)),
        replace(BATCH, previous_records=("a" * 64,)),
        replace(BATCH, access=replace(ACCESS, scope_id="another")),
    ):
        assert other.digest != BATCH.digest
    with pytest.raises(ValueError):
        replace(BATCH, rows=(first, first))
    with pytest.raises(ValueError):
        replace(ACCESS, seed="")


def test_wrong_or_missing_signed_regulation() -> None:
    record = simulate_review(batch_for("missing"), reconstruct, inspect)
    assert record.comparisons[0].differences == ("missing_sign",)
    assert record.verdicts()[1][2] == "quarantine"
    claim = reconstruct(SOURCE, "shift")
    missing = row("missing")
    with pytest.raises(ValueError, match="proposal sign"):
        replace(missing, interpreted=False)
    for rule in ("optional", "none"):
        batch = replace(BATCH, rows=(replace(missing, sign_rule=rule),))
        assert (
            not simulate_review(batch, reconstruct, inspect).comparisons[0].differences
        )
    with pytest.raises(ValueError):
        replace(claim, sign=True)
    with pytest.raises(ValueError):
        replace(claim, caveats=" ")


@pytest.mark.parametrize(
    "field",
    [
        "source_id",
        "target_id",
        "predicate",
        "sign",
        "scope",
        "locator",
        "caveats",
        "strength",
        "mechanism",
        "source_state",
        "target_state",
    ],
)
def test_disagreement_outside_sample(field: str) -> None:
    def disagree(source: Artifact, locator: str) -> Claim:
        claim = reconstruct(source, locator)
        if locator != "alias":
            return claim
        return Claim(**{**asdict(claim), field: -1 if field == "sign" else "different"})

    record = simulate_review(BATCH, disagree, inspect)
    assert record.comparisons[0].differences == (field,)
    assert record.verdicts()[1][2] == "quarantine"
    with pytest.raises(ValueError):
        replace(
            record,
            comparisons=(
                replace(record.comparisons[0], differences=()),
                *record.comparisons[1:],
            ),
        )


def reversed_mapping(batch: Batch) -> Batch:
    rows = tuple(
        replace(
            item,
            proposal=replace(
                item.proposal,
                source_id=item.proposal.target_id,
                target_id=item.proposal.source_id,
            ),
        )
        for item in batch.rows
    )
    return replace(batch, rows=rows, staged_sha256="b" * 64, mapping_sha256="a" * 64)


def test_systematic_sample_error() -> None:
    broken = reversed_mapping(BATCH)
    failed = simulate_review(broken, reconstruct, inspect)
    assert tuple(p.row_id for p in failed.inspection.problems) == failed.sample.selected
    assert failed.verdicts()[0] == (broken.digest, "batch", "reject")
    with pytest.raises(ValueError):
        replace(
            failed,
            inspection=replace(
                failed.inspection, problems=(Problem("absent", "bad", "error"),)
            ),
        )


def test_site_and_state_identity() -> None:
    base = row("link")
    claim = replace(
        base.proposal,
        predicate="modifies",
        sign=None,
        sequence_ref="seq",
        residue="A",
        site=3,
        after_state="modified",
    )
    modified = replace(base, proposal=claim, sign_rule="none")
    batch = replace(BATCH, rows=(modified,))
    for field in (
        "target_state",
        "mechanism",
        "sequence_ref",
        "residue",
        "site",
        "after_state",
    ):
        with pytest.raises(ValueError, match="modification"):
            Claim(**{**asdict(claim), field: None})
    for other in (
        replace(claim, site=4),
        replace(claim, target_state="different"),
        replace(claim, after_state="other"),
    ):

        def changed(source: Artifact, locator: str, result: Claim = other) -> Claim:
            return result

        record = simulate_review(batch, changed, inspect)
        assert record.verdicts()[1][2] == "quarantine"


def test_reload_canonical_record() -> None:
    record = simulate_review(BATCH, reconstruct, inspect)
    assert Review.decode(record.encode(), record.digest) == record
    with pytest.raises(ValueError, match="digest"):
        Review.decode(record.encode(), "f" * 64)
    for altered in (
        record.encode() + b" ",
        record.encode().replace(b"record-v1", b"record-v2"),
        record.encode().replace(b'"accept"', b'"reject"'),
        b"[]",
    ):
        with pytest.raises(ValueError):
            Review.decode(altered, hashlib.sha256(altered).hexdigest())


def unavailable(source: Artifact, locator: str) -> Unavailable:
    return Unavailable(locator, "Source cannot resolve the endpoint")


def test_model_independence() -> None:
    with pytest.raises(ValueError):
        replace(ACCESS, reviewer=replace(ACCESS.reviewer, model=ACCESS.producer.model))
    with pytest.raises(ValueError):
        replace(ACCESS, reviewer=replace(ACCESS.reviewer, login=ACCESS.producer.login))
    with pytest.raises(ValueError):
        replace(ACCESS, reviewer=replace(ACCESS.reviewer, prompt_sha256=""))
    with pytest.raises(ValueError):
        replace(ACCESS, data_class="other")


def test_other_predicate_has_its_own_sign_rule() -> None:
    def interaction(source: Artifact, locator: str) -> Claim:
        return replace(
            reconstruct(source, locator),
            predicate="physically_interacts_with",
            sign=None,
        )

    record = simulate_review(batch_for("link"), interaction, inspect)
    assert record.comparisons[0].differences == ("predicate", "sign")
    with pytest.raises(ValueError, match="component"):
        Problem("link", "systematic", "Wrong endpoint")
