"""Synthetic delta format and negative cases for each schema level."""

import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

import pytest

from prima_cell_kg import admission
from prima_cell_kg.admission import (
    _check_expansion,
    parse_changes,
    review_strength,
    rules_digest,
)

PRECISION = {
    "ci_low": "-0.01",
    "ci_high": "0.01",
    "margin_low": "-0.1",
    "margin_high": "0.1",
}
REPORT: dict[str, object] = {
    "source_form": "study",
    "study_design": "observational",
    "method": "direct",
    "epistemic_status": "observed",
    "quality_rule": "assay-v1",
    "quality_assessment": "pass",
    "sample_size": 1,
    "experiment_ids": [],
    "readout": "activity",
    "conditions": "rest",
    "stance": "support",
    "precision": None,
    "independence": "traceable",
    "publication": None,
}
FIRST: dict[str, object] = {
    "record": "a",
    "assertion": "up",
    "previous": None,
    "locator": "alpha",
    "report": REPORT,
}
SECOND = dict(FIRST, record="b", locator="beta")


def staged(*rows: dict[str, object]) -> bytes:
    return json.dumps({"schema": "association-v1", "rows": rows}).encode()


def test_precision_and_withdrawal() -> None:
    report = dict(REPORT, stance="qualified_null", precision=PRECISION)
    changes = parse_changes(
        staged(dict(FIRST, report=report), dict(SECOND, previous="a" * 64, report=None))
    )
    assert changes[0].report and changes[0].report.ci_high == Decimal("0.01")
    assert changes[1].report is None


def test_optional_technical_record() -> None:
    linked = dict(REPORT, technical="platform")
    changes = parse_changes(staged(FIRST, dict(SECOND, report=linked)))
    plain, report = (change.report for change in changes)
    assert plain and plain.technical is None
    # Earlier reports have no such field. Keep their reviewed encoding.
    assert "technical" not in json.loads(review_strength(plain))
    assert report and json.loads(review_strength(report))["technical"] == "platform"
    for invalid in (None, "", " platform", 7, ["platform"]):
        with pytest.raises(ValueError):
            parse_changes(staged(dict(FIRST, report=dict(REPORT, technical=invalid))))


@pytest.mark.parametrize(
    "field",
    [
        "cells",
        "cell_id",
        "expression",
        "expression_matrix",
        "deg_list",
        "response_vector",
        "ranked_signature",
        "extensions",
    ],
)
def test_prohibited_payload_anywhere_rejects_batch(field: str) -> None:
    extra = {field: [1, 2]}
    for row in (
        SECOND | extra,
        dict(SECOND, report=REPORT | extra),
        dict(SECOND, report=dict(REPORT, precision=PRECISION | extra)),
        dict(SECOND, report=dict(REPORT, conditions=extra)),
    ):
        with pytest.raises(ValueError):
            parse_changes(staged(FIRST, row))


@pytest.mark.parametrize(
    "payload",
    [
        b"\xff",
        b"[]",
        staged(),
        staged(FIRST, FIRST),
        staged(SECOND, FIRST),
        staged(FIRST).replace(b'"rows":', b'"cells": [], "rows":'),
        staged(FIRST).replace(b'"conditions":', b'"conditions": [1], "conditions":'),
        staged(dict(FIRST, report=None)),
        staged(dict(FIRST, report=dict(REPORT, publication="p1"))),
        staged(dict(FIRST, report=dict(REPORT, independence="publication_only"))),
        staged(
            dict(
                FIRST,
                report=dict(
                    REPORT, independence="publication_only", publication=["p1"]
                ),
            )
        ),
        staged(dict(FIRST, previous=True)),
        staged(dict(FIRST, assertion=["gene"])),
        staged(dict(FIRST, locator="a,1,2")),
        staged(dict(FIRST, report=dict(REPORT, stance="qualified_null"))),
        staged(dict(FIRST, report=dict(REPORT, epistemic_status="hypothesis"))),
        staged(dict(FIRST, report=dict(REPORT, source_form="cells"))),
    ],
)
def test_invalid_structure(payload: bytes) -> None:
    with pytest.raises(ValueError):
        parse_changes(payload)


@pytest.mark.parametrize(
    "value", [None, [], True, 0.1, "NaN", "Infinity", "0.100000000001", "-1", "1e9"]
)
def test_invalid_null(value: object) -> None:
    report = dict(
        REPORT, stance="qualified_null", precision=dict(PRECISION, ci_high=value)
    )
    with pytest.raises(ValueError):
        parse_changes(staged(dict(FIRST, report=report)))


@pytest.mark.parametrize(
    "changes",
    [
        {"sample_size": 0},
        {"sample_size": True},
        {"sample_size": 2**31},
        {"quality_assessment": "unchecked"},
        {"experiment_ids": ["z", "a"]},
        {"experiment_ids": ["a", "a"]},
        {"experiment_ids": [[1]]},
        {"independence": "unknown", "experiment_ids": ["a"]},
        {
            "independence": "publication_only",
            "publication": "p1",
            "experiment_ids": ["a"],
        },
    ],
)
def test_bad_observation_metadata(changes: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        parse_changes(staged(dict(FIRST, report=REPORT | changes)))


def test_projection_limits() -> None:
    with pytest.raises(ValueError, match="Too many changes"):
        parse_changes(staged(*([{}] * 10_001)))
    _check_expansion(100_000)
    with pytest.raises(ValueError, match="expanded sample"):
        _check_expansion(100_001)


def test_reviewed_fields() -> None:
    report = dict(
        REPORT, experiment_ids=["study"], stance="qualified_null", precision=PRECISION
    )
    observation = parse_changes(staged(dict(FIRST, report=report)))[0].report
    assert observation
    expected = json.loads(review_strength(observation))
    assert expected.pop("experiment_ids") == ["study"]
    for key, value in PRECISION.items():
        assert expected.pop(key) == value
    assert expected == {
        key: value
        for key, value in report.items()
        if key not in ("experiment_ids", "precision")
    }


def test_review_bounds_compare_by_value() -> None:
    report = dict(
        REPORT, stance="qualified_null", precision=dict(PRECISION, ci_low="0")
    )
    item = parse_changes(staged(dict(FIRST, report=report)))[0].report
    assert item
    for spelling in ("0.10", "0.100"):
        other = replace(item, ci_low=Decimal("-0.00"), margin_high=Decimal(spelling))
        assert review_strength(item) == review_strength(other)


def change_rules(
    monkeypatch: pytest.MonkeyPatch, root: Path, name: str = "admission"
) -> None:
    """Stand in for an installed package with one edited rules module."""
    shutil.copytree(admission._PACKAGE, root)
    with (root / f"{name}.py").open("a") as stream:
        stream.write("# weaker\n")
    monkeypatch.setattr(admission, "_PACKAGE", root)


def test_rules_digest_covers_every_admission_module(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    for name in admission._RULES:
        text = (admission._PACKAGE / f"{name}.py").read_text()
        assert set(re.findall(r"from prima_cell_kg\.(\w+) import", text)) <= set(
            admission._RULES
        )
    digests = {rules_digest(), admission._package_rules()}
    for name in admission._RULES:
        with monkeypatch.context() as patch:
            change_rules(patch, tmp_path / name, name)
            digests.add(admission._package_rules())
    with monkeypatch.context() as patch:
        patch.setattr(admission, "head_revision", lambda _: "later")
        digests.add(admission._package_rules())
    assert len(digests) == len(admission._RULES) + 2


def test_running_process_keeps_its_rules_digest(tmp_path: Path) -> None:
    """An in-place upgrade changes the digest only for the next process."""
    package = tmp_path / "prima_cell_kg"
    shutil.copytree(admission._PACKAGE, package)
    script = """if True:
        from pathlib import Path
        from prima_cell_kg import admission
        print(admission.__file__, admission.rules_digest())
        with Path(admission.__file__).open("a") as stream:
            stream.write("# upgraded\\n")
        print(admission.__file__, admission.rules_digest())"""

    def run() -> list[str]:
        result = subprocess.run(
            [sys.executable, "-c", script],
            env={**os.environ, "PYTHONPATH": str(tmp_path)},
            cwd=tmp_path,
            check=True,
            capture_output=True,
            text=True,
        )
        return result.stdout.splitlines()

    before, during = run()
    assert before == during
    assert before == f"{package / 'admission.py'} {rules_digest()}"
    assert run()[0] != before
