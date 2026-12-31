import json
from dataclasses import replace
from hashlib import sha256
from typing import Any
from uuid import UUID

import pytest

from prima_cell_kg.operations import (
    ErrorClass,
    IntegrityChecks,
    ReleaseCosts,
    ReleaseProfile,
    Removal,
    Stage,
    compare_releases,
    telemetry_json,
)

BASE = UUID(int=1)
CANDIDATE = UUID(int=2)
IDS = {
    "run": UUID(int=3),
    "release": CANDIDATE,
    "snapshot": UUID(int=4),
    "software": UUID(int=5),
    "policy": UUID(int=6),
}


def test_only_sanitized_fields_reach_payload() -> None:
    encoded = telemetry_json(
        stage=Stage.EXPORT,
        **IDS,
        result_count=0,
        latency_ms=27,
        error=ErrorClass.DENIED,
    )
    assert json.loads(encoded) == {
        "stage": "export",
        **{key: sha256(value.bytes).hexdigest() for key, value in IDS.items()},
        "result_count": 0,
        "latency_ms": 27,
        "error_class": "denied",
    }
    assert (
        json.loads(
            telemetry_json(
                stage=Stage.RESTORE, **IDS, result_count=1, latency_ms=0, error=None
            )
        )["error_class"]
        is None
    )


@pytest.mark.parametrize(
    "field", ["stage", *IDS, "result_count", "latency_ms", "error"]
)
@pytest.mark.parametrize(
    "value", ["prompt text", "fake-credential", "protected\nevidence"]
)
def test_sensitive_values_rejected_without_echo(
    field: str, value: str, caplog: pytest.LogCaptureFixture
) -> None:
    args: dict[str, Any] = dict(
        IDS, stage=Stage.PROMOTION, result_count=0, latency_ms=27
    )
    args[field] = value
    with pytest.raises(ValueError) as caught:
        telemetry_json(**args)
    assert value not in str(caught.value)
    assert not caplog.records


@pytest.mark.parametrize("value", [True, -1, 2**63, 1.0, float("nan")])
def test_invalid_measurements(value: Any) -> None:
    with pytest.raises(ValueError):
        telemetry_json(
            stage=Stage.RESTORE, **IDS, result_count=0, latency_ms=value, error=None
        )
    with pytest.raises(ValueError):
        ReleaseCosts(release=CANDIDATE, storage=value)


def test_release_costs_keep_unknowns_and_zeros_separate() -> None:
    costs = ReleaseCosts(
        release=CANDIDATE,
        model=1,
        worker=2,
        database=4,
        storage=8,
        backup=0,
        snapshot=16,
    )
    assert costs.components == {
        "model": 1,
        "worker": 2,
        "database": 4,
        "storage": 8,
        "backup": 0,
        "snapshot": 16,
        "transfer": None,
    }
    assert costs.total_micro_usd is None
    assert replace(costs, transfer=32).total_micro_usd == 63
    assert ReleaseCosts(release=BASE).total_micro_usd is None


def test_cost_report_keeps_missing_values_explicit() -> None:
    costs = ReleaseCosts(release=CANDIDATE, model=1, worker=0)
    data = costs.encode()
    assert json.loads(data) == {
        "format": "release-costs-v1",
        "unit": "usd_micros",
        "release": str(CANDIDATE),
        "components": {
            "model": 1,
            "worker": 0,
            "database": None,
            "storage": None,
            "backup": None,
            "snapshot": None,
            "transfer": None,
        },
        "total": None,
    }
    assert ReleaseCosts.decode(data) == costs
    for before, after in (
        (b'"total":null', b'"total":1'),
        (b'"backup":null,', b""),
        (b"usd_micros", b"usd"),
        (b"costs-v1", b"costs-v2"),
        (b'"model":1', b'"model":1.0'),
    ):
        with pytest.raises(ValueError, match="cost report"):
            ReleaseCosts.decode(data.replace(before, after))


OLD = ReleaseProfile(
    release=BASE,
    accepted=3,
    rejected=2,
    source={"a": 2, "b": 1},
    predicate={"related": 3},
    context={"first": 3},
    support={"one": 3},
    missingness={"complete": 3},
    disagreement={"mixed": 3},
    coverage={"covered": 3},
    rights_by_source={"a": "v1", "b": "v2"},
)
NEW = ReleaseProfile(
    release=CANDIDATE,
    accepted=4,
    rejected=0,
    source={"a": 2, "c": 2},
    predicate={"related": 3, "part": 1},
    context={"first": 1, "second": 3},
    support={"one": 2, "many": 2},
    missingness={"complete": 3, "unknown": 1},
    disagreement={"mixed": 1, "unanimous": 3},
    coverage={"covered": 2, "partial": 2},
    rights_by_source={"a": "v2", "c": "v1"},
)
PASSED = IntegrityChecks(
    release=CANDIDATE,
    row_counts=True,
    keys=True,
    coverage=True,
    dependency_closure=True,
    checksums=True,
    permitted_audiences=True,
    current_rights=True,
    restore=True,
    sdk_results_match=True,
)


def test_drift_reports_changes_without_inventing_failures() -> None:
    report = compare_releases(OLD, NEW, PASSED)
    assert (report.previous, report.candidate) == (BASE, CANDIDATE)
    assert (report.accepted_delta, report.rejected_delta) == (1, -2)
    assert report.count_deltas == {
        "source": {"b": -1, "c": 2},
        "predicate": {"part": 1},
        "context": {"first": -2, "second": 3},
        "support": {"one": -1, "many": 2},
        "missingness": {"unknown": 1},
        "disagreement": {"mixed": -2, "unanimous": 3},
        "coverage": {"covered": -1, "partial": 2},
    }
    assert report.rights_changes == {
        "a": ("v1", "v2"),
        "b": ("v2", None),
        "c": (None, "v1"),
    }
    report.require_integrity()


def test_integrity_blocks_even_without_drift() -> None:
    unchanged = replace(OLD, release=CANDIDATE)
    report = compare_releases(
        OLD, unchanged, replace(PASSED, checksums=False, restore=None)
    )
    assert not any(report.count_deltas.values())
    assert not report.rights_changes
    assert report.blockers == ("checksums", "restore")
    with pytest.raises(ValueError, match="integrity"):
        report.require_integrity()
    missing = compare_releases(OLD, NEW, IntegrityChecks(release=CANDIDATE))
    assert len(missing.blockers) == 9
    with pytest.raises(ValueError, match="integrity"):
        missing.require_integrity()


def test_unexplained_loss_blocks_without_a_threshold() -> None:
    counts: dict[str, Any] = {name: {"only": 1000} for name in OLD.distributions}
    before = replace(OLD, accepted=1000, **counts, rights_by_source={"only": "v1"})
    single: dict[str, Any] = {name: {"only": 1} for name in counts}
    after = replace(before, release=CANDIDATE, accepted=1, **single)

    def compare(**removed: int) -> tuple[str, ...]:
        reasons = {Removal[key]: n for key, n in removed.items()}
        return compare_releases(before, after, PASSED, removed=reasons).blockers

    assert compare() == compare(CORRECTION=998) == ("unexplained_loss",)
    assert compare(CORRECTION=900, RIGHTS=99) == ()
    # Additions cannot hide a loss that the publisher could not explain.
    assert compare(CORRECTION=999, UNEXPLAINED=1) == ("unexplained_loss",)
    grown = compare_releases(OLD, NEW, PASSED, removed={Removal.UNEXPLAINED: 1})
    assert grown.accepted_delta > 0 and grown.removed == {"unexplained": 1}
    with pytest.raises(ValueError, match="integrity"):
        grown.require_integrity()


def test_reject_inconsistent_inputs() -> None:
    with pytest.raises(ValueError, match="different release"):
        compare_releases(OLD, NEW, replace(PASSED, release=BASE))
    with pytest.raises(ValueError, match="distinct"):
        compare_releases(NEW, NEW, PASSED)
    with pytest.raises(ValueError, match="rights"):
        compare_releases(OLD, replace(NEW, rights_by_source={"a": "v1"}), PASSED)
    with pytest.raises(ValueError, match="reconcile"):
        compare_releases(replace(OLD, accepted=4), NEW, PASSED)


def test_unresolved_failure_fields_stay_unknown() -> None:
    def encode(error: ErrorClass | None) -> str:
        return telemetry_json(
            stage=Stage.EXPORT,
            run=IDS["run"],
            software=IDS["software"],
            release=None,
            snapshot=None,
            policy=None,
            result_count=None,
            latency_ms=3,
            error=error,
        )

    payload = json.loads(encode(ErrorClass.DENIED))
    assert payload["error_class"] == "denied"
    for field in ("release", "snapshot", "policy", "result_count"):
        assert payload[field] is None
    with pytest.raises(ValueError, match="Incomplete"):
        encode(None)


@pytest.mark.parametrize("match", [False, None])
def test_first_release_requires_restored_sdk_comparison(match: bool | None) -> None:
    report = compare_releases(None, NEW, replace(PASSED, sdk_results_match=match))
    assert report.previous is None
    assert report.accepted_delta == NEW.accepted
    assert report.count_deltas == NEW.distributions
    assert report.rights_changes == {"a": (None, "v2"), "c": (None, "v1")}
    assert report.blockers == ("sdk_results_match",)
    with pytest.raises(ValueError, match="integrity"):
        report.require_integrity()
    compare_releases(None, NEW, PASSED).require_integrity()
