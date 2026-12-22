from dataclasses import replace
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from prima_cell_kg.rights import Artifact, Assessment, Operation, Use, _Record

NOW = datetime(2025, 1, 1, tzinfo=UTC)
ROOT = Artifact("sample", "v1", "a" * 64)
USE = Use("team", frozenset({Operation.STORAGE}))
RECORD = _Record(
    artifact_id="sample",
    release_version="v1",
    file_sha256="a" * 64,
    file_retrieved_at=NOW,
    partition_name="public",
    lineage_complete=True,
    terms_version=1,
    terms_sha256="b" * 64,
    terms_url="https://example.org/terms",
    terms_retrieved_at=NOW,
    decision_version=1,
    status="approved",
    audience="team",
    effective_at=NOW,
    expires_at=None,
    cost="free",
    permissions=[op.value for op in Operation],
    providers=["alpha"],
    notices=[],
    required_controls=[],
    checked_at=NOW,
    filtered=False,
    compatible=True,
)


@pytest.mark.parametrize("operation", Operation)
def test_permissions_are_independent(operation: Operation) -> None:
    use = Use(
        "team",
        frozenset({operation}),
        "alpha" if operation is Operation.MODEL_TRANSFER else None,
    )
    assert not RECORD.check(use, ROOT).reasons
    limited = replace(
        RECORD, permissions=[op.value for op in Operation if op != operation]
    )
    assert limited.check(use, ROOT).reasons == (f"forbidden:{operation.value}",)
    if operation not in (Operation.COMMERCIAL, Operation.STORAGE):
        assert not limited.check(USE, ROOT).reasons


def test_commercial_is_mandatory_and_model_transfer_requires_model_use() -> None:
    use = Use("team", frozenset({Operation.MODEL_TRANSFER}), provider="beta")
    assert replace(RECORD, permissions=["model_transfer"]).check(use, ROOT).reasons == (
        "forbidden_provider",
        "forbidden:commercial",
        "forbidden:model_use",
    )
    assert replace(RECORD, permissions=["commercial", "retention"]).check(
        Use("team", frozenset({Operation.RETENTION})), ROOT
    ).reasons == ("forbidden:storage",)


def test_incomplete_or_inconsistent_requests_fail_closed() -> None:
    with pytest.raises(ValueError):
        replace(USE, operations=frozenset())
    with pytest.raises(ValueError):
        replace(USE, provider="alpha")
    with pytest.raises(ValueError):
        replace(USE, operations=frozenset({Operation.MODEL_TRANSFER}))
    with pytest.raises(ValueError):
        replace(USE, audience=" ")
    assert not Assessment((), None).allowed


def test_exact_time_and_audience() -> None:
    later = NOW + timedelta(seconds=1)
    assert not replace(RECORD, expires_at=later).check(USE, ROOT).reasons
    assert replace(RECORD, expires_at=later, checked_at=later).check(
        USE, ROOT
    ).reasons == ("expired",)
    assert replace(RECORD, effective_at=later).check(USE, ROOT).reasons == (
        "not_effective",
    )
    assert replace(RECORD, terms_retrieved_at=later, file_retrieved_at=later).check(
        USE, ROOT
    ).reasons == (
        "future_file",
        "future_terms",
    )
    restricted = replace(RECORD, partition_name="proprietary")
    assert restricted.check(replace(USE, audience="other"), ROOT).reasons == (
        "restricted_partition",
        "wrong_audience",
    )
    assert not restricted.check(replace(USE, include_proprietary=True), ROOT).reasons


@pytest.mark.parametrize("status", ["denied", "unresolved", "suspended"])
def test_unresolved_or_revoked_status(status: str) -> None:
    assert replace(RECORD, status=status).check(USE, ROOT).reasons == (
        f"status:{status}",
    )


def test_repeated_hour_uses_absolute_time() -> None:
    zone = ZoneInfo("America/New_York")
    first = datetime(2025, 11, 2, 1, 45, tzinfo=zone, fold=0)
    second = datetime(2025, 11, 2, 1, 15, tzinfo=zone, fold=1)
    assert replace(RECORD, expires_at=first, checked_at=second).check(
        USE, ROOT
    ).reasons == ("expired",)
    assert replace(RECORD, effective_at=second, checked_at=first).check(
        USE, ROOT
    ).reasons == ("not_effective",)
