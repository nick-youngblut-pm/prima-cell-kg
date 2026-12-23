from dataclasses import replace
from typing import Any

import pytest

from prima_cell_kg.promotion import Request
from prima_cell_kg.unattended import Handoff


def test_scheduled_handoff() -> None:
    handoff = Handoff(
        manifest_sha256="b" * 64, expected_generation=0, automatic=False, rollback=False
    )
    assert Request(**handoff) == Request("b" * 64, 0)


def test_approval_pins_generation_and_direction() -> None:
    candidate = Request("a" * 64, 1)
    assert (
        len(
            {
                candidate.digest,
                replace(candidate, manifest_sha256="b" * 64).digest,
                replace(candidate, expected_generation=2).digest,
                replace(candidate, rollback=True).digest,
                replace(candidate, automatic=True).digest,
            }
        )
        == 5
    )


@pytest.mark.parametrize(
    "change",
    [
        {"expected_generation": True},
        {"expected_generation": -1},
        {"manifest_sha256": "x" * 64},
        {"automatic": "false"},
        {"rollback": 1},
    ],
)
def test_invalid_request(change: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        replace(Request("a" * 64, 0), **change)
