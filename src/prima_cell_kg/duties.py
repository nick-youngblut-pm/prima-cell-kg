"""Single calls for the designated approver, the broker and the accountant.

Open the connection under the matching IAM login. PostgreSQL grants and the
enrollment check in each function reject every other identity.
"""

from datetime import datetime
from hashlib import sha256
from typing import Any
from uuid import UUID

import msgspec

from prima_cell_kg.provision import PROTECTED
from prima_cell_kg.schema import Database, verify_revision


def _call(db: Database, query: str, values: tuple[object, ...]) -> object:
    """Commit the outcome before reporting it."""
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        verify_revision(db, "protected", PROTECTED)
        row = db.execute(query, values).fetchone()
    assert row is not None
    return row[0]


def approve_scope(db: Database, scope: str, policy: str, expires_at: datetime) -> None:
    if expires_at.tzinfo is None:
        raise ValueError("Explicit time zone required")
    _call(db, "SELECT authority.approve_scope(%s, %s, %s)", (scope, policy, expires_at))


def allow_route(
    db: Database,
    proposed: dict[str, dict[str, Any]],
    scope: str,
    route: str,
    *,
    ceiling: int,
    gpu_seconds: int,
    source_id: str,
    max_age_seconds: int,
) -> None:
    """The approver states each limit. None may exceed the approved plan."""
    bound = proposed[route]
    if (
        source_id != bound["source_id"]
        or ceiling > bound["ceiling"]
        or gpu_seconds > bound["gpu_seconds_ceiling"]
        or max_age_seconds > bound["max_age_seconds"]
    ):
        raise ValueError("Route exceeds the approved plan")
    _call(
        db,
        "SELECT authority.allow_route(%s, %s, %s, %s, %s, %s)",
        (scope, route, ceiling, gpu_seconds, source_id, max_age_seconds),
    )


def approve_candidate(db: Database, scope: str, candidate: str) -> None:
    _call(db, "SELECT authority.approve_candidate(%s, %s)", (scope, candidate))


def reserve(
    db: Database,
    scope: str,
    policy: str,
    attempt: UUID,
    route: str,
    request_digest: str,
    units: int,
    gpu_seconds: int,
) -> bool:
    """Reserve as the broker, which cannot settle.

    Only True is a new reservation. False is a replay and permits no dispatch.
    """
    return (
        _call(
            db,
            "SELECT authority.reserve(%s, %s, %s, %s, %s, %s, %s)",
            (scope, policy, attempt, route, request_digest, units, gpu_seconds),
        )
        is True
    )


class Receipt(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    attempt_id: UUID
    source_id: str
    receipt_id: str
    observed_at: datetime
    used_units: int
    used_gpu_seconds: int
    cancelled: bool


def read_receipt(data: bytes, expected_sha256: str) -> Receipt:
    """Accept only the bytes whose digest the metering source confirmed separately."""
    if sha256(data).hexdigest() != expected_sha256:
        raise ValueError("Unauthenticated receipt")
    receipt = msgspec.json.decode(data, type=Receipt)
    if receipt.observed_at.tzinfo is None:
        raise ValueError("Explicit time zone required")
    return receipt


def settle(db: Database, receipt: Receipt) -> str:
    """Settle as the accountant, which cannot reserve.

    Return settled, replay, conflict or overrun. The last two hold the scope.
    """
    return str(
        _call(
            db,
            "SELECT authority.settle(%s, %s, %s, %s, %s, %s, %s)",
            (
                receipt.attempt_id,
                receipt.source_id,
                receipt.receipt_id,
                receipt.observed_at,
                receipt.used_units,
                receipt.used_gpu_seconds,
                receipt.cancelled,
            ),
        )
    )
