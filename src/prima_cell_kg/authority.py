"""Protected accounting revision and conservative reservation bounds."""

from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from fractions import Fraction
from math import ceil
from uuid import UUID

import psycopg

from prima_cell_kg.operations import ReleaseCosts
from prima_cell_kg.schema import upgrade, verify_revision

# Scheduled controls, provisioning and publication all pin this exact head.
AUTHORITY_REVISION = "p004_calibration"


def install_authority(
    connection: psycopg.Connection[tuple[object, ...]], *, protected_admin: str
) -> None:
    """Install or upgrade to the protected head and verify it as its owner."""
    upgrade(
        connection, "protected", AUTHORITY_REVISION, protected_admin=protected_admin
    )
    verify_revision(connection, "protected", AUTHORITY_REVISION)


def _positive(*values: int) -> None:
    if any(type(n) is not int or n <= 0 for n in values):
        raise ValueError("expected positive integer limits")


def slurm_bound(*, cpus: int, gpus: int, seconds: int) -> tuple[int, int]:
    """Require disabled requeue and include grace time in the enforced duration."""
    _positive(cpus, seconds)
    if type(gpus) is not int or gpus < 0:
        raise ValueError("expected nonnegative GPU count")
    return cpus * seconds, gpus * seconds


def batch_bound(
    *, seconds: int, micros_per_second: int, fixed_micros: int, tries: int
) -> tuple[int, int]:
    """Use all-in upper rates, billable duration and fees per try, including retries."""
    _positive(seconds, micros_per_second, tries)
    if type(fixed_micros) is not int or fixed_micros < 0:
        raise ValueError("expected nonnegative fixed cost")
    return (seconds * micros_per_second + fixed_micros) * tries, 0


def model_bound(*enforced_token_caps: int) -> tuple[int, int]:
    """Sum disjoint provider limits including the main session and delegates."""
    if not enforced_token_caps:
        raise ValueError("missing provider limit")
    _positive(*enforced_token_caps)
    return sum(enforced_token_caps), 0


@dataclass(frozen=True)
class Rates:
    """Approved prices in millionths of a US dollar. A model unit is one token."""

    model_unit: Fraction | None = None
    cpu_second: Fraction | None = None
    gpu_second: Fraction | None = None

    def __post_init__(self) -> None:
        if any(
            rate is not None and (type(rate) is not Fraction or rate < 0)
            for rate in (self.model_unit, self.cpu_second, self.gpu_second)
        ):
            raise ValueError("expected exact nonnegative rates")


def _price(used: dict[str, tuple[int, int]], rates: Rates, *routes: str) -> int | None:
    """Add settled usage across routes. One unpriced amount leaves it unknown."""
    total = Fraction(0)
    prices = {
        "model": (rates.model_unit, None),
        "slurm": (rates.cpu_second, rates.gpu_second),
        "batch": (Fraction(1), None),
    }
    settled = [(prices[route], used[route]) for route in routes if route in used]
    for pair, amounts in settled:
        for price, amount in zip(pair, amounts, strict=True):
            if amount and price is None:
                return None
            total += amount * (price or 0)
    return ceil(total) if settled else None


def release_costs(
    connection: psycopg.Connection[tuple[object, ...]],
    release: UUID,
    scopes: AbstractSet[str],
    rates: Rates,
) -> ReleaseCosts:
    """Price final receipts for the scopes that produced one release.

    Pending work and disputed scopes leave a component unknown, never zero.
    The ledger has no database, storage, backup, snapshot or transfer receipts.
    """
    rows = connection.execute(
        """
        SELECT s.scope_id, r.route, s.held,
               count(r.attempt_id) FILTER (WHERE c.attempt_id IS NULL) > 0,
               coalesce(sum(c.used_units), 0)::bigint,
               coalesce(sum(c.used_gpu_seconds), 0)::bigint
        FROM authority.scope s LEFT JOIN authority.reservation r USING (scope_id)
        LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE s.scope_id = ANY(%s) GROUP BY s.scope_id, s.held, r.route
        """,
        (sorted(scopes),),
    ).fetchall()
    if not scopes or {row[0] for row in rows} != set(scopes):
        raise ValueError("unknown accounting scope")
    used: dict[str, tuple[int, int]] = {}
    pending = set()
    for _, route, _, unsettled, units, gpu_seconds in rows:
        if type(units) is not int or type(gpu_seconds) is not int:
            raise TypeError("invalid receipt total")
        if route is None:
            continue
        before = used.get(str(route), (0, 0))
        used[str(route)] = (before[0] + units, before[1] + gpu_seconds)
        if unsettled:
            pending.add(str(route))
    held = any(row[2] for row in rows)

    def component(*routes: str) -> int | None:
        if held or not pending.isdisjoint(routes):
            return None
        return _price(used, rates, *routes)

    return ReleaseCosts(
        release=release, model=component("model"), worker=component("batch", "slurm")
    )
