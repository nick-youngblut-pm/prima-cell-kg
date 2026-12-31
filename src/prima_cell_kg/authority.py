"""Protected accounting revision and conservative reservation bounds."""

import psycopg

from prima_cell_kg.schema import upgrade, verify_revision

# Scheduled controls, provisioning and publication all pin this exact head.
AUTHORITY_REVISION = "p003_control_lock"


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
