"""Synthetic, multi-login integration checks for the disposable CI cluster."""

import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.authority import install_authority

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only"),
]

Connection = psycopg.Connection[tuple[object, ...]]
HASH = "a" * 64
APPROVE = (
    "SELECT authority.approve_scope(%s, 'v1', clock_timestamp() + interval '1 day')"
)
ALLOW = "SELECT authority.allow_route(%s, %s, %s, %s, 'meter', 60)"
PROMOTE = "SELECT authority.approve_candidate(%s, %s)"
VERDICT = "SELECT authority.record_verdict(%s, %s, 'batch', %s, 'accept', %s)"
RESERVE = "SELECT authority.reserve(%s, %s, %s, %s, %s, %s, %s)"
SETTLE = "SELECT authority.settle(%s, %s, %s, %s, %s, %s, %s)"
BALANCE = "SELECT charged, gpu_charged, outstanding FROM authority.exposure WHERE scope_id = %s AND route = %s"


def connect(database: str, user: str) -> Connection:
    return psycopg.connect(
        os.environ["TEST_DATABASE_URL"],
        dbname=database,
        user=user,
        autocommit=True,
        options="-c statement_timeout=5000",
    )


@pytest.fixture(scope="module")
def logins() -> Iterator[dict[str, Connection]]:
    database = "fixture_" + uuid4().hex
    roles = {
        duty: database + "_" + duty
        for duty in ("owner", "approver", "accountant", "reviewer", "producer", "peer")
    }
    with psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True) as admin:
        created = []
        installed = False
        try:
            for role in roles.values():
                admin.execute(
                    sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role))
                )
                created.append(role)
            admin.execute(
                sql.SQL("CREATE DATABASE {} OWNER {}").format(
                    sql.Identifier(database), sql.Identifier(roles["owner"])
                )
            )
            installed = True
            with ExitStack() as stack:
                sessions = {
                    duty: stack.enter_context(connect(database, role))
                    for duty, role in roles.items()
                }
                owner = sessions["owner"]
                install_authority(owner)
                for duty in ("approver", "accountant", "reviewer", "producer", "peer"):
                    owner.execute(
                        "SELECT authority.enroll(%s, %s, %s, '1')",
                        (
                            roles[duty],
                            "reviewer" if duty == "peer" else duty,
                            "independent" if duty == "reviewer" else "original",
                        ),
                    )
                yield sessions
        finally:
            if installed:
                admin.execute(
                    sql.SQL("DROP DATABASE {}").format(sql.Identifier(database))
                )
            for role in created:
                admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


@pytest.fixture
def scope(logins: dict[str, Connection]) -> str:
    key = uuid4().hex
    approver = logins["approver"]
    approver.execute(APPROVE, (key,))
    approver.execute(ALLOW, (key, "slurm", 10, 4))
    return key


def test_access(logins: dict[str, Connection], scope: str) -> None:
    producer = logins["producer"]
    reviewer = logins["reviewer"]
    owner = logins["owner"]
    args = (scope, HASH, producer.info.user, "b" * 64)
    with pytest.raises(errors.DuplicateSchema):
        install_authority(owner)
    for duty in ("owner", "reviewer", "accountant", "approver"):
        with pytest.raises(errors.InsufficientPrivilege):
            producer.execute(
                sql.SQL("SET ROLE {}").format(sql.Identifier(logins[duty].info.user))
            )
    for conn in (producer, reviewer, logins["approver"], logins["accountant"]):
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute("UPDATE authority.scope SET held = false")
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute("DELETE FROM authority.verdict")
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute("SELECT authority.enroll('other', 'approver')")
        if conn != reviewer:
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(VERDICT, args)
        if conn != logins["approver"]:
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(PROMOTE, (scope, HASH))
        if conn != logins["accountant"]:
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))

    # Even an accidental function grant cannot turn a producer into a reviewer.
    with owner.transaction():
        owner.execute(
            sql.SQL("GRANT USAGE ON SCHEMA authority TO {}").format(
                sql.Identifier(producer.info.user)
            )
        )
        owner.execute(
            sql.SQL("GRANT EXECUTE ON FUNCTION authority.record_verdict TO {}").format(
                sql.Identifier(producer.info.user)
            )
        )
    with pytest.raises(errors.NoDataFound):
        producer.execute(VERDICT, args)
    with pytest.raises(errors.CheckViolation):
        logins["peer"].execute(VERDICT, args)
    reviewer.execute(VERDICT, args)
    with pytest.raises(errors.UniqueViolation):
        reviewer.execute(VERDICT, args)
    assert owner.execute(
        "SELECT reviewer, reviewer_model, producer FROM authority.verdict WHERE scope_id = %s",
        (scope,),
    ).fetchall() == [(reviewer.info.user, "independent", producer.info.user)]
    logins["approver"].execute(PROMOTE, (scope, HASH))
    assert owner.execute(
        "SELECT candidate, approver FROM authority.promotion WHERE scope_id = %s",
        (scope,),
    ).fetchall() == [(HASH, logins["approver"].info.user)]


def test_route_limits(logins: dict[str, Connection], scope: str) -> None:
    approver, accountant = logins["approver"], logins["accountant"]
    with pytest.raises(errors.NoDataFound):
        accountant.execute(RESERVE, (scope, "v1", uuid4(), "batch", HASH, 1, 0))
    with pytest.raises(errors.CheckViolation):
        approver.execute(ALLOW, (scope, "batch", 10, 1))
    with pytest.raises(errors.CheckViolation):
        approver.execute(ALLOW, (scope, "other", 10, 0))
    for channel, unit in (("batch", "usd_micros"), ("model", "tokens")):
        approver.execute(ALLOW, (scope, channel, 10, 0))
        assert accountant.execute(
            "SELECT unit FROM authority.route WHERE scope_id = %s AND route = %s",
            (scope, channel),
        ).fetchall() == [(unit,)]
        for units, gpu in ((11, 0), (1, 1)):
            with pytest.raises(errors.RaiseException, match="ceiling"):
                accountant.execute(
                    RESERVE, (scope, "v1", uuid4(), channel, HASH, units, gpu)
                )
        accountant.execute(RESERVE, (scope, "v1", uuid4(), channel, HASH, 10, 0))
    with pytest.raises(errors.RaiseException, match="policy"):
        accountant.execute(RESERVE, (scope, "v2", uuid4(), "slurm", HASH, 1, 0))
    with pytest.raises(errors.RaiseException, match="ceiling"):
        accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 5))


def test_expiry_and_late_receipt(logins: dict[str, Connection], scope: str) -> None:
    accountant = logins["accountant"]
    attempt = uuid4()
    args = (scope, "v1", attempt, "slurm", HASH, 7, 3)
    accountant.execute(RESERVE, args)
    with pytest.raises(errors.RaiseException, match="attempt mismatch"):
        accountant.execute(RESERVE, (*args[:-1], 2))
    # Advance the synthetic record's age without relying on sleeps.
    owner = logins["owner"]
    owner.execute(
        "UPDATE authority.scope SET approved_at = clock_timestamp() - interval '1 hour', expires_at = clock_timestamp() - interval '1 minute' WHERE scope_id = %s",
        (scope,),
    )
    owner.execute(
        "UPDATE authority.reservation SET reserved_at = clock_timestamp() - interval '5 minutes' WHERE attempt_id = %s",
        (attempt,),
    )
    with pytest.raises(errors.RaiseException, match="inactive"):
        accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))
    now, stale, future = owner.execute(
        "SELECT clock_timestamp(), clock_timestamp() - interval '2 minutes', clock_timestamp() + interval '1 day'"
    ).fetchall()[0]
    for source, stamp in (("other", now), ("meter", stale), ("meter", future)):
        with pytest.raises(errors.RaiseException, match="untrusted or stale"):
            accountant.execute(SETTLE, (attempt, source, "late", stamp, 4, 1, False))
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(7, 3, 1)]
    receipt = (attempt, "meter", "late", now, 4, 1, False)
    assert accountant.execute(SETTLE, receipt).fetchall() == [("settled",)]
    assert accountant.execute(SETTLE, receipt).fetchall() == [("replay",)]
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(4, 1, 0)]


@pytest.mark.parametrize("conflict", ["changed", "reused", "overrun"])
def test_accounting_hold(
    logins: dict[str, Connection], scope: str, conflict: str
) -> None:
    accountant = logins["accountant"]
    a, b = uuid4(), uuid4()
    for attempt in (a, b):
        accountant.execute(RESERVE, (scope, "v1", attempt, "slurm", HASH, 2, 1))
    now = accountant.execute("SELECT clock_timestamp()").fetchall()[0][0]
    accountant.execute(SETTLE, (a, "meter", scope, now, 0, 0, True))
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(2, 1, 1)]
    if conflict == "overrun":
        assert accountant.execute(
            SETTLE, (b, "meter", "over", now, 3, 1, False)
        ).fetchall() == [("overrun",)]
        assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(3, 1, 0)]
    else:
        target = a if conflict == "changed" else b
        assert accountant.execute(
            SETTLE, (target, "meter", scope, now, 1, 1, False)
        ).fetchall() == [("conflict",)]
        assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(2, 1, 1)]
    with pytest.raises(errors.RaiseException, match="inactive"):
        accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))


@pytest.mark.parametrize("same_attempt", [True, False])
def test_racing_reservations(
    logins: dict[str, Connection], scope: str, same_attempt: bool
) -> None:
    info = logins["accountant"].info
    start = Barrier(2, timeout=5)

    def reserve(attempt: UUID) -> str:
        with connect(info.dbname, info.user) as session:
            start.wait()
            try:
                row = session.execute(
                    RESERVE, (scope, "v1", attempt, "slurm", HASH, 6, 2)
                ).fetchall()
            except errors.RaiseException as exc:
                assert "ceiling exceeded" in str(exc)
                return "denied"
            return "reserved" if row == [(True,)] else "replay"

    first = uuid4()
    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(reserve, [first, first if same_attempt else uuid4()]))
    assert sorted(outcomes) == ["replay" if same_attempt else "denied", "reserved"]
    assert logins["accountant"].execute(BALANCE, (scope, "slurm")).fetchall() == [
        (6, 2, 1)
    ]
