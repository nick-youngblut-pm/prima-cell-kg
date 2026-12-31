"""Synthetic, multi-login integration checks for the disposable CI cluster."""

import os
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from fractions import Fraction
from threading import Barrier
from time import monotonic, sleep
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.authority import (
    AUTHORITY_REVISION,
    Rates,
    install_authority,
    release_costs,
)
from prima_cell_kg.operations import ReleaseCosts
from prima_cell_kg.schema import upgrade, verify_revision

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
def database() -> str:
    return "fixture_" + uuid4().hex


@contextmanager
def enrolled(database: str) -> Iterator[dict[str, Connection]]:
    """Create one database with separate enrolled logins, then drop everything."""
    roles = {
        duty: database + "_" + duty
        for duty in (
            "owner",
            "approver",
            "accountant",
            "reviewer",
            "producer",
            "peer",
            "alternate",
            "broker",
        )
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
                admin_login = roles["owner"]
                with pytest.raises(PermissionError):
                    install_authority(owner, protected_admin=roles["producer"])
                with pytest.raises(PermissionError):
                    install_authority(sessions["producer"], protected_admin=admin_login)
                upgrade(owner, "protected", "p000_base", protected_admin=admin_login)
                assert verify_revision(owner, "protected", "p000_base") == "p000_base"
                with pytest.raises(RuntimeError):
                    verify_revision(owner, "protected", AUTHORITY_REVISION)
                # The protected baseline has a version table only.
                owner.execute("CREATE TABLE upgrade_seed (id integer PRIMARY KEY)")
                owner.execute("INSERT INTO upgrade_seed VALUES (1)")
                install_authority(owner, protected_admin=admin_login)
                with connect(database, admin_login) as fresh:
                    assert (
                        verify_revision(fresh, "protected", AUTHORITY_REVISION)
                        == AUTHORITY_REVISION
                    )
                    assert fresh.execute("SELECT id FROM upgrade_seed").fetchall() == [
                        (1,)
                    ]
                with pytest.raises(errors.UniqueViolation):
                    owner.execute("INSERT INTO upgrade_seed VALUES (1)")
                for duty in (
                    "approver",
                    "accountant",
                    "reviewer",
                    "producer",
                    "peer",
                    "alternate",
                    "broker",
                ):
                    owner.execute(
                        "SELECT authority.enroll(%s, %s, %s, '1')",
                        (
                            roles[duty],
                            {
                                "peer": "reviewer",
                                "alternate": "approver",
                                "broker": "accountant",
                            }.get(duty, duty),
                            "independent" if duty == "reviewer" else "original",
                        ),
                    )
                owner.execute(
                    sql.SQL(
                        "REVOKE EXECUTE ON FUNCTION authority.settle FROM {}"
                    ).format(sql.Identifier(roles["broker"]))
                )
                yield sessions
        finally:
            if installed:
                admin.execute(
                    sql.SQL("DROP DATABASE {}").format(sql.Identifier(database))
                )
            for role in created:
                admin.execute(sql.SQL("DROP ROLE {}").format(sql.Identifier(role)))


@pytest.fixture(scope="module")
def logins(database: str) -> Iterator[dict[str, Connection]]:
    with enrolled(database) as sessions:
        yield sessions


@pytest.fixture
def scope(logins: dict[str, Connection]) -> str:
    key = uuid4().hex
    approver = logins["approver"]
    approver.execute(APPROVE, (key,))
    approver.execute(ALLOW, (key, "slurm", 10, 4))
    return key


def test_access(logins: dict[str, Connection], scope: str, database: str) -> None:
    producer = logins["producer"]
    reviewer = logins["reviewer"]
    owner = logins["owner"]
    args = (scope, HASH, producer.info.user, "b" * 64)
    install_authority(owner, protected_admin=database + "_owner")
    assert verify_revision(owner, "protected", AUTHORITY_REVISION) == AUTHORITY_REVISION
    assert owner.execute("SELECT id FROM upgrade_seed").fetchall() == [(1,)]
    assert owner.execute(
        "SELECT scope_id FROM authority.scope WHERE scope_id = %s", (scope,)
    ).fetchall() == [(scope,)]
    with pytest.raises(errors.UniqueViolation):
        logins["approver"].execute(APPROVE, (scope,))
    for duty in ("owner", "reviewer", "accountant", "approver"):
        with pytest.raises(errors.InsufficientPrivilege):
            producer.execute(
                sql.SQL("SET ROLE {}").format(sql.Identifier(logins[duty].info.user))
            )
    for duty, conn in logins.items():
        if duty == "owner":
            continue
        assert conn.execute(
            """SELECT p.proname, has_function_privilege(p.oid, 'EXECUTE')
               FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid
               WHERE n.nspname = 'authority'
                 AND p.proname IN ('actor', 'check_scope', 'lock_scope')
               ORDER BY p.proname"""
        ).fetchall() == [
            ("actor", False),
            ("check_scope", False),
            ("lock_scope", False),
        ]
    for conn in (producer, reviewer, logins["approver"], logins["accountant"]):
        if conn != producer:
            assert (
                verify_revision(conn, "protected", AUTHORITY_REVISION)
                == AUTHORITY_REVISION
            )
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute(
                "UPDATE public.alembic_protected SET version_num = 'p000_base'"
            )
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
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(APPROVE, (uuid4().hex,))
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(ALLOW, (scope, "model", 1, 0))
        if conn != logins["accountant"]:
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))
            with pytest.raises(errors.InsufficientPrivilege):
                conn.execute(SETTLE, (uuid4(), "meter", scope, None, 1, 0, False))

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
    with pytest.raises(errors.CheckViolation):
        reviewer.execute(VERDICT, (*args[:-1], "invalid"))
    with pytest.raises(errors.CheckViolation):
        logins["approver"].execute(PROMOTE, (scope, "invalid"))
    reviewer.execute(VERDICT, args)
    with pytest.raises(errors.UniqueViolation):
        reviewer.execute(VERDICT, args)
    assert owner.execute(
        "SELECT reviewer, reviewer_model, producer, subject, record_digest FROM authority.verdict WHERE scope_id = %s",
        (scope,),
    ).fetchall() == [
        (reviewer.info.user, "independent", producer.info.user, HASH, "b" * 64)
    ]
    logins["approver"].execute(PROMOTE, (scope, HASH))
    assert owner.execute(
        "SELECT candidate, approver FROM authority.promotion WHERE scope_id = %s",
        (scope,),
    ).fetchall() == [(HASH, logins["approver"].info.user)]


@pytest.mark.parametrize("duty", ["approver", "reviewer", "accountant"])
def test_disabled_actor(logins: dict[str, Connection], scope: str, duty: str) -> None:
    owner, caller = logins["owner"], logins[duty]
    key = uuid4().hex
    try:
        owner.execute(
            "UPDATE authority.principal SET enabled = false WHERE login = %s",
            (caller.info.user,),
        )
        with pytest.raises(errors.NoDataFound):
            if duty == "approver":
                caller.execute(APPROVE, (key,))
            elif duty == "reviewer":
                caller.execute(
                    VERDICT, (scope, HASH, logins["producer"].info.user, HASH)
                )
            else:
                caller.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))
        assert (
            owner.execute(
                "SELECT 1 FROM authority.scope WHERE scope_id = %s", (key,)
            ).fetchall()
            == []
        )
        assert (
            owner.execute(
                "SELECT 1 FROM authority.verdict WHERE scope_id = %s", (scope,)
            ).fetchall()
            == []
        )
        assert owner.execute(BALANCE, (scope, "slurm")).fetchall() == [(0, 0, 0)]
    finally:
        owner.execute(
            "UPDATE authority.principal SET enabled = true WHERE login = %s",
            (caller.info.user,),
        )


def test_release_costs_from_receipts(logins: dict[str, Connection], scope: str) -> None:
    approver, accountant = logins["approver"], logins["accountant"]
    for channel in ("model", "batch"):
        approver.execute(ALLOW, (scope, channel, 100, 0))
    rates = Rates(Fraction(1, 3), Fraction(2), Fraction(5))

    def costs(prices: Rates = rates) -> ReleaseCosts:
        report = release_costs(accountant, UUID(int=9), {scope}, prices)
        assert ReleaseCosts.decode(report.encode()) == report
        # The ledger never invents an amount for a component it does not meter.
        assert report.total_micro_usd is None
        assert {k for k, v in report.components.items() if v is None} >= {
            "database",
            "storage",
            "backup",
            "snapshot",
            "transfer",
        }
        return report

    def reserve(channel: str, units: int, gpu: int = 0) -> UUID:
        attempt = uuid4()
        accountant.execute(RESERVE, (scope, "v1", attempt, channel, HASH, units, gpu))
        return attempt

    def settle(attempt: UUID, units: int, gpu: int, expected: str = "settled") -> None:
        (stamp,) = accountant.execute("SELECT clock_timestamp()").fetchall()[0]
        values = (attempt, "meter", uuid4().hex, stamp, units, gpu, False)
        assert accountant.execute(SETTLE, values).fetchone() == (expected,)

    assert (costs().model, costs().worker) == (None, None)
    model, slurm, batch = (
        reserve("model", 50),
        reserve("slurm", 10, 4),
        reserve("batch", 90),
    )
    settle(model, 10, 0)
    settle(slurm, 7, 3)
    # A pending maximum is not a cost. The settled model charge is complete.
    assert (costs().model, costs().worker) == (4, None)
    settle(batch, 60, 0)
    assert (costs().model, costs().worker) == (4, 7 * 2 + 3 * 5 + 60)
    assert (
        costs(Rates(cpu_second=Fraction(2))).components
        == ReleaseCosts(release=UUID(int=9)).components
    )
    with pytest.raises(ValueError, match="unknown accounting scope"):
        release_costs(accountant, UUID(int=9), {scope, "missing"}, rates)
    settle(reserve("model", 1), 2, 0, "overrun")
    assert (costs().model, costs().worker) == (None, None)


def test_route_limits(logins: dict[str, Connection], scope: str) -> None:
    approver, accountant = logins["approver"], logins["accountant"]
    with pytest.raises(errors.RaiseException, match="wrong approver"):
        logins["alternate"].execute(ALLOW, (scope, "batch", 10, 0))
    with pytest.raises(errors.RaiseException, match="wrong approver"):
        logins["alternate"].execute(PROMOTE, (scope, HASH))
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
    with pytest.raises(errors.RaiseException, match="attempt mismatch"):
        accountant.execute(RESERVE, (scope, "v1", attempt, "slurm", "b" * 64, 7, 3))
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(7, 3, 1)]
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
    with pytest.raises(errors.RaiseException, match="inactive"):
        accountant.execute(RESERVE, args)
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


def test_cross_scope_conflict(logins: dict[str, Connection], scope: str) -> None:
    accountant, approver = logins["accountant"], logins["approver"]
    other = uuid4().hex
    approver.execute(APPROVE, (other,))
    approver.execute(ALLOW, (other, "slurm", 10, 4))
    a, b = uuid4(), uuid4()
    for key, attempt in ((scope, a), (other, b)):
        accountant.execute(RESERVE, (key, "v1", attempt, "slurm", HASH, 1, 0))
        now = accountant.execute("SELECT clock_timestamp()").fetchall()[0][0]
        accountant.execute(SETTLE, (attempt, "meter", key, now, 1, 0, False))
    assert accountant.execute(
        SETTLE, (a, "meter", other, now, 1, 0, False)
    ).fetchall() == [("conflict",)]
    for key in (scope, other):
        with pytest.raises(errors.RaiseException, match="inactive"):
            accountant.execute(RESERVE, (key, "v1", uuid4(), "slurm", HASH, 1, 0))


@pytest.mark.parametrize("revoke", [False, True])
def test_stale_snapshot(
    logins: dict[str, Connection], scope: str, revoke: bool
) -> None:
    owner, accountant = logins["owner"], logins["accountant"]
    info = accountant.info
    try:
        with (
            connect(info.dbname, info.user) as stale,
            pytest.raises(errors.SerializationFailure),
            stale.transaction(),
        ):
            stale.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            stale.execute(BALANCE, (scope, "slurm"))
            if revoke:
                owner.execute(
                    "UPDATE authority.principal SET enabled = false WHERE duty = 'approver'"
                )
            else:
                accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 6, 0))
            stale.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 6, 0))
        if revoke:
            with pytest.raises(errors.RaiseException, match="inactive"):
                accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))
    finally:
        if revoke:
            owner.execute(
                "UPDATE authority.principal SET enabled = true WHERE duty = 'approver'"
            )


def test_overlapping_settlements(logins: dict[str, Connection], scope: str) -> None:
    accountant = logins["accountant"]
    attempt = uuid4()
    args = (scope, "v1", attempt, "slurm", HASH, 7, 3)
    accountant.execute(RESERVE, args)
    accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 3, 1))
    now = accountant.execute("SELECT clock_timestamp()").fetchall()[0][0]
    receipt = (attempt, "meter", scope, now, 4, 1, False)
    with (
        pytest.raises(errors.RaiseException, match="requires read committed"),
        accountant.transaction(),
    ):
        accountant.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        accountant.execute(SETTLE, receipt)
    with connect(accountant.info.dbname, accountant.info.user) as second:
        with accountant.transaction():
            assert accountant.execute(SETTLE, receipt).fetchall() == [("settled",)]
            second.execute("SET lock_timeout = '100ms'")
            with pytest.raises(errors.LockNotAvailable):
                second.execute(SETTLE, receipt)
        assert second.execute(SETTLE, receipt).fetchall() == [("replay",)]
    assert accountant.execute(RESERVE, args).fetchall() == [(False,)]
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(7, 2, 1)]
    for units, gpu in ((4, 0), (1, 3)):
        with pytest.raises(errors.RaiseException, match="ceiling"):
            accountant.execute(
                RESERVE, (scope, "v1", uuid4(), "slurm", HASH, units, gpu)
            )
    accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 3, 2))
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(10, 4, 2)]


def test_historical_attribution_and_adjudication(
    logins: dict[str, Connection], scope: str
) -> None:
    owner = logins["owner"]
    reviewer = logins["reviewer"]
    producer = logins["producer"].info.user
    decide = "SELECT authority.record_verdict(%s, %s, %s, %s, 'reject', %s)"
    try:
        owner.execute(
            "UPDATE authority.principal SET enabled = false WHERE duty = 'producer'"
        )
        for subject, first, second in (
            (HASH, "individual", "adjudication"),
            ("b" * 64, "adjudication", "individual"),
        ):
            reviewer.execute(decide, (scope, subject, first, producer, HASH))
            with pytest.raises(errors.RaiseException, match="separate reviewer"):
                reviewer.execute(decide, (scope, subject, second, producer, HASH))
    finally:
        owner.execute(
            "UPDATE authority.principal SET enabled = true WHERE duty = 'producer'"
        )


def wait_for_lock(blocker: Connection, waiter: Connection) -> None:
    until = monotonic() + 3
    while monotonic() < until:
        if blocker.execute(
            "SELECT pg_backend_pid() = ANY(pg_blocking_pids(%s))",
            (waiter.info.backend_pid,),
        ).fetchall() == [(True,)]:
            return
        sleep(0.01)
    pytest.fail("expected the second transaction to block")


@pytest.mark.parametrize(
    "kind", ["verdict", "promotion", "route", "reservation", "new_reservation"]
)
def test_expiry_during_write(
    logins: dict[str, Connection], scope: str, kind: str
) -> None:
    owner = logins["owner"]
    table = "reservation" if kind == "new_reservation" else kind
    writer = logins[
        {"reservation": "accountant", "verdict": "reviewer"}.get(table, "approver")
    ]
    replay = (scope, "v1", uuid4(), "slurm", HASH, 1, 0)
    if kind == "reservation":
        writer.execute(RESERVE, replay)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with owner.transaction():
            if kind == "verdict":
                owner.execute(
                    "SELECT * FROM authority.principal WHERE duty = 'producer' FOR UPDATE"
                )
            else:
                owner.execute(
                    sql.SQL("LOCK TABLE authority.{} IN ACCESS EXCLUSIVE MODE").format(
                        sql.Identifier(table)
                    )
                )
            with connect(owner.info.dbname, owner.info.user) as clock:
                deadline = clock.execute(
                    "UPDATE authority.scope SET expires_at = clock_timestamp() + interval '1 second' WHERE scope_id = %s RETURNING expires_at",
                    (scope,),
                ).fetchall()[0][0]
            if kind == "verdict":
                future = pool.submit(
                    writer.execute,
                    VERDICT,
                    (scope, HASH, logins["producer"].info.user, HASH),
                )
            elif table == "reservation":
                future = pool.submit(writer.execute, RESERVE, replay)
            elif kind == "promotion":
                future = pool.submit(writer.execute, PROMOTE, (scope, HASH))
            else:
                future = pool.submit(writer.execute, ALLOW, (scope, "model", 100, 0))
            wait_for_lock(owner, writer)
            owner.execute("SELECT pg_sleep_until(%s)", (deadline,))
        with pytest.raises(errors.RaiseException, match="inactive"):
            future.result()
    assert owner.execute(
        sql.SQL("SELECT count(*) FROM authority.{} WHERE scope_id = %s").format(
            sql.Identifier(table)
        ),
        (scope,),
    ).fetchall() == [(1 if kind in ("route", "reservation") else 0,)]
    if kind == "new_reservation":
        assert owner.execute(BALANCE, (scope, "slurm")).fetchall() == [(0, 0, 0)]


@pytest.mark.parametrize("order", ["before", "after", "overlap"])
def test_disputed_receipt_order(
    logins: dict[str, Connection], scope: str, order: str
) -> None:
    first, approver = logins["accountant"], logins["approver"]
    other = uuid4().hex
    approver.execute(APPROVE, (other,))
    approver.execute(ALLOW, (other, "slurm", 10, 4))
    a, b = uuid4(), uuid4()
    for key, attempt in ((scope, a), (other, b)):
        first.execute(RESERVE, (key, "v1", attempt, "slurm", HASH, 2, 0))
    now = first.execute("SELECT clock_timestamp()").fetchall()[0][0]
    changed = (a, "meter", other, now, 1, 0, False)
    original = (b, "meter", other, now, 1, 0, False)
    if order != "after":
        first.execute(SETTLE, (a, "meter", scope, now, 1, 0, False))
    if order == "before":
        assert first.execute(SETTLE, changed).fetchall() == [("conflict",)]
        assert first.execute(SETTLE, original).fetchall() == [("conflict",)]
        assert first.execute(BALANCE, (other, "slurm")).fetchall() == [(2, 0, 1)]
    elif order == "after":
        first.execute(SETTLE, original)
        assert first.execute(SETTLE, changed).fetchall() == [("conflict",)]
    else:
        with (
            connect(first.info.dbname, first.info.user) as second,
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            with first.transaction():
                first.execute(SETTLE, original)
                future = pool.submit(second.execute, SETTLE, changed)
                wait_for_lock(first, second)
            assert future.result().fetchall() == [("conflict",)]
    for key in (scope, other):
        with pytest.raises(errors.RaiseException, match="inactive"):
            first.execute(RESERVE, (key, "v1", uuid4(), "slurm", HASH, 1, 0))


@pytest.mark.parametrize("usage", [(1, 0), (6, 1), (2, 3)])
def test_stale_during_settlement(
    logins: dict[str, Connection], scope: str, usage: tuple[int, int]
) -> None:
    owner, accountant = logins["owner"], logins["accountant"]
    attempt = uuid4()
    owner.execute(
        "UPDATE authority.route SET max_age_seconds = 1 WHERE scope_id = %s", (scope,)
    )
    accountant.execute(RESERVE, (scope, "v1", attempt, "slurm", HASH, 5, 2))
    with ThreadPoolExecutor(max_workers=1) as pool:
        with owner.transaction():
            owner.execute("LOCK TABLE authority.receipt IN SHARE MODE")
            observed = owner.execute("SELECT clock_timestamp()").fetchall()[0][0]
            args = (attempt, "meter", scope, observed, *usage, False)
            future = pool.submit(accountant.execute, SETTLE, args)
            wait_for_lock(owner, accountant)
            owner.execute(
                "SELECT pg_sleep_until(%s + interval '1 second')", (observed,)
            )
        if usage == (1, 0):
            with pytest.raises(errors.RaiseException, match="stale receipt"):
                future.result()
            assert (
                owner.execute(
                    "SELECT * FROM authority.receipt_claim WHERE first_attempt = %s",
                    (attempt,),
                ).fetchall()
                == []
            )
        else:
            assert future.result().fetchall() == [("conflict",)]
            with pytest.raises(errors.RaiseException, match="inactive"):
                accountant.execute(RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0))
            assert owner.execute(
                "SELECT disputed FROM authority.receipt_claim WHERE first_attempt = %s",
                (attempt,),
            ).fetchall() == [(True,)]
    assert accountant.execute(BALANCE, (scope, "slurm")).fetchall() == [(5, 2, 1)]
