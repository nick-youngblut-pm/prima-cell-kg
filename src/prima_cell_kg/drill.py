"""Live denial checks for one synthetic development database.

Each run covers one target. Records are disposable, share the drill prefix and
end in a held scope. The drill refuses any database with other records in it.
"""

from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from threading import Barrier
from typing import Any
from uuid import UUID, uuid4

import psycopg
from psycopg import errors, sql

from prima_cell_kg import duties
from prima_cell_kg.cloudsql import AccessDenied
from prima_cell_kg.development import VIEWS
from prima_cell_kg.provision import _enrolled, _protected, _rights, _working
from prima_cell_kg.schema import Database

# Open a fresh autocommit session for a duty on a physical database.
type Connect = Callable[[str, str], AbstractContextManager[Database]]

PREFIX = "drill-"
SYNTHETIC_RELEASE = "two-context-release"
_ALLOWED = {
    "private": {"approver", "accountant", "reviewer", "admission", "publication"},
    "snapshot": {"reader"},
    "sibling": {"sibling_reader"},
}
TARGETS = (*_ALLOWED, "postgres", "template1")
_DATABASE_DUTIES = set().union(*_ALLOWED.values())
# Tables filled by migrations and enrollment, or tied to a scope checked below
_EXPECTED_ROWS = {
    "public.alembic_working",
    "public.alembic_protected",
    "kg.predicate",
    "kg.predicate_label",
    "kg.endpoint_rule",
    "rehearsal.publisher",
    *(
        "authority." + name
        for name in (
            "principal",
            "scope",
            "route",
            "reservation",
            "receipt",
            "receipt_claim",
            "promotion",
            "verdict",
        )
    ),
}
_WRITES = {
    "INSERT": "INSERT INTO {} DEFAULT VALUES",
    "UPDATE": "UPDATE {} SET {} = DEFAULT WHERE false",
    "DELETE": "DELETE FROM {} WHERE false",
    "TRUNCATE": "TRUNCATE {}",
}


@dataclass(frozen=True)
class Check:
    identity: str
    action: str
    expected: str
    observed: str

    @property
    def passed(self) -> bool:
        return self.expected == self.observed


def _require_synthetic(connect: Connect, target: str, database: str) -> None:
    if target == "private":
        with connect("accountant", database) as db:
            # Sizes are visible without access to the rows themselves.
            filled = {
                str(row[0])
                for row in db.execute(
                    """SELECT n.nspname || '.' || c.relname
                       FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                       WHERE c.relkind='r' AND n.nspname !~ '^pg_'
                         AND n.nspname <> 'information_schema' AND pg_relation_size(c.oid) > 0"""
                )
            }
            scopes = db.execute("SELECT scope_id FROM authority.scope").fetchall()
        if filled - _EXPECTED_ROWS or any(
            not str(scope).startswith(PREFIX) for (scope,) in scopes
        ):
            raise ValueError("The drill refuses a database with other records")
    elif target in _ALLOWED:
        (duty,) = _ALLOWED[target]
        with connect(duty, database) as db:
            if db.execute("SELECT release_id FROM serving.snapshot").fetchall() != [
                (SYNTHETIC_RELEASE,)
            ]:
                raise ValueError("The drill refuses a nonsynthetic release")


def _refusal(connect: Connect, duty: str, database: str) -> str:
    """Only an explicit refusal counts. A timeout or missing object proves nothing."""
    try:
        with connect(duty, database):
            return "connected"
    except AccessDenied:
        # A database identity must reach PostgreSQL for its refusal to count.
        return "inconclusive" if duty in _DATABASE_DUTIES else "denied"
    except psycopg.OperationalError as error:
        text = str(error)
        if "permission denied for database" in text or (
            duty not in _DATABASE_DUTIES
            and "Cloud SQL IAM" in text
            and "authentication failed" in text
        ):
            return "denied"
        return "inconclusive"
    except Exception as error:  # noqa: BLE001 - record it and continue with the others
        return f"inconclusive: {type(error).__name__}"


def _attempt(db: Database, query: sql.Composed) -> str:
    try:
        with db.transaction(force_rollback=True):
            db.execute(query)
    except errors.InsufficientPrivilege:
        return "denied"
    except psycopg.Error as error:
        return f"inconclusive: {type(error).__name__}"
    return "allowed"


def _objects(db: Database) -> Iterator[tuple[str, str, bool, sql.Composed | None]]:
    """List every privilege on every application object with a safe probe.

    A None probe leaves the catalog answer alone, for actions PostgreSQL rejects
    for another reason before it checks the privilege.
    """
    schemas = """n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'"""
    for name, usage, create in db.execute(
        f"""SELECT nspname, has_schema_privilege(oid,'USAGE'), has_schema_privilege(oid,'CREATE')
            FROM pg_namespace n WHERE {schemas} ORDER BY 1"""
    ).fetchall():
        table = sql.Identifier(str(name), "drill_probe")
        yield "USAGE", str(name), bool(usage), None
        yield (
            "CREATE",
            str(name),
            bool(create),
            sql.SQL("CREATE TABLE {} (id int)").format(table),
        )
    for schema, name, kind, column, *held in db.execute(
        f"""SELECT n.nspname, c.relname, c.relkind::text,
                   (SELECT attname FROM pg_attribute WHERE attrelid=c.oid AND attnum=1),
                   has_any_column_privilege(c.oid,'SELECT'),
                   has_any_column_privilege(c.oid,'INSERT'),
                   has_any_column_privilege(c.oid,'UPDATE'),
                   has_table_privilege(c.oid,'DELETE'), has_table_privilege(c.oid,'TRUNCATE')
            FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE c.relkind IN ('r','p','v','m','S') AND {schemas} ORDER BY 1, 2"""
    ).fetchall():
        relation = sql.Identifier(str(schema), str(name))
        probes = {"SELECT": sql.SQL("SELECT FROM {} LIMIT 0").format(relation)}
        if kind in ("r", "p"):
            probes |= {
                action: sql.SQL(query).format(relation, sql.Identifier(str(column)))
                for action, query in _WRITES.items()
            }
        for action, value in zip(("SELECT", *_WRITES), held, strict=True):
            yield action, f"{schema}.{name}", bool(value), probes.get(action)
    for schema, name, arguments, execute, probe in db.execute(
        f"""SELECT n.nspname, p.proname,
                   ARRAY(SELECT format_type(t, NULL) FROM unnest(p.proargtypes) WITH ORDINALITY a(t, i)
                         ORDER BY i),
                   has_function_privilege(p.oid,'EXECUTE'),
                   p.prokind='f' AND NOT p.proisstrict AND p.prorettype <> 'trigger'::regtype
            FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
            WHERE {schemas} ORDER BY 1, 2"""
    ).fetchall():
        assert isinstance(arguments, list)
        call = sql.SQL("SELECT {}({})").format(
            sql.Identifier(str(schema), str(name)),
            # Type names come from format_type, which quotes them.
            sql.SQL(", ").join(sql.SQL(f"NULL::{item}") for item in arguments),
        )
        yield "EXECUTE", f"{schema}.{name}", bool(execute), call if probe else None


def _matrix(
    db: Database, duty: str, marker: str, granted: set[tuple[str, str]]
) -> list[Check]:
    """Compare every object privilege, then try each forbidden action for real."""
    checks = []
    seen = set()
    for action, name, held, probe in _objects(db):
        seen.add((action, name))
        expected = "allowed" if (action, name) in granted else "denied"
        observed = "allowed" if held else "denied"
        # Never run a write or call that the catalog says would succeed.
        if probe is not None and (not held or action == "SELECT"):
            observed = _attempt(db, probe)
        checks.append(Check(duty, f"{action} {name}", expected, observed))
    checks += [
        Check(duty, f"{action} {name}", "allowed", "missing object")
        for action, name in sorted(granted - seen)
    ]
    statements = {
        "create temporary table": sql.Composed(
            [sql.SQL("CREATE TEMP TABLE drill_probe (id int)")]
        ),
        "create schema": sql.Composed([sql.SQL("CREATE SCHEMA drill_probe")]),
        "create role": sql.Composed([sql.SQL("CREATE ROLE drill_probe")]),
    }
    for (role,) in db.execute(
        "SELECT rolname FROM pg_roles WHERE rolname <> ALL(%s) ORDER BY 1",
        ([marker, db.info.user],),
    ).fetchall():
        statements[f"assume {role}"] = sql.SQL("SET LOCAL ROLE {}").format(
            sql.Identifier(str(role))
        )
    return checks + [
        Check(duty, action, "denied", _attempt(db, query))
        for action, query in statements.items()
    ]


def _together[T](count: int, run: Callable[[int, Barrier], T]) -> list[T]:
    barrier = Barrier(count, timeout=120)
    with ThreadPoolExecutor(max_workers=count) as pool:
        return list(pool.map(lambda index: run(index, barrier), range(count)))


def _accounting(connect: Connect, database: str) -> list[Check]:
    """Race one budget, settle it twice and finish by holding the scope."""
    scope, policy, digest = PREFIX + uuid4().hex, "drill-v1", "0" * 64
    bound = {
        "ceiling": 100,
        "gpu_seconds_ceiling": 0,
        "source_id": scope,
        "max_age_seconds": 600,
    }
    attempts = [uuid4() for _ in range(4)]
    with connect("approver", database) as db:
        row = db.execute("SELECT clock_timestamp() + interval '15 minutes'").fetchone()
        assert row is not None and isinstance(row[0], datetime)
        duties.approve_scope(db, scope, policy, row[0])
        duties.allow_route(
            db,
            {"slurm": bound},
            scope,
            "slurm",
            ceiling=100,
            gpu_seconds=0,
            source_id=scope,
            max_age_seconds=600,
        )

    def reserve(db: Database, attempt: UUID) -> str:
        try:
            new = duties.reserve(db, scope, policy, attempt, "slurm", digest, 60, 0)
        except errors.RaiseException as error:
            return error.diag.message_primary or ""
        return "reserved" if new else "replay"

    def contend(index: int, barrier: Barrier) -> str:
        with connect("accountant", database) as db:
            barrier.wait()
            return reserve(db, attempts[index])

    outcomes = _together(len(attempts), contend)
    checks = [
        Check(
            "accountant",
            "race four reservations for one budget",
            str(["ceiling exceeded"] * 3 + ["reserved"]),
            str(sorted(outcomes)),
        )
    ]
    if not checks[0].passed:
        return checks
    attempt = attempts[outcomes.index("reserved")]
    balance = """SELECT charged::bigint, outstanding, clock_timestamp()
                 FROM authority.exposure WHERE scope_id=%s"""
    with connect("accountant", database) as db:
        checks.append(
            Check(
                "accountant", "repeat the reservation", "replay", reserve(db, attempt)
            )
        )
        row = db.execute(balance, (scope,)).fetchone()
        assert row is not None and isinstance(row[2], datetime)
        checks.append(Check("accountant", "hold the bound", "(60, 1)", str(row[:2])))
        receipt = duties.Receipt(attempt, scope, "final", row[2], 40, 0, False)

        def settle(_: int, barrier: Barrier) -> str:
            with connect("accountant", database) as session:
                barrier.wait()
                return duties.settle(session, receipt)

        checks.append(
            Check(
                "accountant",
                "settle one receipt twice at once",
                str(["replay", "settled"]),
                str(sorted(_together(2, settle))),
            )
        )
        row = db.execute(balance, (scope,)).fetchone()
        assert row is not None
        checks.append(Check("accountant", "charge once", "(40, 0)", str(row[:2])))
        changed = duties.Receipt(
            attempt, scope, "other", receipt.observed_at, 1, 0, False
        )
        checks.append(
            Check(
                "accountant",
                "report a changed receipt",
                "conflict",
                duties.settle(db, changed),
            )
        )
        checks.append(
            Check(
                "accountant",
                "reserve in a held scope",
                "inactive scope",
                reserve(db, uuid4()),
            )
        )
    return checks


def _granted(config: dict[str, Any], target: str, login: str) -> set[tuple[str, str]]:
    if target == "private":
        grants = _working(config) | _protected(config) | _enrolled(config)
    else:
        grants = _rights(login, "USAGE", "serving") | _rights(
            login,
            "SELECT",
            " ".join(["public.alembic_serving", *("serving." + v for v in VIEWS)]),
        )
    grants |= _rights(login, "USAGE", "public")
    return {(action, name) for who, action, name in grants if who == login}


def run(connect: Connect, plan: dict[str, Any], target: str) -> list[Check]:
    """Return every check. The caller fails the drill unless all of them passed."""
    if target not in TARGETS:
        raise ValueError("Unknown drill target")
    config = plan["sql"]
    database = config["databases"].get(target, target)
    allowed = _ALLOWED.get(target, set())
    _require_synthetic(connect, target, database)
    checks = [
        Check(duty, "connect", "denied", _refusal(connect, duty, database))
        for duty in sorted(plan["service_accounts"].keys() - allowed)
        if duty != "administrator"
    ]
    for duty in sorted(allowed):
        login = plan["service_accounts"][duty].removesuffix(".gserviceaccount.com")
        with connect(duty, database) as db:
            checks += _matrix(
                db, duty, config["iam_marker"], _granted(config, target, login)
            )
    if target == "private":
        checks += _accounting(connect, database)
    return checks
