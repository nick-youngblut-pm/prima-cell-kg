"""Run packaged Alembic revisions on an existing, trusted PostgreSQL target."""

from io import StringIO
from pathlib import Path
from threading import RLock
from typing import Literal

import psycopg
from alembic import command, op
from alembic.config import Config
from alembic.script import ScriptDirectory
from psycopg import sql

type Database = psycopg.Connection[tuple[object, ...]]
type Target = Literal["working", "protected", "serving"]
ROOT = Path(__file__).with_name("migrations")
TRACKS: tuple[Target, ...] = ("working", "protected", "serving")
# Alembic proxies for env.py and op are process-global during generation.
_RENDER = RLock()


def _config(target: Target, namespace: str = "public") -> Config:
    if target not in TRACKS:
        raise ValueError("Unknown schema target")
    config = Config(output_buffer=StringIO())
    config.set_main_option("script_location", str(ROOT).replace("%", "%%"))
    config.set_main_option("path_separator", "os")
    config.set_main_option(
        "version_locations", str(ROOT / target / "versions").replace("%", "%%")
    )
    config.attributes.update(table=f"alembic_{target}", namespace=namespace)
    return config


def _history(target: Target) -> list[str]:
    script = ScriptDirectory.from_config(_config(target))
    revisions = [item.revision for item in script.walk_revisions()]
    if not revisions or len(script.get_heads()) != 1 or len(script.get_bases()) != 1:
        raise RuntimeError("Expected one linear revision history")
    return revisions[::-1]


def head_revision(target: Target) -> str:
    return _history(target)[-1]


def apply_sql(filename: str) -> None:
    """Emit a reviewed SQL resource verbatim, including dollar-quoted functions."""
    if Path(filename).name != filename or not filename.endswith(".sql"):
        raise ValueError("Expected a packaged migration")
    op.get_context().impl.static_output((ROOT / filename).read_text(encoding="utf-8"))


class RevisionVisibilityError(RuntimeError):
    """The role cannot establish the complete revision state."""


def _current(db: Database, target: Target, namespace: str) -> str | None:
    table = f"alembic_{target}"
    present = db.execute(
        """SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
           ON n.oid=c.relnamespace WHERE n.nspname=%s AND c.relname=%s""",
        (namespace, table),
    ).fetchone()
    if not present:
        return None
    name = sql.Identifier(namespace, table)
    row = db.execute(
        sql.SQL(
            "SELECT pg_catalog.row_security_active(%s::text), count(*), min(version_num) FROM {}"
        ).format(name),
        (name.as_string(db),),
    ).fetchone()
    assert row is not None
    if row[0]:
        raise RevisionVisibilityError("Revision table has active row security")
    if row[1] != 1:
        raise RuntimeError("Ambiguous or empty revision table")
    return str(row[2])


def verify_revision(
    db: Database,
    target: Target,
    expected: str | None = None,
    *,
    namespace: str = "public",
) -> str:
    """Check exact compatibility without changing the database."""
    revisions = _history(target)
    wanted = revisions[-1] if expected is None else expected
    if wanted not in revisions or _current(db, target, namespace) != wanted:
        raise RuntimeError("Unsupported or missing schema revision")
    return wanted


def verify_ledger(db: Database, namespace: str = "public") -> str:
    """The rights API accepts known working revisions starting at w002_rights."""
    versions = _history("working")
    actual = _current(db, "working", namespace)
    if actual not in versions[versions.index("w002_rights") :]:
        raise RuntimeError("Unsupported or missing ledger revision")
    return str(actual)


def _render(target: Target, namespace: str, current: str | None, wanted: str) -> str:
    with _RENDER:
        config = _config(target, namespace)
        command.upgrade(
            config, f"{'base' if current is None else current}:{wanted}", sql=True
        )
        assert isinstance(config.output_buffer, StringIO)
        return config.output_buffer.getvalue()


def upgrade(
    db: Database,
    target: Target,
    revision: str | None = None,
    *,
    protected_admin: str | None = None,
    namespace: str = "public",
) -> str:
    """Apply a forward-only history atomically, preserving the caller's transaction.

    The deployment supplies the independently provisioned administrator identity.
    PostgreSQL grants enforce it. This helper never connects or changes roles.
    """
    identity = (protected_admin, protected_admin) if protected_admin else None
    return _upgrade(
        db, target, revision, namespace=namespace, protected_identity=identity
    )


def _upgrade(
    db: Database,
    target: Target,
    revision: str | None,
    *,
    namespace: str = "public",
    protected_identity: tuple[str, str] | None = None,
) -> str:
    """Only the restricted development launcher supplies a split identity."""
    revisions = _history(target)
    wanted = revisions[-1] if revision is None else revision
    if wanted not in revisions or (namespace != "public" and wanted != "w002_rights"):
        raise RuntimeError("Unsupported schema revision or namespace")
    with db.transaction():
        if db.execute("SHOW transaction_isolation").fetchone() != ("read committed",):
            raise RuntimeError("Migrations require READ COMMITTED")
        identity = db.execute("SELECT session_user, current_user").fetchone()
        if target == "protected" and (
            not protected_identity or identity != protected_identity
        ):
            raise PermissionError("Independent protected administrator required")
        db.execute("SELECT pg_catalog.pg_advisory_xact_lock(735856, 1)")
        # Check all namespaces, including custom rights ledgers. A working
        # migrator does not need read access to any protected control table.
        incompatible = (
            ["alembic_serving"]
            if target != "serving"
            else ["alembic_protected", "alembic_working", "source_release"]
        )
        if db.execute(
            """SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
               ON n.oid=c.relnamespace WHERE c.relname = ANY(%s)
               AND n.nspname !~ '^pg_' LIMIT 1""",
            (incompatible,),
        ).fetchone():
            raise RuntimeError("Serving requires a separate target database")
        current = _current(db, target, namespace)
        if (
            target == "serving"
            and current is None
            and db.execute(
                """SELECT 1 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n
               ON n.oid=c.relnamespace WHERE n.nspname !~ '^pg_'
               AND n.nspname <> 'information_schema' LIMIT 1"""
            ).fetchone()
        ):
            raise RuntimeError("Serving requires an empty database")
        if current == wanted:
            return wanted
        if current is not None and current not in revisions[: revisions.index(wanted)]:
            raise RuntimeError("Unsupported revision or downgrade")
        previous = db.execute("SHOW search_path").fetchone()
        assert previous is not None
        db.execute(
            sql.SQL("SET LOCAL search_path TO {}, pg_temp").format(
                sql.Identifier(namespace)
            )
        )
        if db.execute("SELECT pg_catalog.current_schema()").fetchone() != (namespace,):
            raise RuntimeError("Migration namespace does not match the search path")
        db.execute(sql.SQL(_render(target, namespace, current, wanted)))
        db.execute(
            "SELECT pg_catalog.set_config('search_path', %s, true)", (previous[0],)
        )
        return verify_revision(db, target, wanted, namespace=namespace)


def ensure_working(db: Database, minimum: str) -> str:
    """Install a working feature without downgrading an already newer revision.

    Only the packaged linear history is compatible. Explicit upgrade targets
    still require an exact match, including when a newer revision is present.
    """
    revisions = _history("working")
    if minimum not in revisions:
        raise RuntimeError("Unknown minimum working revision")
    with db.transaction():
        if db.execute("SHOW transaction_isolation").fetchone() != ("read committed",):
            raise RuntimeError("Migrations require READ COMMITTED")
        # Choose the target after any other migration has committed. The
        # exact upgrader reuses this transaction lock and verifies the target.
        db.execute("SELECT pg_catalog.pg_advisory_xact_lock(735856, 1)")
        current = _current(db, "working", "public")
        if current is not None and current in revisions[revisions.index(minimum) :]:
            return upgrade(db, "working", current)
        return upgrade(db, "working", minimum)
