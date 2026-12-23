"""Restricted development script. The owner supplies already authenticated sessions."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from prima_cell_kg.development import HISTORIES, VIEWS, development_plan
from prima_cell_kg.schema import Database, upgrade, verify_revision


def plan_digest(plan: dict[str, Any]) -> str:
    """Fingerprint for independent approval. Never self-approve at execution."""
    payload = json.dumps(plan, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _require_idle(db: Database) -> None:
    if db.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise ValueError("Idle session required")


@dataclass(frozen=True)
class Target:
    """Construct in a trusted launcher for each step, using fresh owner metadata."""

    settings: Path
    owner_pin: Path
    approved_digest: str
    effective_project: str
    resource_project: str
    connection_name: str
    tier: str

    def _checked(
        self,
        db: Database,
        *,
        provisioner: bool = False,
        maintenance: bool = False,
    ) -> dict[str, Any]:
        plan = development_plan(
            self.settings,
            owner_pin=self.owner_pin,
            effective_project=self.effective_project,
            resource_project=self.resource_project,
        )
        config: dict[str, Any] = plan["sql"]
        if (
            self.tier not in HISTORIES
            or self.connection_name != config["connection_name"]
            or self.approved_digest != plan_digest(plan)
        ):
            raise ValueError("Unapproved database target")
        database = "postgres" if maintenance else config["databases"][self.tier]
        duty = "provisioner" if provisioner else HISTORIES[self.tier]
        login = config["administrators"][duty]
        row = db.execute(
            """
            SELECT current_database(), session_user, current_user, me.rolcreatedb
            FROM pg_catalog.pg_roles me
            WHERE me.rolname = current_user
              AND NOT (me.rolsuper OR me.rolcreaterole OR me.rolreplication OR me.rolbypassrls)
            """
        ).fetchone()
        if row != (database, login, login, provisioner):
            raise PermissionError("Unexpected database or administrator")
        _membership(db, login, config["iam_marker"])
        return config

    def create_empty(self, admin: Database) -> None:
        """Provisioner only. A failed initialization leaves connections disabled."""
        _require_idle(admin)
        if not admin.autocommit:
            raise ValueError("Idle autocommit session required")
        config = self._checked(admin, provisioner=True, maintenance=True)
        database = sql.Identifier(config["databases"][self.tier])
        owner = sql.Identifier(config["administrators"][HISTORIES[self.tier]])
        admin.execute(
            sql.SQL(
                "CREATE DATABASE {} TEMPLATE template0 ALLOW_CONNECTIONS false"
            ).format(database)
        )
        with admin.transaction():
            admin.execute(
                sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(database)
            )
            admin.execute(
                sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(database, owner)
            )
            admin.execute(
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {} WITH GRANT OPTION").format(
                    database, owner
                )
            )
            admin.execute(
                sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS true").format(database)
            )

    def prepare(self, db: Database) -> None:
        """Provisioner only, on the newly created target."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db, provisioner=True)
            owner = sql.Identifier(config["administrators"][HISTORIES[self.tier]])
            db.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            db.execute(sql.SQL("GRANT CREATE ON SCHEMA public TO {}").format(owner))
            db.execute(
                sql.SQL("GRANT USAGE ON SCHEMA public TO {} WITH GRANT OPTION").format(
                    owner
                )
            )

    def migrate(self, db: Database) -> str:
        """Run only as the independently pinned migration login for this history."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            history = HISTORIES[self.tier]
            if history == "serving":
                raise ValueError("Only the restore loader may migrate serving")
            revision = config["revisions"][history]
            db.execute(
                "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC"
            )
            if history == "protected":
                upgrade(
                    db,
                    history,
                    revision,
                    protected_admin=config["administrators"][history],
                )
            else:
                upgrade(db, history, revision)
            return verify_revision(db, history, revision)

    def grant_authority(self, db: Database) -> str:
        """Open only the roles already enrolled by the protected owner."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            revision = config["revisions"]["protected"]
            if self.tier != "authority" or revision not in (
                "p001_authority",
                "p002_promotion",
            ):
                raise ValueError("Unsupported authority target")
            _closed(db, config)
            verify_revision(db, "protected", revision)
            for duty, login in config["principals"].items():
                _isolated(db, login, config)
                model = config["models"].get(duty, {})
                row = db.execute(
                    """SELECT p.duty, p.model, p.model_version
                       FROM authority.principal p
                       JOIN pg_roles r ON r.oid=p.role_id AND r.rolname=p.login
                       WHERE p.enabled AND p.login=%s FOR SHARE OF p""",
                    (login,),
                ).fetchone()
                if row != (duty, model.get("name"), model.get("version")):
                    raise PermissionError("Missing or mismatched enrollment")
                _check_enrollment(db, login, duty)
                if duty != "producer":
                    _connect(db, config["databases"][self.tier], login)
            return str(revision)

    def restore_and_grant(self, db: Database, directory: Path) -> str:
        """Restore a fresh target and reverify before granting its dedicated reader."""
        from prima_cell_kg.export import SERVING, restore_release, verify_restore

        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            job = config["restores"].get(self.tier)
            if not job or config["revisions"]["serving"] != SERVING:
                raise ValueError("Approved serving restore required")
            _closed(db, config)
            _isolated(db, job["reader"], config)
            db.execute(
                "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC"
            )
        # The loader owns migration and commits the private load independently.
        digest = job["manifest_sha256"]
        loaded = restore_release(db, directory, digest)
        with db.transaction():
            config = self._checked(db)
            _closed(db, config)
            login = job["reader"]
            _isolated(db, login, config)
            _check_views(db, login)
            db.execute("SET LOCAL row_security = off")
            if verify_restore(db, directory, digest) != loaded:
                raise RuntimeError("Restore receipt changed")
            reader = sql.Identifier(login)
            db.execute(sql.SQL("GRANT USAGE ON SCHEMA serving TO {}").format(reader))
            views = sql.SQL(", ").join(sql.Identifier("serving", v) for v in VIEWS)
            db.execute(
                sql.SQL("GRANT SELECT ON public.alembic_serving, {} TO {}").format(
                    views, reader
                )
            )
            _connect(db, config["databases"][self.tier], login)
            return loaded.serving_revision


def _closed(db: Database, config: dict[str, Any]) -> None:
    db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
    db.execute("SELECT pg_advisory_xact_lock(735856, 1)")
    if (
        db.execute(
            """SELECT FROM pg_database d
           WHERE d.datname=current_database() AND pg_get_userbyid(d.datdba)=%s
             AND NOT EXISTS (
               SELECT FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
               WHERE a.grantee<>d.datdba
                 AND NOT EXISTS (SELECT FROM pg_roles WHERE oid=a.grantee AND rolname=current_user)
           ) AND NOT EXISTS (
               SELECT FROM pg_stat_activity WHERE datid=d.oid AND pid<>pg_backend_pid()
                 AND (backend_type='client backend' OR (backend_type IS NULL AND usesysid IS NOT NULL))
           )""",
            (config["administrators"]["provisioner"],),
        ).fetchone()
        is None
    ):
        raise PermissionError("Exclusive closed database required")


def _membership(db: Database, login: str, marker: str) -> None:
    """Only the pinned service-account marker may appear, with no object rights."""
    memberships = db.execute(
        """SELECT CASE WHEN m.member=r.oid AND NOT m.admin_option AND NOT
                 (g.rolcanlogin OR g.rolsuper OR g.rolcreatedb OR g.rolcreaterole
                  OR g.rolreplication OR g.rolbypassrls)
               AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members WHERE member=g.oid)
               AND NOT EXISTS (
                   SELECT FROM pg_catalog.pg_shdepend
                   WHERE refclassid='pg_catalog.pg_authid'::regclass AND refobjid=g.oid
                     AND classid<>'pg_catalog.pg_auth_members'::regclass
               ) THEN g.rolname END
           FROM pg_catalog.pg_roles r JOIN pg_catalog.pg_auth_members m
             ON r.oid IN (m.member, m.roleid)
           JOIN pg_catalog.pg_roles g ON g.oid=m.roleid WHERE r.rolname=%s""",
        (login,),
    ).fetchall()
    if memberships != ([(marker,)] if marker else []):
        raise PermissionError("Unexpected database role membership")


def _isolated(db: Database, login: str, config: dict[str, Any]) -> None:
    _membership(db, login, config["iam_marker"])
    if (
        db.execute(
            """SELECT FROM pg_roles r WHERE rolname=%s AND rolcanlogin AND NOT
           (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)
           AND NOT EXISTS (
               SELECT FROM pg_database d WHERE d.datdba=r.oid
                 OR EXISTS (SELECT FROM aclexplode(d.datacl) WHERE grantee=r.oid)
                 OR (d.datname=ANY(%s) AND has_database_privilege(r.oid,d.oid,'CONNECT, CREATE, TEMP'))
           ) AND NOT has_schema_privilege(r.oid, 'public', 'CREATE')""",
            (login, list(config["databases"].values())),
        ).fetchone()
        is None
    ):
        raise PermissionError("Dedicated unprivileged login required")


def _check_enrollment(db: Database, login: str, duty: str) -> None:
    """Compare object ACLs with authority.enroll before enabling connections."""
    functions = {
        "producer": (),
        "reviewer": ("record_verdict",),
        "approver": ("approve_scope", "allow_route", "approve_candidate"),
        "accountant": ("reserve", "settle"),
    }
    expected = {("authority." + name, "EXECUTE") for name in functions[duty]}
    if duty != "producer":
        expected.update(
            {("authority", "USAGE"), ("public.alembic_protected", "SELECT")}
        )
    if duty == "accountant":
        for name in ("exposure", "scope", "route", "reservation", "receipt"):
            expected.add(("authority." + name, "SELECT"))
    grants = db.execute(
        """WITH schemas AS (
               SELECT * FROM pg_namespace WHERE nspname IN ('authority','public','rehearsal')
           ), objects AS (
               SELECT nspname::text AS object_name, nspacl AS acl FROM schemas
               UNION ALL SELECT nspname||'.'||relname, relacl FROM schemas
                   JOIN pg_class c ON c.relnamespace=schemas.oid
               UNION ALL SELECT 'column', attacl FROM schemas
                   JOIN pg_class c ON c.relnamespace=schemas.oid
                   JOIN pg_attribute ON attrelid=c.oid WHERE attacl IS NOT NULL
               UNION ALL SELECT nspname||'.'||proname, coalesce(proacl, acldefault('f', proowner))
                   FROM schemas JOIN pg_proc ON pronamespace=schemas.oid
           )
           SELECT object_name, CASE WHEN grantee<>0 AND NOT is_grantable THEN privilege_type END
           FROM objects, aclexplode(acl)
           WHERE grantee=0 OR grantee=(SELECT oid FROM pg_roles WHERE rolname=%s)
           ORDER BY object_name COLLATE "C" """,
        (login,),
    ).fetchall()
    if grants != sorted(expected):
        raise PermissionError("Unexpected enrollment privileges")


def _check_views(db: Database, login: str) -> None:
    rows = db.execute(
        """SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname='serving' AND c.relkind='v' AND pg_get_userbyid(c.relowner)=current_user
           AND pg_relation_is_updatable(c.oid, true)=0"""
    ).fetchall()
    if (
        set(rows) != {(name,) for name in VIEWS}
        or db.execute(
            """SELECT FROM pg_namespace n LEFT JOIN pg_class c ON n.oid=c.relnamespace
           WHERE n.nspname IN ('public','projection','serving') AND (
               has_schema_privilege(%s::name, n.oid, 'USAGE, CREATE')
               OR EXISTS (SELECT FROM aclexplode(c.relacl) WHERE grantee<>c.relowner)
               OR EXISTS (
                   SELECT FROM pg_attribute WHERE attrelid=c.oid AND attacl IS NOT NULL
               )
           )""",
            (login,),
        ).fetchone()
        is not None
    ):
        raise PermissionError("Unexpected projection permissions or views")


def _connect(db: Database, database: str, login: str) -> None:
    role = sql.Identifier(login)
    db.execute(sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(role))
    db.execute(
        sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(database), role
        )
    )
