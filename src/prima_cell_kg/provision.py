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

WORKING = "w010_admission_lock"
PROTECTED = "p003_control_lock"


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

    @property
    def physical(self) -> str:
        return "private" if self.tier in ("working", "authority") else self.tier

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
        database = "postgres" if maintenance else config["databases"][self.physical]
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
        if self.tier == "authority":
            raise ValueError("Create the private database once through working")
        database = sql.Identifier(config["databases"][self.physical])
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
            if self.physical == "private":
                admin.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                        database, owner
                    )
                )
                owner = sql.Identifier(config["administrators"]["protected"])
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
            if self.tier == "authority":
                raise ValueError("Prepare the private database once through working")
            if (
                db.execute("""SELECT FROM pg_namespace n WHERE nspname !~ '^pg_' AND
                  (nspname NOT IN ('information_schema','public') OR
                   (nspname='public' AND EXISTS (SELECT FROM pg_class WHERE relnamespace=n.oid)))""").fetchone()
                is not None
            ):
                raise PermissionError("Fresh database required")
            db.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            if self.physical == "private":
                db.execute(
                    sql.SQL("GRANT USAGE, CREATE ON SCHEMA public TO {}").format(owner)
                )
                owner = sql.Identifier(config["administrators"]["protected"])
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

    def seal_private(self, db: Database) -> None:
        """End the bootstrap window before either service can connect."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db, provisioner=True)
            if self.tier != "working":
                raise ValueError("Seal once on the private database")
            owners = sql.SQL(", ").join(
                sql.Identifier(config["administrators"][d])
                for d in ("working", "protected")
            )
            db.execute(
                sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(
                    sql.Identifier(config["databases"]["private"]), owners
                )
            )
            db.execute(sql.SQL("REVOKE CREATE ON SCHEMA public FROM {}").format(owners))

    def stage_working(self, db: Database) -> None:
        """Prepare only the working side. No CONNECT or protected grants."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            if self.tier != "working" or config["revisions"]["working"] != WORKING:
                raise ValueError("Unsupported working target")
            _closed(db, config, private=True)
            verify_revision(db, "working", WORKING)
            _grant(db, _working(config))

    def grant_authority(self, db: Database) -> str:
        """Verify both histories and all grants before opening the private database."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            if (
                self.tier != "authority"
                or config["revisions"]["protected"] != PROTECTED
                or config["revisions"]["working"] != WORKING
            ):
                raise ValueError("Unsupported authority target")
            _closed(db, config, private=True)
            db.execute("SET LOCAL row_security = off")
            verify_revision(db, "protected", PROTECTED)
            verify_revision(db, "working", WORKING)
            roles = config["principals"] | config["services"]
            for login in roles.values():
                _isolated(db, login, config)
            for duty, login in config["principals"].items():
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
            if (
                db.execute("SELECT count(*) FROM authority.principal").fetchone()
                != (len(config["principals"]),)
                or db.execute("SELECT FROM rehearsal.publisher").fetchone() is not None
            ):
                raise PermissionError("Unexpected prior enrollment")
            db.execute(
                "INSERT INTO rehearsal.publisher SELECT rolname,oid FROM pg_roles WHERE rolname=%s",
                (roles["publication"],),
            )
            _grant(db, _protected(config))
            _audit(db, config)
            for duty, login in roles.items():
                if duty != "producer":
                    _connect(db, config["databases"]["private"], login)
            return PROTECTED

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
            _connect(db, config["databases"][self.physical], login)
            return loaded.serving_revision


def _closed(db: Database, config: dict[str, Any], *, private: bool = False) -> None:
    db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
    db.execute("SELECT pg_advisory_xact_lock(735856, 1)")
    admins = config["administrators"]
    allowed = [admins["working"], admins["protected"]] if private else [db.info.user]
    if private:
        for login in (admins["provisioner"], *allowed):
            _membership(db, login, config["iam_marker"])
        if db.execute(
            """SELECT count(*) FROM pg_roles r WHERE rolname=ANY(%s)
                     AND rolcanlogin AND NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)
                     AND NOT has_schema_privilege(oid,'public','CREATE')
                     AND NOT has_database_privilege(oid,current_database(),'CREATE,TEMP')
                     AND has_database_privilege(oid,current_database(),'CONNECT')
                     AND has_database_privilege(oid,current_database(),'CONNECT WITH GRANT OPTION') = (rolname=%s)
                     AND has_schema_privilege(oid,'public','USAGE WITH GRANT OPTION') = (rolname=%s)""",
            (allowed, admins["protected"], admins["protected"]),
        ).fetchone() != (2,):
            raise PermissionError("Sealed migration owners required")
    if (
        db.execute(
            """SELECT FROM pg_database d
           WHERE d.datname=current_database() AND pg_get_userbyid(d.datdba)=%s
             AND NOT EXISTS (
               SELECT FROM aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
               WHERE a.grantee<>d.datdba
                 AND NOT EXISTS (SELECT FROM pg_roles WHERE oid=a.grantee AND rolname=ANY(%s))
           ) AND NOT EXISTS (
               SELECT FROM pg_stat_activity WHERE datid=d.oid AND pid<>pg_backend_pid()
                 AND (backend_type='client backend' OR (backend_type IS NULL AND usesysid IS NOT NULL))
           )""",
            (admins["provisioner"], allowed),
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


# Each grant names a specific object. Never include new objects by default.
type Grants = set[tuple[str, str, str]]


def _rights(login: str, privilege: str, names: str) -> Grants:
    return {(login, privilege, name) for name in names.split()}


def _working(config: dict[str, Any]) -> Grants:
    admit, publish = (config["services"][key] for key in ("admission", "publication"))
    grants = _rights(
        config["administrators"]["protected"], "SELECT", "public.alembic_working"
    )
    for login in (admit, publish):
        grants |= _rights(login, "USAGE", "kg")
        grants |= _rights(login, "EXECUTE", "kg.match_context")
        grants |= _rights(
            login,
            "SELECT",
            """
            public.alembic_working public.source_release public.terms_observation public.license_decision
            kg.artifact kg.artifact_experiment kg.derivation kg.experiment kg.experiment_publication
            kg.experiment_sample kg.sample kg.publication kg.artifact_exclusion kg.artifact_supersession
            kg.predicate kg.entity kg.assertion kg.context kg.context_term kg.context_component
            kg.admission_batch kg.admission_change kg.evidence""",
        )
    grants |= _rights(admit, "SELECT", "kg.assertion_artifact kg.replacement_target")
    grants |= _rights(
        admit,
        "INSERT",
        "kg.admission_batch kg.admission_change kg.evidence kg.admission_rejection",
    )
    grants |= _rights(admit, "EXECUTE", "kg.lock_admission public.valid_rights_list")
    grants |= _rights(publish, "USAGE", "snapshot_catalog")
    grants |= _rights(
        publish,
        "SELECT",
        """
        kg.study kg.analysis_run kg.dataset_version kg.release kg.snapshot kg.snapshot_membership
        kg.snapshot_origin kg.snapshot_reporting kg.snapshot_publication kg.consensus kg.consensus_fraction
        kg.consensus_input snapshot_catalog.manifest""",
    )
    grants |= _rights(publish, "EXECUTE", "kg.lock_snapshot_inputs kg.admitted_at")
    return grants


def _protected(config: dict[str, Any]) -> Grants:
    working = config["administrators"]["working"]
    grants = _rights(working, "USAGE", "authority") | _rights(
        working, "EXECUTE", "authority.lock_admission_inputs"
    )
    for login in config["services"].values():
        grants |= _rights(login, "USAGE", "authority")
        grants |= _rights(
            login,
            "SELECT",
            "public.alembic_protected authority.principal authority.scope authority.route authority.verdict",
        )
    publish = config["services"]["publication"]
    grants |= _rights(publish, "USAGE", "rehearsal")
    grants |= _rights(
        publish,
        "SELECT",
        "rehearsal.history rehearsal.validation rehearsal.requirement",
    )
    grants |= _rights(publish, "EXECUTE", "rehearsal.begin_change rehearsal.record")
    accountant = config["principals"]["accountant"]
    grants |= _rights(accountant, "USAGE", "rehearsal")
    grants |= _rights(accountant, "EXECUTE", "rehearsal.confirm")
    return grants


def _enrolled(config: dict[str, Any]) -> Grants:
    grants: Grants = set()
    for duty, names in {
        "reviewer": "authority.record_verdict",
        "approver": "authority.approve_scope authority.allow_route authority.approve_candidate",
        "accountant": "authority.reserve authority.settle",
    }.items():
        login = config["principals"][duty]
        grants |= _rights(login, "USAGE", "authority")
        grants |= _rights(login, "SELECT", "public.alembic_protected")
        grants |= _rights(login, "EXECUTE", names)
    return grants | _rights(
        config["principals"]["accountant"],
        "SELECT",
        "authority.exposure authority.scope authority.route authority.reservation authority.receipt",
    )


def _grant(db: Database, grants: Grants) -> None:
    for login, privilege, name in sorted(grants):
        kind = {"USAGE": "SCHEMA", "EXECUTE": "FUNCTION"}.get(privilege, "TABLE")
        db.execute(
            sql.SQL("GRANT {} ON {} {} TO {}").format(
                sql.SQL(privilege),
                sql.SQL(kind),
                sql.Identifier(*name.split(".")),
                sql.Identifier(login),
            )
        )


def _audit(db: Database, config: dict[str, Any]) -> None:
    """Compare every non-owner grant, including PUBLIC and column grants."""
    admins = config["administrators"]
    expected = _working(config) | _protected(config) | _enrolled(config)
    expected |= {(admins[key], "USAGE", "public") for key in ("working", "protected")}
    rows = db.execute("""
        WITH schemas AS (
            SELECT * FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'
        ), objects(name, owner, acl) AS (
            SELECT nspname::text,nspowner,nspacl FROM schemas
            UNION ALL SELECT nspname||'.'||relname,relowner,relacl FROM schemas
                JOIN pg_class c ON c.relnamespace=schemas.oid WHERE relkind NOT IN ('i','I')
            UNION ALL SELECT 'column',relowner,attacl FROM schemas
                JOIN pg_class c ON c.relnamespace=schemas.oid
                JOIN pg_attribute ON attrelid=c.oid WHERE attacl IS NOT NULL
            UNION ALL SELECT nspname||'.'||proname,proowner,coalesce(proacl,acldefault('f',proowner))
                FROM schemas JOIN pg_proc ON pronamespace=schemas.oid
        )
        SELECT name, pg_get_userbyid(owner), pg_get_userbyid(grantee),privilege_type,is_grantable
        FROM objects LEFT JOIN LATERAL aclexplode(acl) ON grantee<>owner
    """).fetchall()
    actual = []
    for name, owner, login, privilege, grantable in rows:
        namespace = str(name).split(".")[0]
        if name == "public":
            wanted = "pg_database_owner"
        elif (
            namespace in ("authority", "rehearsal")
            or name == "public.alembic_protected"
        ):
            wanted = admins["protected"]
        elif namespace in ("kg", "public", "snapshot_catalog"):
            wanted = admins["working"]
        else:
            raise PermissionError("Unexpected schema or column privileges")
        if owner != wanted or (
            grantable and (name, login) != ("public", admins["protected"])
        ):
            raise PermissionError("Unexpected ownership or grant option")
        if privilege:
            actual.append((login, privilege, name))
    if sorted(actual) != sorted(expected):
        raise PermissionError("Unexpected private database privileges")
