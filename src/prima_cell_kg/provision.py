"""Restricted development script. The owner supplies already authenticated sessions."""

import hashlib
import json
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal

import psycopg
from psycopg import sql

from prima_cell_kg.authority import AUTHORITY_REVISION
from prima_cell_kg.development import HISTORIES, VIEWS, development_plan
from prima_cell_kg.schema import Database, _upgrade, verify_revision

WORKING = "w011_report_coverage"
PROTECTED = AUTHORITY_REVISION


def plan_digest(plan: dict[str, Any]) -> str:
    """Fingerprint for independent approval. Never self-approve at execution."""
    payload = json.dumps(plan, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _require_idle(db: Database) -> None:
    if db.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
        raise ValueError("Idle session required")


# PostgreSQL 16 BOOTSTRAP_SUPERUSERID, independent of the initdb username.
_BOOTSTRAP = 10

ROLE_ATTRIBUTES = (
    "LOGIN",
    "SUPERUSER",
    "CREATEDB",
    "CREATEROLE",
    "REPLICATION",
    "BYPASSRLS",
)
# Cloud SQL's managed administrator group, observed on PostgreSQL 16. Hold on any
# other attribute or membership, extra or missing. Never modify the group.
PROVIDER_GROUP = "cloudsqlsuperuser"
PROVIDER_ATTRIBUTES = frozenset({"LOGIN", "CREATEDB", "CREATEROLE"})
# Role, member, grantor OID, ADMIN, SET, INHERIT
PROVIDER_MEMBERSHIPS = (
    (PROVIDER_GROUP, "cloudsqlagent", _BOOTSTRAP, False, True, True),
    (PROVIDER_GROUP, "cloudsqlimportexport", _BOOTSTRAP, False, True, True),
    (PROVIDER_GROUP, "cloudsqllogical", _BOOTSTRAP, False, True, True),
    (PROVIDER_GROUP, "postgres", _BOOTSTRAP, False, True, True),
    ("pg_checkpoint", PROVIDER_GROUP, _BOOTSTRAP, True, True, True),
    ("pg_monitor", PROVIDER_GROUP, _BOOTSTRAP, False, True, True),
    ("pg_signal_backend", PROVIDER_GROUP, _BOOTSTRAP, False, True, True),
    ("pg_read_all_settings", "pg_monitor", _BOOTSTRAP, False, True, True),
    ("pg_read_all_stats", "pg_monitor", _BOOTSTRAP, False, True, True),
    ("pg_stat_scan_tables", "pg_monitor", _BOOTSTRAP, False, True, True),
)
# The group's own roles. What they belong to in turn is pinned above as well.
PROVIDER_GRANTED = ("pg_checkpoint", "pg_monitor", "pg_signal_backend")
# The one object the IAM marker may own, unnamed because Cloud SQL refuses logins
# to this database: database, its owner's OID, catalog, ownership. The owner
# approved it only while every planned login is refused there. The live commands
# test that as the administrator before creation, and the drill as the others.
PROVIDER_DATABASE = "cloudsqladmin"
PROVIDER_OBJECT = (PROVIDER_DATABASE, _BOOTSTRAP, "pg_class", "o")


@dataclass(frozen=True)
class VerifiedPostgres:
    """Independent instance and creation records supplied by the trusted launcher.

    Database catalogs cannot establish provider provenance or historical creation.
    Never construct this evidence from the session being checked.
    """

    connection_name: str
    approved_digest: str
    postgres_oid: int
    bootstrap_name: str
    administrator_oid: int
    role_oids: Mapping[str, int]

    def __post_init__(self) -> None:
        if not isinstance(self.role_oids, Mapping):
            raise TypeError("Expected owner OID mapping")
        object.__setattr__(self, "role_oids", MappingProxyType(dict(self.role_oids)))


_Step = Literal["bootstrap", "migrate", "stage", "enroll", "grant", "restore"]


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
    verified_postgres: VerifiedPostgres | None = None

    @property
    def physical(self) -> str:
        return "private" if self.tier in ("working", "authority") else self.tier

    def _config(self) -> dict[str, Any]:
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
        evidence = self.verified_postgres
        if config["allow_postgres_creator"]:
            if (
                not isinstance(evidence, VerifiedPostgres)
                or evidence.connection_name != self.connection_name
                or evidence.approved_digest != self.approved_digest
                or evidence.role_oids.keys() != config["roles"].keys()
            ):
                raise PermissionError("Verified postgres creator records required")
        elif evidence is not None:
            raise PermissionError("Development creator exception disabled")
        return config

    def _preflight(
        self, db: Database, config: dict[str, Any], maintenance: bool
    ) -> str:
        database = "postgres" if maintenance else config["databases"][self.physical]
        login = config["administrator"]
        db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
        _identity(db, database, login, login)
        _administration(db, config, maintenance, self.verified_postgres)
        return str(database)

    def verify_bootstrap(self, db: Database, *, maintenance: bool) -> None:
        """Read-only check of the approved role graph, repeated by every operation."""
        _require_idle(db)
        config = self._config()
        with db.transaction():
            db.execute("SET TRANSACTION READ ONLY")
            self._preflight(db, config, maintenance)

    def _check_step(self, step: _Step, config: dict[str, Any]) -> None:
        """Reject the wrong tier, revisions or restore before selecting an owner."""
        revisions = config["revisions"]
        if step == "bootstrap" and self.tier == "authority":
            raise ValueError("Bootstrap the private database once through working")
        if step == "migrate" and HISTORIES[self.tier] == "serving":
            raise ValueError("Only the restore loader may migrate serving")
        if step == "stage" and (
            self.tier != "working" or revisions["working"] != WORKING
        ):
            raise ValueError("Unsupported working target")
        if step in ("enroll", "grant") and (
            self.tier != "authority"
            or revisions["protected"] != PROTECTED
            or (step == "grant" and revisions["working"] != WORKING)
        ):
            raise ValueError("Unsupported authority target")
        if step == "restore":
            from prima_cell_kg.export import FORMATS

            if (
                not config["restores"].get(self.tier)
                or revisions["serving"] not in FORMATS
            ):
                raise ValueError("Approved serving restore required")

    @contextmanager
    def _selected(
        self,
        db: Database,
        *,
        step: _Step | None = None,
        provisioner: bool = False,
        maintenance: bool = False,
        across_transactions: bool = False,
    ) -> Iterator[dict[str, Any]]:
        """Use LOCAL except for CREATE DATABASE and the self-committing loader."""
        _require_idle(db)
        config = self._config()
        login = config["administrator"]
        role = config["roles"]["provisioner" if provisioner else HISTORIES[self.tier]]
        switched = False
        try:
            with db.transaction():
                database = self._preflight(db, config, maintenance)
                if step is not None:
                    self._check_step(step, config)
                command = "SET ROLE {}" if across_transactions else "SET LOCAL ROLE {}"
                db.execute(sql.SQL(command).format(sql.Identifier(role)))
                switched = True
                _identity(db, database, login, role)
                if not across_transactions:
                    yield config
            if across_transactions:
                yield config
        finally:
            if across_transactions and switched:
                try:
                    _require_idle(db)
                    with db.transaction():
                        db.execute("SET ROLE NONE")
                        _identity(db, database, login, login)
                except BaseException:
                    db.close()
                    raise

    def create_empty(self, admin: Database) -> None:
        """Provisioner only. A failed initialization leaves connections disabled."""
        if not admin.autocommit:
            raise ValueError("Idle autocommit session required")
        with self._selected(
            admin,
            step="bootstrap",
            provisioner=True,
            maintenance=True,
            across_transactions=True,
        ) as config:
            self._create(admin, config)

    def _create(self, admin: Database, config: dict[str, Any]) -> None:
        database = sql.Identifier(config["databases"][self.physical])
        owner = sql.Identifier(config["roles"][HISTORIES[self.tier]])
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
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
                    database, sql.Identifier(config["administrator"])
                )
            )
            admin.execute(
                sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(database, owner)
            )
            if self.physical == "private":
                owner = sql.Identifier(config["roles"]["protected"])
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
        with self._selected(db, step="bootstrap", provisioner=True) as config:
            owner = sql.Identifier(config["roles"][HISTORIES[self.tier]])
            if (
                db.execute("""SELECT FROM pg_namespace n WHERE nspname !~ '^pg_' AND
                  (nspname NOT IN ('information_schema','public') OR
                   (nspname='public' AND EXISTS (SELECT FROM pg_class WHERE relnamespace=n.oid)))""").fetchone()
                is not None
            ):
                raise PermissionError("Fresh database required")
            _closed(db, config, private=self.physical == "private", bootstrap=True)
            db.execute("REVOKE ALL ON SCHEMA public FROM PUBLIC")
            if self.physical == "private":
                db.execute(
                    sql.SQL("GRANT USAGE, CREATE ON SCHEMA public TO {}").format(owner)
                )
                owner = sql.Identifier(config["roles"]["protected"])
            db.execute(sql.SQL("GRANT CREATE ON SCHEMA public TO {}").format(owner))
            db.execute(
                sql.SQL("GRANT USAGE ON SCHEMA public TO {} WITH GRANT OPTION").format(
                    owner
                )
            )

    def migrate(self, db: Database) -> str:
        """Select the pinned NOLOGIN owner for this history."""
        with self._selected(db, step="migrate") as config:
            history = HISTORIES[self.tier]
            _closed(db, config, private=True, bootstrap=True)
            revision = config["revisions"][history]
            db.execute(
                "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC"
            )
            _upgrade(
                db,
                history,
                revision,
                protected_identity=(
                    config["administrator"],
                    config["roles"]["protected"],
                ),
            )
            return verify_revision(db, history, revision)

    def seal_private(self, db: Database) -> None:
        """End the bootstrap window before either service can connect."""
        if self.tier != "working":
            raise ValueError("Seal once on the private database")
        self._seal(db)

    def _seal(self, db: Database) -> None:
        private = self.physical == "private"
        with self._selected(db, step="bootstrap", provisioner=True) as config:
            _closed(db, config, private=private, bootstrap=True)
            duties = ("working", "protected") if private else ("serving",)
            owners = sql.SQL(", ").join(
                sql.Identifier(config["roles"][d]) for d in duties
            )
            db.execute(
                sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(
                    sql.Identifier(config["databases"][self.physical]), owners
                )
            )
            db.execute(sql.SQL("REVOKE CREATE ON SCHEMA public FROM {}").format(owners))
            _closed(db, config, private=private)

    def stage_working(self, db: Database) -> None:
        """Prepare only the working side. No CONNECT or protected grants."""
        with self._selected(db, step="stage") as config:
            _closed(db, config, private=True)
            verify_revision(db, "working", WORKING)
            for login in config["services"].values():
                _isolated(db, login, config)
            _grant(db, _working(config))

    def enroll(self, db: Database) -> None:
        """Enroll the exact pinned principals while private access remains closed."""
        with self._selected(db, step="enroll") as config:
            _closed(db, config, private=True)
            verify_revision(db, "protected", PROTECTED)
            for duty, login in config["principals"].items():
                _isolated(db, login, config)
                model = config["models"].get(duty, {})
                db.execute(
                    "SELECT authority.enroll(%s,%s,%s,%s)",
                    (
                        login,
                        _ledger_duty(duty),
                        model.get("name"),
                        model.get("version"),
                    ),
                )
            # Enrollment grants the accountant duty both functions. Leave each
            # login one, so that nobody can release a reservation it made.
            for duty, name in (("broker", "settle"), ("accountant", "reserve")):
                db.execute(
                    sql.SQL("REVOKE EXECUTE ON FUNCTION {} FROM {}").format(
                        sql.Identifier("authority", name),
                        sql.Identifier(config["principals"][duty]),
                    )
                )

    def grant_authority(self, db: Database) -> str:
        """Verify both histories and all grants before opening the private database."""
        with self._selected(db, step="grant") as config:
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
                if row != (
                    _ledger_duty(duty),
                    model.get("name"),
                    model.get("version"),
                ):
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
        from prima_cell_kg.export import restore_release, verify_restore

        with self._selected(db, step="restore") as config:
            job = config["restores"][self.tier]
            _closed(db, config, bootstrap=True)
            _isolated(db, job["reader"], config)
            db.execute(
                "ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC"
            )
        # The loader owns migration and commits the private load independently.
        digest = job["manifest_sha256"]
        with self._selected(db, step="restore", across_transactions=True):
            loaded = restore_release(
                db, directory, digest, _administrator=config["administrator"]
            )
        self._seal(db)
        with self._selected(db, step="restore") as config:
            _closed(db, config)
            login = job["reader"]
            _isolated(db, login, config)
            _check_views(db, login)
            db.execute("SET LOCAL row_security = off")
            if verify_restore(db, directory, digest) != loaded:
                raise RuntimeError("Restore receipt changed")
            if loaded.serving_revision != config["revisions"]["serving"]:
                raise ValueError("Release differs from the pinned serving revision")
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


def _identity(db: Database, database: str, login: str, role: str) -> None:
    if db.info.user != login or db.execute(
        "SELECT pg_catalog.current_database(), session_user, current_user"
    ).fetchone() != (database, login, role):
        raise PermissionError("Unexpected database or administrator")


def _verify_creator(
    db: Database,
    evidence: VerifiedPostgres,
    identities: dict[str, int],
) -> None:
    """Match the independent record to a distinct non-superuser and bootstrap."""
    expected = {**evidence.role_oids, "administrator": evidence.administrator_oid}
    if (
        any(type(oid) is not int for oid in (*expected.values(), evidence.postgres_oid))
        or identities != expected
    ):
        raise PermissionError("Unexpected administrator or owner identity")
    row = db.execute(
        """SELECT creator.oid, bootstrap.rolname
           FROM pg_roles creator, pg_roles bootstrap
           WHERE creator.rolname='postgres' AND creator.oid<>bootstrap.oid
             AND creator.rolcanlogin AND creator.rolcreatedb AND creator.rolcreaterole
             AND NOT (creator.rolsuper OR creator.rolreplication OR creator.rolbypassrls)
             AND bootstrap.oid=%s AND bootstrap.rolsuper""",
        (_BOOTSTRAP,),
    ).fetchone()
    if row != (evidence.postgres_oid, evidence.bootstrap_name):
        raise PermissionError("Unexpected postgres creator or bootstrap identity")
    attributes = db.execute(
        """SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole, rolreplication,
                  rolbypassrls
           FROM pg_roles WHERE rolname=%s""",
        (PROVIDER_GROUP,),
    ).fetchone()
    if attributes != tuple(name in PROVIDER_ATTRIBUTES for name in ROLE_ATTRIBUTES):
        raise PermissionError("Unexpected provider group attributes")
    memberships = db.execute(
        """SELECT g.rolname, r.rolname, m.grantor, m.admin_option, m.set_option, m.inherit_option
           FROM pg_auth_members m JOIN pg_roles g ON m.roleid=g.oid
           JOIN pg_roles r ON m.member=r.oid JOIN pg_roles provider ON provider.rolname=%s
           WHERE provider.oid IN (m.roleid, m.member, m.grantor) OR r.rolname=ANY(%s)""",
        (PROVIDER_GROUP, list(PROVIDER_GRANTED)),
    ).fetchall()
    if sorted(memberships) != sorted(PROVIDER_MEMBERSHIPS):
        raise PermissionError("Unexpected provider group membership")


def _administration(
    db: Database,
    config: dict[str, Any],
    maintenance: bool,
    evidence: VerifiedPostgres | None,
) -> None:
    """Check all four roles and both directions of membership before switching."""
    if db.info.server_version // 10000 != 16:
        raise PermissionError("PostgreSQL 16 required for development")
    login = config["administrator"]
    roles = config["roles"]
    owners = list(roles.values())
    rows = db.execute(
        """SELECT rolname, oid FROM pg_roles
           WHERE rolname=ANY(%s) AND rolcanlogin=(rolname=%s) AND rolcreatedb=(rolname=%s)
             AND NOT (rolsuper OR rolcreaterole OR rolreplication OR rolbypassrls)""",
        ([login, *owners], login, roles["provisioner"]),
    ).fetchall()
    ids = {str(name): oid for name, oid in rows if type(oid) is int}
    if ids.keys() != {login, *owners}:
        raise PermissionError("Unexpected administrator attributes")

    # Compare every row including grantor and multiplicity. Only postgres may
    # retain creator ADMIN, and only on the four roles in the approved plan.
    audited = owners.copy()
    grantors = list(ids.values())
    grantor = _BOOTSTRAP
    if evidence is not None:
        identities = {duty: ids[name] for duty, name in roles.items()}
        _verify_creator(db, evidence, identities | {"administrator": ids[login]})
        audited.extend(("postgres", login))
        grantor = evidence.postgres_oid
        grantors.append(grantor)
    memberships = db.execute(
        """SELECT g.rolname, r.rolname, m.grantor, m.admin_option, m.set_option, m.inherit_option
           FROM pg_auth_members m JOIN pg_roles g ON m.roleid=g.oid
           JOIN pg_roles r ON m.member=r.oid
           WHERE g.rolname=ANY(%s) OR r.rolname=ANY(%s) OR m.grantor=ANY(%s::oid[])""",
        (audited, audited, grantors),
    ).fetchall()
    expected = [(role, login, grantor, False, True, False) for role in owners]
    if evidence is not None:
        expected.extend(
            (role, "postgres", _BOOTSTRAP, True, False, False) for role in owners
        )
        expected.extend(
            [
                (PROVIDER_GROUP, "postgres", _BOOTSTRAP, False, True, True),
                (config["iam_marker"], login, _BOOTSTRAP, False, True, True),
            ]
        )
    if sorted(memberships) != sorted(expected):
        raise PermissionError("Unexpected owner membership")
    _membership(db, login, config["iam_marker"], owners)
    if db.execute(
        """SELECT has_database_privilege('postgres','CONNECT'),
                  EXISTS (SELECT FROM pg_database d, aclexplode(d.datacl) a
                          WHERE d.datname='postgres' AND a.privilege_type='CONNECT'
                          AND a.grantee=(SELECT oid FROM pg_roles WHERE rolname=current_user)),
                  has_database_privilege(current_database(),'CREATE,TEMP,CONNECT WITH GRANT OPTION'),
                  EXISTS (SELECT FROM pg_database WHERE datdba=(SELECT oid FROM pg_roles WHERE rolname=current_user))"""
    ).fetchone() != (maintenance, maintenance, False, False):
        raise PermissionError("Unexpected administrator database privileges")


def _closed(
    db: Database,
    config: dict[str, Any],
    *,
    private: bool = False,
    bootstrap: bool = False,
) -> None:
    db.execute("SELECT pg_advisory_xact_lock(735856, 1)")
    roles = config["roles"]
    delegate = roles["protected" if private else "serving"]
    expected = {
        (config["administrator"], "CONNECT", False),
        (delegate, "CONNECT", True),
    }
    owners = [roles["working"], delegate] if private else [delegate]
    if bootstrap:
        expected.update((role, "CREATE", False) for role in owners)
    elif db.execute(
        """SELECT 1 FROM pg_roles WHERE rolname=ANY(%s)
           AND has_schema_privilege(oid,'public','CREATE')""",
        (owners,),
    ).fetchone():
        raise PermissionError("Sealed migration owners required")
    rows = db.execute(
        """SELECT pg_get_userbyid(a.grantee), a.privilege_type, a.is_grantable
           FROM pg_database d, aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) a
           WHERE d.datname=current_database() AND pg_get_userbyid(d.datdba)=%s
             AND a.grantee<>d.datdba
             AND NOT EXISTS (
               SELECT FROM pg_stat_activity WHERE datid=d.oid AND pid<>pg_backend_pid()
                 AND (backend_type='client backend' OR (backend_type IS NULL AND usesysid IS NOT NULL))
           )""",
        (roles["provisioner"],),
    ).fetchall()
    if sorted(rows) != sorted(expected):
        raise PermissionError("Exclusive closed database required")


def _membership(
    db: Database, login: str, marker: str, owners: list[str] | None = None
) -> None:
    """Only the pinned service-account marker may appear, without unapproved objects."""
    memberships = db.execute(
        """SELECT CASE WHEN m.member=r.oid AND NOT m.admin_option AND NOT
                 (g.rolcanlogin OR g.rolsuper OR g.rolcreatedb OR g.rolcreaterole
                  OR g.rolreplication OR g.rolbypassrls)
               AND NOT EXISTS (SELECT FROM pg_catalog.pg_auth_members WHERE member=g.oid)
               THEN g.rolname END
           FROM pg_catalog.pg_roles r JOIN pg_catalog.pg_auth_members m
             ON r.oid IN (m.member, m.roleid)
           JOIN pg_catalog.pg_roles g ON g.oid=m.roleid WHERE r.rolname=%s AND NOT (g.rolname=ANY(%s))""",
        (login, owners or []),
    ).fetchall()
    if memberships != ([(marker,)] if marker else []):
        raise PermissionError("Unexpected database role membership")
    if marker and not marker_allowed(marker_objects(db, marker)):
        raise PermissionError("Unexpected marker role object")


def marker_objects(db: Database, marker: str) -> list[tuple[Any, ...]]:
    """List everything the marker owns or has rights on, in any database."""
    return db.execute(
        """SELECT d.datname::text, d.datdba::bigint, c.relname::text, s.deptype::text
           FROM pg_catalog.pg_shdepend s
           LEFT JOIN pg_catalog.pg_database d ON d.oid=s.dbid
           LEFT JOIN pg_catalog.pg_class c ON c.oid=s.classid
           WHERE s.refclassid='pg_catalog.pg_authid'::regclass
             AND s.refobjid=(SELECT oid FROM pg_catalog.pg_roles WHERE rolname=%s)
             AND s.classid<>'pg_catalog.pg_auth_members'::regclass
           ORDER BY 1, 3, 4, s.objid""",
        (marker,),
    ).fetchall()


def marker_allowed(objects: list[tuple[Any, ...]]) -> bool:
    """Accept no object, or exactly one that matches the approved exception."""
    return objects in ([], [PROVIDER_OBJECT])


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
               (n.nspname<>'public' AND pg_get_userbyid(n.nspowner)<>current_user)
               OR pg_get_userbyid(c.relowner)<>current_user OR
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
    grants = _rights(config["roles"]["protected"], "SELECT", "public.alembic_working")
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
            kg.technical_context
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
    working = config["roles"]["working"]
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


def _ledger_duty(duty: str) -> str:
    """The broker and the accountant split one duty of the protected ledger."""
    return "accountant" if duty == "broker" else duty


def _enrolled(config: dict[str, Any]) -> Grants:
    grants: Grants = set()
    for duty, names in {
        "reviewer": "authority.record_verdict",
        "approver": "authority.approve_scope authority.allow_route authority.approve_candidate",
        "accountant": "authority.settle",
        "broker": "authority.reserve",
    }.items():
        login = config["principals"][duty]
        grants |= _rights(login, "USAGE", "authority")
        grants |= _rights(login, "SELECT", "public.alembic_protected")
        grants |= _rights(login, "EXECUTE", names)
    for duty in ("accountant", "broker"):
        grants |= _rights(
            config["principals"][duty],
            "SELECT",
            "authority.exposure authority.scope authority.route authority.reservation authority.receipt",
        )
    return grants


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
    admins = config["roles"]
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
