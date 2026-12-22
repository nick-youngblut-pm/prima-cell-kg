"""Restricted development script. The owner supplies already authenticated sessions."""

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from prima_cell_kg.development import HISTORIES, development_plan
from prima_cell_kg.schema import upgrade, verify_revision


def plan_digest(plan: dict[str, Any]) -> str:
    """Fingerprint for independent approval. Never self-approve at execution."""
    payload = json.dumps(plan, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def _require_idle(db: psycopg.Connection[tuple[object, ...]]) -> None:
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
        db: psycopg.Connection[tuple[object, ...]],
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
              AND NOT EXISTS (
                  SELECT FROM pg_catalog.pg_roles other
                  WHERE other.oid <> me.oid
                    AND (other.rolsuper OR other.rolcreaterole OR other.rolcreatedb
                         OR other.rolreplication OR other.rolbypassrls)
                    AND pg_catalog.pg_has_role(me.oid, other.oid, 'MEMBER')
              )
            """
        ).fetchone()
        if row != (database, login, login, provisioner):
            raise PermissionError("Unexpected database or administrator")
        return config

    def create_empty(self, admin: psycopg.Connection[tuple[object, ...]]) -> None:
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

    def prepare(self, db: psycopg.Connection[tuple[object, ...]]) -> None:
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

    def migrate(self, db: psycopg.Connection[tuple[object, ...]]) -> str:
        """Run only as the independently pinned migration login for this history."""
        history = HISTORIES[self.tier]
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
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

    def grant(self, db: psycopg.Connection[tuple[object, ...]]) -> str:
        """After independent load verification, recheck revision before initial grants."""
        _require_idle(db)
        with db.transaction():
            config = self._checked(db)
            history = HISTORIES[self.tier]
            revision = verify_revision(db, history, config["revisions"][history])
            db.execute(config["bootstrap"][self.tier])
            return revision
