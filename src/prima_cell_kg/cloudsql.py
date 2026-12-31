"""Open one development session at a time under a named duty's own IAM login.

The operator names the project and instance. Nothing is read from the active
gcloud configuration. The `live` extra supplies the Google clients, imported
only after the approved plan has been checked.
"""

import os
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from prima_cell_kg.development import development_plan
from prima_cell_kg.provision import plan_digest
from prima_cell_kg.schema import Database

_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_ADMIN_API = "https://sqladmin.googleapis.com/sql/v1beta4"


class AccessDenied(PermissionError):
    """The provider refused this identity before it reached PostgreSQL."""


def impersonate(account: str) -> Any:
    """Require the operator's own permission to act as this one service account."""
    import google.auth
    from google.auth import impersonated_credentials

    # Ignore the ambient project that accompanies the default credentials.
    source, _ = google.auth.default(scopes=[_SCOPE])
    return impersonated_credentials.Credentials(  # type: ignore[no-untyped-call]
        source, target_principal=account, target_scopes=[_SCOPE]
    )


def _instance(credentials: Any, project: str, name: str) -> dict[str, Any]:
    from google.auth.transport.requests import AuthorizedSession

    with AuthorizedSession(credentials) as http:  # type: ignore[no-untyped-call]
        response = http.get(
            f"{_ADMIN_API}/projects/{project}/instances/{name}", timeout=30
        )
        if response.status_code == 403:
            raise AccessDenied("Instance access denied")
        response.raise_for_status()
        result: dict[str, Any] = response.json()
        return result


def _connect(
    credentials: Any, name: str, login: str, database: str, autocommit: bool
) -> tuple[Any, Database]:
    from google.cloud.sql.connector import Connector

    connector = Connector(
        ip_type="PRIVATE", enable_iam_auth=True, credentials=credentials
    )
    try:
        return connector, connector.connect(
            name, "psycopg", user=login, db=database, autocommit=autocommit
        )
    except BaseException as error:
        connector.close()
        if getattr(error, "status", None) == 403:
            raise AccessDenied("Instance access denied") from None
        raise


@dataclass(frozen=True)
class Deployment:
    """Explicit operator inputs. Record the approved digest outside this tool."""

    settings: Path
    owner_pin: Path
    approved_digest: str
    project: str
    connection_name: str

    def plan(self) -> dict[str, Any]:
        """Refuse a missing or mismatched project, instance or approval."""
        quota = os.environ.get("GOOGLE_CLOUD_QUOTA_PROJECT")
        if quota is not None and quota != self.project:
            raise ValueError("Quota project differs from the approved project")
        plan = development_plan(
            self.settings,
            owner_pin=self.owner_pin,
            effective_project=self.project,
            resource_project=self.connection_name.partition(":")[0],
        )
        if self.connection_name != plan["sql"][
            "connection_name"
        ] or self.approved_digest != plan_digest(plan):
            raise ValueError("Unapproved database target")
        return plan

    def _verify(self, plan: dict[str, Any], instance: dict[str, Any]) -> None:
        """Compare the provider's own record, read under the duty's identity."""
        settings = instance.get("settings", {})
        network = settings.get("ipConfiguration", {})
        flags = {f["name"]: f.get("value") for f in settings.get("databaseFlags", [])}
        target = plan["sql"]
        if (
            instance.get("project"),
            instance.get("connectionName"),
            instance.get("region"),
            instance.get("databaseVersion"),
            network.get("ipv4Enabled"),
            network.get("privateNetwork"),
            network.get("sslMode"),
            flags.get("cloudsql.iam_authentication"),
            settings.get("connectorEnforcement"),
        ) != (
            plan["project"],
            target["connection_name"],
            plan["region"],
            target["database_version"],
            target["public_ip"],
            plan["network"],
            target["ssl_mode"],
            target["cloudsql.iam_authentication"],
            "REQUIRED",
        ):
            raise ValueError("Instance differs from the approved plan")

    @contextmanager
    def session(
        self, duty: str, database: str, *, autocommit: bool = False
    ) -> Iterator[Database]:
        """Yield a fresh, idle connection for one duty. Never pool or reuse it."""
        plan = self.plan()
        account = plan["service_accounts"][duty]
        login = account.removesuffix(".gserviceaccount.com")
        credentials = impersonate(account)
        name = self.connection_name.rpartition(":")[2]
        self._verify(plan, _instance(credentials, self.project, name))
        connector, db = _connect(
            credentials, self.connection_name, login, database, autocommit
        )
        with closing(connector), closing(db):
            if not isinstance(db, psycopg.Connection) or db.info.user != login:
                raise PermissionError("Unexpected database session")
            with db.transaction():
                if db.execute(
                    "SELECT session_user, current_user, current_database()"
                ).fetchone() != (login, login, database):
                    raise PermissionError("Unexpected database session")
            yield db
