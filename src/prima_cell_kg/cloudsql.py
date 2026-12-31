"""Open one development session at a time under a named duty's own IAM login.

The operator names the project and instance. Nothing is read from the active
gcloud configuration. The `live` extra supplies the Google clients, imported
only after the approved plan has been checked.
"""

import asyncio
import os
from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from typing import Any

import psycopg

from prima_cell_kg.development import development_plan
from prima_cell_kg.provision import plan_digest
from prima_cell_kg.schema import Database

_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_ADMIN_API = "https://sqladmin.googleapis.com/sql/v1beta4"
_CERTIFICATE = ":generateEphemeralCert"
_USERINFO = "https://openidconnect.googleapis.com/v1/userinfo"
# Each of these can send a session or a bearer token to another host.
_REDIRECTS = {
    "API_ENDPOINT_OVERRIDE",
    "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
    "STORAGE_EMULATOR_HOST",
}


class AccessDenied(PermissionError):
    """The provider refused this identity a connection certificate."""


def refuse_overrides() -> None:
    """libpq reads PG* even when the connector supplies its own socket."""
    found = sorted(k for k in os.environ if k.startswith("PG") or k in _REDIRECTS)
    if found:
        raise ValueError(f"Unset {', '.join(found)}")


@cache
def operator(project: str) -> tuple[Any, str]:
    """Load one personal login for this process and ask the provider who it is.

    Never fall back to a service account key or the identity of the host.
    """
    import google.auth
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2.credentials import Credentials

    # Ignore the ambient project that accompanies the default credentials.
    source, _ = google.auth.default()
    if not isinstance(source, Credentials):
        raise PermissionError("Log in as a person first")
    if source.quota_project_id not in (None, project):
        raise ValueError("Quota project differs from the approved project")
    with AuthorizedSession(source) as http:  # type: ignore[no-untyped-call]
        response = http.get(_USERINFO, timeout=30)
        response.raise_for_status()
        claims = response.json()
    if not claims.get("email") or claims.get("email_verified") is not True:
        raise PermissionError("Unverified operator identity")
    return source, str(claims["email"])


def impersonate(account: str, project: str) -> Any:
    """Require the operator's own permission to act as this one service account."""
    from google.auth import impersonated_credentials

    source, _ = operator(project)
    return impersonated_credentials.Credentials(  # type: ignore[no-untyped-call]
        source, target_principal=account, target_scopes=[_SCOPE]
    )


def _instance(credentials: Any, project: str, name: str) -> dict[str, Any]:
    from google.auth.transport.requests import AuthorizedSession
    from google.cloud.sql.connector.utils import generate_keys

    url = f"{_ADMIN_API}/projects/{project}/instances/{name}"
    with AuthorizedSession(credentials) as http:  # type: ignore[no-untyped-call]
        response = http.get(url, timeout=30)
        if response.status_code == 403:
            # Reading this record and connecting are separate permissions. Ask
            # for a certificate too, with a key that is thrown away.
            _, key = asyncio.run(generate_keys())
            response = http.post(
                url + _CERTIFICATE, json={"public_key": key}, timeout=30
            )
            if response.status_code == 403:
                raise AccessDenied("Connection certificate denied")
            raise PermissionError("Instance record denied without a login denial")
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
        request = getattr(error, "request_info", None)
        if getattr(error, "status", None) == 403 and str(
            getattr(request, "url", "")
        ).endswith(_CERTIFICATE):
            raise AccessDenied("Connection certificate denied") from None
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
        refuse_overrides()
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

    def operator(self) -> str:
        """Name the person behind every duty in this process."""
        self.plan()
        return operator(self.project)[1]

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
        credentials = impersonate(account, self.project)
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
