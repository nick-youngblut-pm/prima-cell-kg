"""Session binding with fake provider clients. No network or credentials."""

import inspect
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from google.auth import impersonated_credentials
from google.cloud.sql import connector as provider
from google.cloud.sql.connector.enums import DriverMapping

from prima_cell_kg import cloudsql
from prima_cell_kg.cloudsql import AccessDenied, Deployment
from prima_cell_kg.provision import plan_digest
from tests import test_development as dev

settings = dev.settings
pin = dev.pin
NAME = "example-test:test-region:test-instance"


def deployment(settings: Path, pin: Path) -> Deployment:
    return Deployment(
        settings, pin, plan_digest(dev.plan(settings, pin)), dev.PROJECT, NAME
    )


def record() -> dict[str, Any]:
    return {
        "project": dev.PROJECT,
        "connectionName": NAME,
        "region": "test-region",
        "databaseVersion": "POSTGRES_16",
        "settings": {
            "connectorEnforcement": "REQUIRED",
            "databaseFlags": [{"name": "cloudsql.iam_authentication", "value": "on"}],
            "ipConfiguration": {
                "ipv4Enabled": False,
                "privateNetwork": f"projects/{dev.PROJECT}/global/networks/test-network",
                "sslMode": "ENCRYPTED_ONLY",
            },
        },
    }


class FakeConnection(psycopg.Connection[Any]):
    """Answers only the identity query that opens every session."""

    def __init__(self, login: str, identity: tuple[str, str, str]) -> None:
        self.login = login
        self.identity = identity
        self.stopped = False

    def __del__(self, *args: Any) -> None: ...

    @property
    def info(self) -> Any:
        return SimpleNamespace(user=self.login)

    def transaction(self, *args: Any, **kwargs: Any) -> Any:
        return nullcontext()

    def execute(self, *args: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(fetchone=lambda: self.identity)

    def close(self) -> None:
        self.stopped = True


@pytest.fixture
def forbid_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*args: object) -> None:
        pytest.fail("Client created before target approval")

    for name in ("impersonate", "_instance", "_connect"):
        monkeypatch.setattr(cloudsql, name, fail)


@pytest.mark.parametrize(
    "change",
    [
        {"project": ""},
        {"project": "other-project"},
        {"connection_name": ""},
        {"connection_name": "test-instance"},
        {"connection_name": "other-project:test-region:test-instance"},
        {"connection_name": "example-test:test-region:other-instance"},
        {"approved_digest": ""},
        {"approved_digest": "0" * 64},
    ],
)
def test_refuse_before_any_client(
    settings: Path,
    pin: Path,
    change: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    forbid_clients: None,
) -> None:
    monkeypatch.setenv("CLOUDSDK_CORE_PROJECT", change.get("project", "active-other"))
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", change.get("project", "active-other"))
    live = replace(deployment(settings, pin), **change)  # type: ignore[arg-type]
    with pytest.raises(ValueError), live.session("reader", "snapshot"):
        pass


def test_refuse_ambient_quota_project(
    settings: Path, pin: Path, monkeypatch: pytest.MonkeyPatch, forbid_clients: None
) -> None:
    live = deployment(settings, pin)
    monkeypatch.setenv("GOOGLE_CLOUD_QUOTA_PROJECT", "active-other")
    with pytest.raises(ValueError, match="Quota"), live.session("reader", "snapshot"):
        pass


def _drop(*path: str) -> Callable[[dict[str, Any]], None]:
    def change(row: dict[str, Any]) -> None:
        for key in path[:-1]:
            row = row[key]
        del row[path[-1]]

    return change


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(project="other-project"),
        lambda r: r.update(connectionName="other"),
        lambda r: r.update(region="other"),
        lambda r: r.update(databaseVersion="POSTGRES_17"),
        lambda r: r["settings"].update(databaseFlags=[]),
        lambda r: r["settings"]["ipConfiguration"].update(ipv4Enabled=True),
        _drop("settings", "ipConfiguration", "ipv4Enabled"),
        _drop("settings", "ipConfiguration", "privateNetwork"),
        _drop("settings", "ipConfiguration", "sslMode"),
        _drop("settings", "connectorEnforcement"),
        _drop("settings"),
    ],
)
def test_refuse_instance_drift(
    settings: Path,
    pin: Path,
    change: Callable[[dict[str, Any]], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    row = record()
    change(row)
    monkeypatch.setattr(cloudsql, "impersonate", lambda account: account)
    monkeypatch.setattr(cloudsql, "_instance", lambda *args: row)
    monkeypatch.setattr(
        cloudsql, "_connect", lambda *args: pytest.fail("Connected to a drifted target")
    )
    with (
        pytest.raises(ValueError, match="differs"),
        deployment(settings, pin).session("reader", "snapshot"),
    ):
        pass


@pytest.fixture
def connector(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Record provider calls and check them against the installed signature."""
    login = f"test-reader@{dev.PROJECT}.iam"
    seen = SimpleNamespace(
        db=FakeConnection(login, (login, login, "snapshot")), closed=0, error=None
    )
    signature = inspect.signature(provider.Connector)

    class Fake:
        def __init__(self, **kwargs: Any) -> None:
            signature.bind(**kwargs)
            seen.options = kwargs

        def connect(self, name: str, driver: str, **kwargs: Any) -> FakeConnection:
            assert DriverMapping[driver.upper()].value == "POSTGRES"
            seen.call = name, driver, kwargs
            if seen.error:
                raise seen.error
            result: FakeConnection = seen.db
            return result

        def close(self) -> None:
            seen.closed += 1

    monkeypatch.setattr(provider, "Connector", Fake)
    monkeypatch.setattr(cloudsql, "impersonate", lambda account: account)

    def instance(credentials: str, project: str, name: str) -> dict[str, Any]:
        seen.described = credentials, project, name
        return record()

    monkeypatch.setattr(cloudsql, "_instance", instance)
    return seen


def test_private_iam_session(
    settings: Path, pin: Path, connector: SimpleNamespace
) -> None:
    live = deployment(settings, pin)
    account = f"test-reader@{dev.PROJECT}.iam.gserviceaccount.com"
    with live.session("reader", "snapshot", autocommit=True) as db:
        assert id(db) == id(connector.db)
        assert not connector.db.stopped
    assert connector.db.stopped and connector.closed == 1
    assert connector.described == (account, dev.PROJECT, "test-instance")
    assert connector.options == {
        "ip_type": "PRIVATE",
        "enable_iam_auth": True,
        "credentials": account,
    }
    assert connector.call == (
        NAME,
        "psycopg",
        {
            "user": f"test-reader@{dev.PROJECT}.iam",
            "db": "snapshot",
            "autocommit": True,
        },
    )


@pytest.mark.parametrize("field", [0, 1, 2, None])
def test_refuse_unexpected_session(
    settings: Path, pin: Path, connector: SimpleNamespace, field: int | None
) -> None:
    if field is None:
        connector.db.login = "other"
    else:
        identity = list(connector.db.identity)
        identity[field] = "other"
        connector.db.identity = tuple(identity)
    with (
        pytest.raises(PermissionError, match="session"),
        deployment(settings, pin).session("reader", "snapshot"),
    ):
        pass
    assert connector.db.stopped and connector.closed == 1


def test_provider_denial(settings: Path, pin: Path, connector: SimpleNamespace) -> None:
    live = deployment(settings, pin)
    connector.error = RuntimeError("private detail")
    connector.error.status = 403
    with pytest.raises(AccessDenied), live.session("reader", "snapshot"):
        pass
    connector.error = TimeoutError()
    with pytest.raises(TimeoutError), live.session("reader", "snapshot"):
        pass
    assert connector.closed == 2


def test_impersonation_ignores_ambient_project(monkeypatch: pytest.MonkeyPatch) -> None:
    source = SimpleNamespace(universe_domain="googleapis.com")
    seen: dict[str, Any] = {}
    monkeypatch.setattr("google.auth.default", lambda scopes: (source, "active-other"))
    monkeypatch.setattr(
        impersonated_credentials,
        "Credentials",
        lambda source, **kwargs: seen.update(kwargs, source=source),
    )
    cloudsql.impersonate("account")
    assert seen["source"] is source and seen["target_principal"] == "account"
    assert "active-other" not in seen.values()
