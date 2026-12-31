"""Session binding with fake provider clients. No network or credentials."""

import inspect
import json
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from google.auth import compute_engine, impersonated_credentials
from google.cloud.sql import connector as provider
from google.cloud.sql.connector.enums import DriverMapping
from google.oauth2.credentials import Credentials

from prima_cell_kg import cloudsql
from prima_cell_kg.cloudsql import AccessDenied, Deployment
from prima_cell_kg.provision import plan_digest
from prima_cell_kg.release_storage import open_bucket
from tests import test_development as dev
from tools import seal_fixture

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

    for name in ("operator", "impersonate", "_instance", "_connect"):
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


@pytest.mark.parametrize(
    "name",
    [
        "PGHOSTADDR",
        "PGSERVICE",
        "PGOPTIONS",
        "PGSSLMODE",
        "STORAGE_EMULATOR_HOST",
        "API_ENDPOINT_OVERRIDE",
        "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
    ],
)
def test_refuse_redirects_before_any_client(
    settings: Path,
    pin: Path,
    tmp_path: Path,
    name: str,
    monkeypatch: pytest.MonkeyPatch,
    forbid_clients: None,
) -> None:
    def fail(*args: object, **kwargs: object) -> None:
        pytest.fail("Client created despite an override")

    monkeypatch.setattr("google.cloud.storage.Client", fail)
    monkeypatch.setattr(psycopg, "connect", fail)
    live = deployment(settings, pin)
    monkeypatch.setenv(name, "http://127.0.0.1:9")
    with pytest.raises(ValueError, match=name), live.session("reader", "snapshot"):
        pass
    with pytest.raises(ValueError, match=name):
        live.operator()
    with pytest.raises(ValueError, match=name):
        open_bucket(object(), project=dev.PROJECT, name="example")
    output = tmp_path / "sealed"
    with pytest.raises(ValueError, match=name):
        seal_fixture.main(["--url", "postgresql://", "--output", str(output)])
    assert not output.exists()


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
    monkeypatch.setattr(cloudsql, "impersonate", lambda account, project: account)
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
    monkeypatch.setattr(cloudsql, "impersonate", lambda account, project: account)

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

    def refuse(action: str, expected: type[Exception]) -> None:
        connector.error = RuntimeError("private detail")
        connector.error.status = 403
        connector.error.request_info = SimpleNamespace(
            url="https://example.org" + action
        )
        with pytest.raises(expected) as caught, live.session("reader", "snapshot"):
            pass
        assert type(caught.value) is expected

    refuse("/test-instance:generateEphemeralCert", AccessDenied)
    # Being unable to read the settings does not show that login is denied.
    refuse("/test-instance/connectSettings", RuntimeError)
    connector.error = TimeoutError()
    with pytest.raises(TimeoutError), live.session("reader", "snapshot"):
        pass
    assert connector.closed == 3


class Web:
    """Stand in for AuthorizedSession and record each call."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *replies: Any) -> None:
        self.replies, self.calls = list(replies), []
        monkeypatch.setattr(
            "google.auth.transport.requests.AuthorizedSession", self.open
        )

    calls: list[tuple[str, str, object]]

    def open(self, credentials: object) -> Any:
        def call(method: str) -> Callable[..., Any]:
            def send(url: str, *, timeout: int, json: Any = None) -> Any:
                self.calls.append((method, url, credentials))
                if method == "POST":
                    assert json["public_key"].startswith("-----BEGIN PUBLIC KEY")
                status, body = self.replies.pop(0)

                def check() -> None:
                    if status >= 400:
                        raise RuntimeError(status)

                return SimpleNamespace(
                    status_code=status, json=lambda: body, raise_for_status=check
                )

            return send

        return nullcontext(SimpleNamespace(get=call("GET"), post=call("POST")))


INSTANCE = (
    "https://sqladmin.googleapis.com/sql/v1beta4/projects/example-test"
    "/instances/test-instance"
)


def test_admin_api_request(monkeypatch: pytest.MonkeyPatch) -> None:
    web = Web(monkeypatch, (200, {"name": "test-instance"}), (500, {}))
    described = cloudsql._instance("duty", dev.PROJECT, "test-instance")
    assert described == {"name": "test-instance"}
    assert web.calls == [("GET", INSTANCE, "duty")]
    with pytest.raises(RuntimeError):
        cloudsql._instance("duty", dev.PROJECT, "test-instance")


@pytest.mark.parametrize(
    ("status", "expected"), [(403, AccessDenied), (200, PermissionError)]
)
def test_only_a_refused_certificate_denies_login(
    monkeypatch: pytest.MonkeyPatch, status: int, expected: type[Exception]
) -> None:
    web = Web(monkeypatch, (403, {}), (status, {}))
    with pytest.raises(PermissionError) as caught:
        cloudsql._instance("duty", dev.PROJECT, "test-instance")
    assert type(caught.value) is expected
    assert web.calls[1] == ("POST", INSTANCE + ":generateEphemeralCert", "duty")


@pytest.fixture
def login(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A synthetic default credentials file, read by the real loader."""
    path = tmp_path / "login.json"
    fields = ("client_id", "client_secret", "refresh_token")
    path.write_text(
        json.dumps({"type": "authorized_user", **dict.fromkeys(fields, "example")})
    )
    monkeypatch.setenv("GOOGLE_APPLICATION_CREDENTIALS", str(path))
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "active-other")
    monkeypatch.delenv("GOOGLE_CLOUD_QUOTA_PROJECT", raising=False)
    cloudsql.operator.cache_clear()
    yield path
    cloudsql.operator.cache_clear()


def _quota(path: Path, project: str) -> None:
    path.write_text(
        json.dumps({**json.loads(path.read_text()), "quota_project_id": project})
    )


def test_operator_login(login: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    claims = {"email": "one@example.org", "email_verified": True}
    web = Web(monkeypatch, (200, claims))
    _quota(login, dev.PROJECT)
    seen: dict[str, Any] = {}
    monkeypatch.setattr(
        impersonated_credentials,
        "Credentials",
        lambda source, **kwargs: seen.update(kwargs, source=source),
    )
    source, email = cloudsql.operator(dev.PROJECT)
    assert email == "one@example.org" and isinstance(source, Credentials)
    # Every duty uses the login that was recorded.
    cloudsql.impersonate("account", dev.PROJECT)
    assert seen["source"] is source and seen["target_principal"] == "account"
    assert "active-other" not in seen.values()
    assert [call[:2] for call in web.calls] == [
        ("GET", "https://openidconnect.googleapis.com/v1/userinfo")
    ]


def test_refuse_stored_quota_project(
    login: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    web = Web(monkeypatch)
    _quota(login, "active-other")
    with pytest.raises(ValueError, match="Quota"):
        cloudsql.operator(dev.PROJECT)
    assert not web.calls


@pytest.mark.parametrize(
    "claims", [{}, {"email": "one@example.org"}, {"email_verified": True}]
)
def test_refuse_unidentified_operator(
    login: Path, monkeypatch: pytest.MonkeyPatch, claims: dict[str, object]
) -> None:
    Web(monkeypatch, (200, claims))
    with pytest.raises(PermissionError, match="identity"):
        cloudsql.operator(dev.PROJECT)


def test_refuse_host_identity(login: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    web = Web(monkeypatch)
    host = compute_engine.Credentials()  # type: ignore[no-untyped-call]
    monkeypatch.setattr("google.auth.default", lambda: (host, dev.PROJECT))
    with pytest.raises(PermissionError, match="person"):
        cloudsql.operator(dev.PROJECT)
    assert not web.calls


def test_storage_client_is_explicit(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "active-other")
    seen: list[dict[str, Any]] = []

    class Client:
        def __init__(self, **kwargs: Any) -> None:
            seen.append(kwargs)

        def bucket(self, name: str) -> str:
            return name

    monkeypatch.setattr("google.cloud.storage.Client", Client)
    assert open_bucket("duty", project=dev.PROJECT, name="example") == "example"
    assert seen == [{"project": dev.PROJECT, "credentials": "duty"}]
