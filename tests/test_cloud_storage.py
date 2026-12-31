"""Identity, project and ownership checks before any checkpoint write."""

import json
from types import SimpleNamespace
from typing import Any

import pytest

from prima_cell_kg import cloud_storage
from prima_cell_kg.checkpoint import Hold
from prima_cell_kg.cloud_storage import impersonate, open_bucket, provider

BROKER = "broker@example-test.iam.gserviceaccount.com"
IDENTITY = object()


def service(**changes: Any) -> Any:
    """Return a client factory whose bucket belongs to project 42."""
    fields: dict[str, Any] = {
        "name": "checkpoints",
        "project_number": 42,
        "ubla": True,
        "prevention": "enforced",
        "project": None,
    } | changes

    def make(**options: Any) -> Any:
        project = options["project"]
        assert options == {
            "project": project,
            "credentials": IDENTITY,
            "client_options": {"api_endpoint": "https://storage.googleapis.com"},
        }
        bucket = SimpleNamespace(
            name=fields["name"],
            project_number=fields["project_number"],
            iam_configuration=SimpleNamespace(
                uniform_bucket_level_access_enabled=fields["ubla"],
                public_access_prevention=fields["prevention"],
            ),
        )

        def get_bucket(name: str) -> Any:
            assert name == "checkpoints"
            return bucket

        return SimpleNamespace(
            project=fields["project"] or project, get_bucket=get_bucket
        )

    return make


def test_active_project_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("GOOGLE_CLOUD_PROJECT", "CLOUDSDK_CORE_PROJECT"):
        monkeypatch.setenv(name, "other-project")
    bucket = open_bucket(
        "checkpoints",
        credentials=IDENTITY,
        project="example-test",
        project_number=42,
        make_client=service(),
    )
    assert getattr(bucket, "name", None) == "checkpoints"


@pytest.mark.parametrize(
    ("project", "number"), [("", 42), ("example-test", 0), ("Example", 42)]
)
def test_missing_project_never_builds_a_client(project: str, number: int) -> None:
    def make(**_: Any) -> Any:
        raise AssertionError("client created")

    with pytest.raises(Hold, match="explicit project"):
        open_bucket(
            "checkpoints",
            credentials=IDENTITY,
            project=project,
            project_number=number,
            make_client=make,
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"project": "other-project"},
        {"project_number": 43},
        {"project_number": None},
        {"name": "other"},
        {"ubla": False},
        {"prevention": "inherited"},
    ],
)
def test_wrong_owner_or_policy(changes: dict[str, Any]) -> None:
    with pytest.raises(Hold):
        open_bucket(
            "checkpoints",
            credentials=IDENTITY,
            project="example-test",
            project_number=42,
            make_client=service(**changes),
        )


def test_missing_extra_has_a_clear_message() -> None:
    with pytest.raises(Hold, match="compute extra"):
        provider("google.cloud.absent")


@pytest.mark.parametrize("effective", [BROKER, "other@example-test", None])
def test_only_the_planned_identity_is_used(
    monkeypatch: pytest.MonkeyPatch, effective: str | None
) -> None:
    """The active login only authorizes the exchange, whoever it is."""
    asked: dict[str, Any] = {}

    class Credentials:
        def __init__(self, source: Any, **options: Any) -> None:
            assert source == "active login"
            asked.update(options)

        def refresh(self, request: Any) -> None:
            self.token = "x"

    def request(url: str, *, method: str, headers: Any, timeout: int) -> Any:
        assert url.startswith("https://oauth2.googleapis.com/") and method == "POST"
        assert headers["Authorization"] == "Bearer x" and timeout == 30
        return SimpleNamespace(data=json.dumps({"email": effective}).encode())

    modules = {
        "google.auth": SimpleNamespace(default=lambda **_: ("active login", "other")),
        "google.auth.impersonated_credentials": SimpleNamespace(
            Credentials=Credentials
        ),
        "google.auth.transport.requests": SimpleNamespace(Request=lambda: request),
    }
    monkeypatch.setattr(cloud_storage, "provider", modules.__getitem__)
    if effective == BROKER:
        assert isinstance(impersonate(BROKER, "example-test"), Credentials)
        assert asked["target_principal"] == BROKER
        assert asked["quota_project_id"] == "example-test"
        return
    with pytest.raises(Hold, match="effective identity"):
        impersonate(BROKER, "example-test")


def test_refused_impersonation_hides_details(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(**_: Any) -> Any:
        raise RuntimeError("diagnostic with private metadata")

    monkeypatch.setattr(
        cloud_storage,
        "provider",
        lambda _: SimpleNamespace(default=refuse, Request=lambda: None),
    )
    with pytest.raises(Hold, match="^Could not act as the planned identity$"):
        impersonate(BROKER, "example-test")


def test_official_client_ignores_endpoint_overrides(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("google.cloud.storage")
    anonymous = provider("google.auth.credentials").AnonymousCredentials()
    for name in ("STORAGE_EMULATOR_HOST", "API_ENDPOINT_OVERRIDE"):
        monkeypatch.setenv(name, "http://127.0.0.1:1")
    clients = []

    class Stop(Exception):
        pass

    def make(**options: Any) -> Any:
        clients.append(cloud_storage._client(**options))
        raise Stop

    with pytest.raises(Stop):
        open_bucket(
            "checkpoints",
            credentials=anonymous,
            project="example-test",
            project_number=42,
            make_client=make,
        )
    (client,) = clients
    assert client._connection.API_BASE_URL == "https://storage.googleapis.com"
    assert client._credentials is anonymous
