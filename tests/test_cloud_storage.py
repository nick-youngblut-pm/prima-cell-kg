"""Project and ownership checks before any checkpoint write."""

from types import SimpleNamespace
from typing import Any

import pytest

from prima_cell_kg.checkpoint import Hold
from prima_cell_kg.cloud_storage import open_bucket, provider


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
        assert options["client_options"] == {"quota_project_id": project}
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
        "checkpoints", project="example-test", project_number=42, make_client=service()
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
            "checkpoints", project=project, project_number=number, make_client=make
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
            project="example-test",
            project_number=42,
            make_client=service(**changes),
        )


def test_missing_extra_has_a_clear_message() -> None:
    with pytest.raises(Hold, match="compute extra"):
        provider("google.cloud.absent")
