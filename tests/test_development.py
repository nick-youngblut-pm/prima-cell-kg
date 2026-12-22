"""Private configuration contract using only synthetic inputs."""

import os
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg.development import development_plan

TEMPLATES = Path(__file__).parents[1] / "development"
PROJECT = "example-test"


@pytest.fixture
def settings(tmp_path: Path) -> Path:
    text = (TEMPLATES / "environment.example.toml").read_text()
    lines = []
    for line in text.splitlines():
        key, _, value = line.partition(" = ")
        if value.startswith('""'):
            name = PROJECT if key == "project" else "test-" + key.replace("_", "-")
            if key in {"working", "authority", "snapshot", "sibling"}:
                name = key
            line = f'{key} = "{name}"'
        lines.append(line.replace(" = 0", " = 10"))
    path = tmp_path / "input.toml"
    path.write_text("\n".join(lines))
    return path


@pytest.fixture
def pin(tmp_path: Path) -> Path:
    path = tmp_path / "owner.toml"
    text = (TEMPLATES / "owner.example.toml").read_text()
    path.write_text(text.replace('""', f'"{PROJECT}"'))
    return path


def plan(settings: Path, pin: Path) -> dict[str, Any]:
    return development_plan(
        settings, owner_pin=pin, effective_project=PROJECT, resource_project=PROJECT
    )


def expected_logins(settings: Path) -> dict[str, str]:
    accounts = tomllib.loads(settings.read_text())["accounts"]
    return {duty: f"{account}@{PROJECT}.iam" for duty, account in accounts.items()}


def test_plan(settings: Path, pin: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLOUDSDK_CORE_PROJECT", "other-project")
    result = plan(settings, pin)
    assert result == plan(settings, pin)
    assert result["service_accounts"] == {
        duty: f"{login}.gserviceaccount.com"
        for duty, login in expected_logins(settings).items()
    }
    assert result["project"] == PROJECT
    assert result["project_flag"] == f"--project={PROJECT}"
    assert result["managed_credential"]["project"] == PROJECT
    assert result["managed_credential"]["consumer"] == "ingestion"
    assert result["network"].startswith(f"projects/{PROJECT}/")
    assert result["registry"].startswith(f"test-region-docker.pkg.dev/{PROJECT}/")
    database = result["sql"]
    assert database["connection_name"] == f"{PROJECT}:test-region:test-instance"
    assert database["connector"] == {"ip_type": "PRIVATE", "enable_iam_auth": True}
    assert database["cloudsql.iam_authentication"] == "on"
    assert database["ssl_mode"] == "ENCRYPTED_ONLY"
    assert not database["public_ip"]
    assert result["storage"] == {
        "uniform_bucket_level_access": True,
        "public_access_prevention": "enforced",
        "staging": {
            "bucket": "test-staging-bucket",
            "object_prefix": "test-staging-prefix/",
            "create": "worker",
            "get": ["ingestion", "publisher"],
        },
        "release": {
            "bucket": "test-release-bucket",
            "object_prefix": "test-release-prefix/",
            "create": "publisher",
            "get": ["builder"],
            "if_generation_match": 0,
            "retention_seconds": 10,
            "retention_lock": "pending separate approval",
        },
    }
    for channel, unit in (
        ("slurm", "cpu_seconds"),
        ("batch", "usd_micros"),
        ("model", "tokens"),
    ):
        assert result["proposed_routes"][channel] == {
            "unit": unit,
            "ceiling": 10,
            "gpu_seconds_ceiling": 10 if channel == "slurm" else 0,
            "source_id": "test-source-id",
            "max_age_seconds": 10,
        }


@pytest.mark.parametrize("tier", ["staging", "release"])
def test_object_scope(settings: Path, pin: Path, tier: str) -> None:
    rule = plan(settings, pin)["storage"][tier]
    prefix = rule["object_prefix"]
    assert f"test-{tier}-prefix/file".startswith(prefix)
    assert not f"test-{tier}-prefix-other/file".startswith(prefix)
    assert not "other/file".startswith(prefix)


def test_cpu_only(settings: Path, pin: Path) -> None:
    settings.write_text(
        settings.read_text().replace("gpu_seconds = 10", "gpu_seconds = 0")
    )
    assert plan(settings, pin)["proposed_routes"]["slurm"]["gpu_seconds_ceiling"] == 0


@pytest.mark.parametrize(
    "target", ["settings", "pin", "client", "resource", "all_untrusted"]
)
@pytest.mark.parametrize("value", ["", "other-project", "example-test "])
def test_no_plan_on_mismatch(
    settings: Path, pin: Path, target: str, value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CLOUDSDK_CORE_PROJECT", "other-project")
    monkeypatch.setenv("GOOGLE_CLOUD_PROJECT", "other-project")
    if target in {"settings", "all_untrusted"}:
        settings.write_text(settings.read_text().replace(PROJECT, value))
    if target == "pin":
        pin.write_text(pin.read_text().replace(PROJECT, value))
    with pytest.raises(ValueError):
        development_plan(
            settings,
            owner_pin=pin,
            effective_project=value
            if target in {"client", "all_untrusted"}
            else PROJECT,
            resource_project=value
            if target in {"resource", "all_untrusted"}
            else PROJECT,
        )


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ('project = "example-test"', ""),
        ('"development"', '"production"'),
        ('"test-ingestion"', '"test-producer"'),
        ('"test-sibling-reader"', '"test-reader"'),
        ('"test-release-bucket"', '"test-staging-bucket"'),
        ('"sibling"', '"snapshot"'),
        ('"snapshot"', '"postgres"'),
        ('"snapshot"', '"cloudsqladmin"'),
        ('"working"', '"template0"'),
        ('"authority"', '"template1"'),
        ('"snapshot"', '"a/b"'),
        ('"test-instance"', '"other-project:region:instance"'),
        ('"test-release-prefix"', '""'),
        ('"test-staging-prefix"', '"../other"'),
        ('"test-release-prefix"', '"*"'),
        ("retention_seconds = 10", "retention_seconds = 3155760001"),
        ("gpu_seconds = 10", "gpu_seconds = -1"),
        ("tokens = 10", "tokens = true"),
        ("usd_micros = 10", "usd_micros = 0"),
        ("cpu_seconds = 10", "cpu_seconds = -1"),
        ("max_age_seconds = 10", "max_age_seconds = 2147483648"),
        ("source_id", "missing"),
        ("[accounts]", "public_ip = true\n[accounts]"),
    ],
)
def test_invalid_config(settings: Path, pin: Path, old: str, new: str) -> None:
    text = settings.read_text()
    assert old in text
    settings.write_text(text.replace(old, new))
    with pytest.raises(ValueError):
        plan(settings, pin)


def test_independent_inputs(settings: Path, pin: Path) -> None:
    with pytest.raises(ValueError):
        plan(settings, settings)
    with pytest.raises(ValueError):
        plan(TEMPLATES / "environment.example.toml", pin)
    pin.unlink()
    with pytest.raises(FileNotFoundError):
        plan(settings, pin)


@pytest.fixture
def application_db() -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    """Exercise database ACLs away from the test server's maintenance database."""
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.fail("Set TEST_DATABASE_URL or select -m 'not postgres'")
    name = "test_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with (
                psycopg.connect(dsn, dbname=name) as connection,
                connection.transaction(force_rollback=True),
            ):
                yield connection
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


@pytest.mark.postgres
@pytest.mark.parametrize(
    ("tier", "allowed"),
    [
        ("working", {"ingestion", "publisher"}),
        ("authority", {"approver", "reviewer", "accountant"}),
        ("snapshot", {"reader"}),
        ("sibling", {"sibling_reader"}),
    ],
)
def test_database_grants(
    application_db: psycopg.Connection[tuple[object, ...]],
    settings: Path,
    pin: Path,
    tier: str,
    allowed: set[str],
) -> None:
    db = application_db
    settings.write_text(
        settings.read_text().replace(f'"{tier}"', f'"{db.info.dbname}"')
    )
    result = plan(settings, pin)
    logins = expected_logins(settings)
    for login in logins.values():
        db.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(login)))
    db.execute("""
        CREATE SCHEMA staging;
        CREATE TABLE staging.candidate (id integer);
        CREATE SCHEMA publication;
        CREATE FUNCTION publication.promote(text) RETURNS int LANGUAGE sql AS 'SELECT 1';
        CREATE SCHEMA sdk;
        CREATE TABLE sdk.base (id integer);
        CREATE VIEW sdk.projection AS SELECT id FROM sdk.base;
    """)
    scripts = result["sql"]["bootstrap"]
    with pytest.raises(psycopg.errors.RaiseException), db.transaction():
        db.execute(scripts["working" if tier != "working" else "snapshot"])
    db.execute(scripts[tier])
    if tier == "working":
        for duty, login in logins.items():
            assert db.execute(
                "SELECT has_function_privilege(%s::name, 'publication.promote(text)'::regprocedure::oid, 'EXECUTE')",
                (login,),
            ).fetchone() == (duty == "publisher",)
    checks = [
        ("INSERT INTO staging.candidate VALUES (1)", "ingestion"),
        ("SELECT publication.promote('test')", "publisher"),
        (
            "SELECT * FROM sdk.projection",
            "reader" if tier == "snapshot" else "sibling_reader",
        ),
        ("INSERT INTO sdk.projection VALUES (1)", None),
        ("SELECT * FROM sdk.base", None),
        ("DELETE FROM staging.candidate", None),
        ("CREATE TABLE public.extra (id int)", None),
        ("CREATE TEMP TABLE extra (id int)", None),
        ("CREATE SCHEMA extra", None),
    ]
    for duty, login in logins.items():
        db.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(login)))
        assert db.execute(
            "SELECT has_database_privilege(current_database(), 'CONNECT')"
        ).fetchone() == (duty in allowed,)
        for query, grantee in checks:
            if duty in allowed and duty == grantee:
                db.execute(query)
            else:
                with (
                    pytest.raises(psycopg.errors.InsufficientPrivilege),
                    db.transaction(),
                ):
                    db.execute(query)
        db.execute("RESET ROLE")
