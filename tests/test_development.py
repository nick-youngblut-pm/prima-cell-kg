"""Private configuration contract using only synthetic inputs."""

import os
import tomllib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg import export
from prima_cell_kg.consensus import build_consensus
from prima_cell_kg.development import development_plan
from prima_cell_kg.export import export_release
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.provision import Target, plan_digest
from prima_cell_kg.schema import Database, verify_revision
from prima_cell_kg.schema import Target as History
from tests import test_export
from tools.batch_handoff import plan_probe

empty_db = test_export.empty_db
graph = test_export.graph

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
            if key == "image":
                name = "probe"
            if key == "image_sha256":
                name = "a" * 64
            if key in {"private", "snapshot", "sibling"}:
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
    for value in (
        PROJECT,
        "cloudsqliamserviceaccount",
        "test-admin",
        "app_provisioner",
        "app_working",
        "app_protected",
        "app_serving",
        "w001_base",
        "p001_authority",
        "s000_base",
        "model-a",
        "v1",
        "model-b",
        "v2",
    ):
        text = text.replace('""', f'"{value}"', 1)
    path.write_text(text)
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
        for duty, login in (
            expected_logins(settings) | {"administrator": f"test-admin@{PROJECT}.iam"}
        ).items()
    }
    assert result["project"] == PROJECT
    assert result["project_flag"] == f"--project={PROJECT}"
    assert result["managed_credential"]["project"] == PROJECT
    assert result["managed_credential"]["consumer"] == "ingestion"
    assert result["network"].startswith(f"projects/{PROJECT}/")
    repository = f"test-region-docker.pkg.dev/{PROJECT}/test-registry"
    assert result["registry"] == repository
    assert result["gar"] == {
        "format": "DOCKER",
        "private": True,
        "image": f"{repository}/probe@sha256:" + "a" * 64,
        "writer": "image_publisher",
        "readers": ["converter", "batch_pull"],
    }
    image = ContainerImage(
        result["gar"]["image"], "sha256:" + "c" * 64, "sha256:" + "b" * 64
    )
    assert image.matches_target(PROJECT, result["region"])
    # The recovery planner requires a separate worker. No live pull path yet.
    with pytest.raises(ValueError, match="dedicated worker"):
        plan_probe(
            result,
            owner_project=PROJECT,
            worker=result["service_accounts"]["batch_pull"],
            approved_reference=image.reference,
            conversion=image,
            slurm_job_id="123",
            maximum_usd_micros=1,
        )
    database = result["sql"]
    assert database["administrator"] == f"test-admin@{PROJECT}.iam"
    assert database["roles"] == tomllib.loads(pin.read_text())["roles"]
    assert database["restores"] == {}
    assert set(database["databases"]) == {"private", "snapshot", "sibling"}
    assert database["services"] == {
        d: expected_logins(settings)[d] for d in ("admission", "publication")
    }
    assert database["principals"] == {
        duty: expected_logins(settings)[duty]
        for duty in ("reviewer", "approver", "producer", "accountant")
    }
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
        ('"test-registry"', '"other-project/repository"'),
        ('"probe"', '"image:latest"'),
        ("a" * 64, "invalid"),
        ('"test-image-publisher"', '"test-publisher"'),
        ('"test-converter"', '"test-image-publisher"'),
        ('"test-batch-pull"', '"test-image-publisher"'),
        ('"test-sibling-reader"', '"test-reader"'),
        ('"test-release-bucket"', '"test-staging-bucket"'),
        ('"sibling"', '"snapshot"'),
        ('"private"', '"snapshot"'),
        ('private = "private"', 'working = "working"\nauthority = "authority"'),
        ('"test-admission"', '"test-ingestion"'),
        ('"test-publication"', '"test-admission"'),
        ('"snapshot"', '"postgres"'),
        ('"snapshot"', '"cloudsqladmin"'),
        ('"private"', '"template0"'),
        ('"private"', '"template1"'),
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


@pytest.mark.parametrize(
    ("old", "new"),
    [
        ("test-admin", "test-publisher"),
        ("test-admin", ""),
        ("app_working", "app_protected"),
        ("app_working", "pg_read_all_data"),
        ("app_working", "cloudsqlsuperuser"),
        ("app_serving", "none"),
        ("app_working", "test-working"),
        ("app_provisioner", "a" * 64),
        ("[roles]", "[administrators]"),
        ("p001_authority", "s000_base"),
        ("model-a", "model-b"),
        ("cloudsqliamserviceaccount", "other-marker"),
        ("model-a", ""),
        ("v2", ""),
        ('snapshot = ""', 'snapshot = "bad"'),
        ('sibling = ""', 'sibling = "' + "a" * 64 + '"'),
        ("w001_base", "head"),
        ("w001_base", "w999_missing"),
        ("s000_base", ""),
    ],
)
def test_invalid_owner_settings(settings: Path, pin: Path, old: str, new: str) -> None:
    pin.write_text(pin.read_text().replace(old, new))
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


@contextmanager
def _database(
    settings: Path,
    pin: Path,
    tier: str,
    history: History,
) -> Iterator[tuple[Target, Database]]:
    if os.getenv("GITHUB_ACTIONS") != "true":
        pytest.skip("Maintenance ACL changes require the disposable CI cluster")
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.fail("Set TEST_DATABASE_URL or select -m 'not postgres'")
    name = "test_" + uuid4().hex
    physical = tier if history == "serving" else "private"
    old = tomllib.loads(settings.read_text())["databases"][physical]
    settings.write_text(settings.read_text().replace(f'"{old}"', f'"{name}"'))
    result = plan(settings, pin)
    target = Target(
        settings,
        pin,
        plan_digest(result),
        PROJECT,
        PROJECT,
        result["sql"]["connection_name"],
        tier,
    )
    logins = expected_logins(settings)
    roles = result["sql"]["roles"]
    administrator = result["sql"]["administrator"]
    account = sql.Identifier(administrator)
    owner = sql.Identifier(roles[history])
    with psycopg.connect(dsn, autocommit=True) as root, ExitStack() as cleanup:
        marker = result["sql"]["iam_marker"]
        if marker:
            root.execute("CREATE ROLE cloudsqliamserviceaccount NOLOGIN")
            cleanup.callback(root.execute, "DROP ROLE cloudsqliamserviceaccount")
        for login in [*logins.values(), administrator]:
            role = sql.Identifier(login)
            root.execute(sql.SQL("CREATE ROLE {} LOGIN").format(role))
            cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(role))
            if marker:
                root.execute(
                    sql.SQL("GRANT cloudsqliamserviceaccount TO {}").format(role)
                )
        for duty, role_name in roles.items():
            role = sql.Identifier(role_name)
            root.execute(
                sql.SQL("CREATE ROLE {} NOLOGIN {}").format(
                    role, sql.SQL("CREATEDB" if duty == "provisioner" else "NOCREATEDB")
                )
            )
            cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(role))
            root.execute(
                sql.SQL(
                    "GRANT {} TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE"
                ).format(role, account)
            )

        # The disposable cluster starts with the stock PUBLIC grants.
        root.execute("REVOKE ALL ON DATABASE postgres FROM PUBLIC")
        cleanup.callback(
            root.execute, "GRANT CONNECT, TEMP ON DATABASE postgres TO PUBLIC"
        )
        revoke = sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(account)
        cleanup.callback(root.execute, revoke)
        root.execute(
            sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(account)
        )
        for login in [*logins.values(), administrator, *roles.values()]:
            assert root.execute(
                "SELECT has_database_privilege(%s::name, 'postgres', 'CONNECT')",
                (login,),
            ).fetchone() == (login == administrator,)
        with pytest.raises(PermissionError):
            target.create_empty(root)
        with psycopg.connect(
            dsn, dbname="postgres", user=administrator, autocommit=True
        ) as admin:
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                admin.execute(
                    sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))
                )
            for bad in (
                replace(target, effective_project="other-project"),
                replace(target, resource_project=""),
                replace(target, connection_name="wrong"),
                replace(target, approved_digest="wrong"),
            ):
                with pytest.raises(ValueError):
                    bad.create_empty(admin)
            original = pin.read_text()
            pin.write_text(
                original.replace(result["sql"]["revisions"]["working"], "w999_missing")
            )
            with pytest.raises(ValueError, match="packaged history"):
                target.create_empty(admin)
            pin.write_text(original)
            creator_target = (
                replace(target, tier="working") if tier == "authority" else target
            )
            creator_target.create_empty(admin)
            cleanup.callback(
                root.execute, sql.SQL("DROP DATABASE {}").format(sql.Identifier(name))
            )
            assert_reset(admin)
            with pytest.raises(psycopg.errors.DuplicateDatabase):
                creator_target.create_empty(admin)
            assert_reset(admin)
        with (
            psycopg.connect(dsn, dbname=name, user=administrator) as db,
            pytest.raises(PermissionError, match="privileges"),
        ):
            creator_target.prepare(db)
        root.execute(revoke)
        with pytest.raises(
            psycopg.OperationalError, match="permission denied for database"
        ):
            psycopg.connect(dsn, dbname="postgres", user=administrator).close()
        for role_name in roles.values():
            with pytest.raises(
                psycopg.OperationalError, match="not permitted to log in"
            ):
                psycopg.connect(dsn, dbname=name, user=role_name).close()
        with psycopg.connect(dsn, dbname=name, user=administrator) as db:
            with db.transaction(), pytest.raises(ValueError, match="Idle"):
                target.prepare(db)
            creator_target.prepare(db)
            assert_reset(db)
            with db.transaction():
                db.execute(sql.SQL("SET ROLE {}").format(owner))
            with pytest.raises(PermissionError, match="administrator"):
                target.migrate(db)
            with db.transaction():
                db.execute("SET ROLE NONE")
        with psycopg.connect(dsn, dbname=name, user=administrator) as db:
            for step in (target.migrate, target.grant_authority):
                with db.transaction(), pytest.raises(ValueError, match="Idle"):
                    step(db)
            for privilege in (
                "LOGIN",
                "CREATEDB",
                "CREATEROLE",
                "BYPASSRLS",
                "REPLICATION",
            ):
                root.execute(
                    sql.SQL("ALTER ROLE {} {}").format(owner, sql.SQL(privilege))
                )
                with pytest.raises(PermissionError, match="attributes"):
                    target.migrate(db)
                root.execute(
                    sql.SQL("ALTER ROLE {} NO{}").format(owner, sql.SQL(privilege))
                )
            for option in ("INHERIT TRUE", "ADMIN TRUE", "SET FALSE"):
                root.execute(
                    sql.SQL("GRANT {} TO {} WITH {}").format(
                        owner, account, sql.SQL(option)
                    )
                )
                with pytest.raises(PermissionError, match="membership"):
                    target.migrate(db)
                root.execute(
                    sql.SQL(
                        "GRANT {} TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE"
                    ).format(owner, account)
                )
            for member in (owner, account):
                root.execute(sql.SQL("GRANT pg_read_all_data TO {}").format(member))
                with pytest.raises(PermissionError, match="membership"):
                    target.migrate(db)
                root.execute(sql.SQL("REVOKE pg_read_all_data FROM {}").format(member))
            assert_reset(db)
            assert_closed(db, logins)
            yield target, db


@pytest.mark.postgres
@pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only")
def test_non_superuser_bootstrap_stays_closed(settings: Path, pin: Path) -> None:
    """An ordinary role creator retains ADMIN. Do not repair or accept the graph."""
    dsn = os.environ["TEST_DATABASE_URL"]
    pin.write_text(pin.read_text().replace("cloudsqliamserviceaccount", ""))
    result = plan(settings, pin)
    config = result["sql"]
    target = Target(
        settings,
        pin,
        plan_digest(result),
        PROJECT,
        PROJECT,
        config["connection_name"],
        "working",
    )
    login = config["administrator"]
    creator = "test_creator"
    account = sql.Identifier(login)
    with psycopg.connect(dsn, autocommit=True) as root, ExitStack() as cleanup:
        root.execute("CREATE ROLE test_creator LOGIN NOSUPERUSER CREATEROLE CREATEDB")
        cleanup.callback(root.execute, "DROP ROLE test_creator")
        root.execute(sql.SQL("CREATE ROLE {} LOGIN").format(account))
        cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(account))
        with psycopg.connect(dsn, user=creator, autocommit=True) as bootstrap:
            for duty, name in config["roles"].items():
                role = sql.Identifier(name)
                bootstrap.execute(
                    sql.SQL("CREATE ROLE {} NOLOGIN {}").format(
                        role,
                        sql.SQL("CREATEDB" if duty == "provisioner" else "NOCREATEDB"),
                    )
                )
                cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(role))
                bootstrap.execute(
                    sql.SQL(
                        "GRANT {} TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE"
                    ).format(role, account)
                )

        root.execute("REVOKE ALL ON DATABASE postgres FROM PUBLIC")
        cleanup.callback(
            root.execute, "GRANT CONNECT, TEMP ON DATABASE postgres TO PUBLIC"
        )
        root.execute(
            sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(account)
        )
        cleanup.callback(
            root.execute,
            sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(account),
        )

        memberships = """SELECT g.rolname, r.rolname, m.admin_option, m.inherit_option, m.set_option,
                                pg_get_userbyid(m.grantor)
                         FROM pg_auth_members m JOIN pg_roles g ON g.oid=m.roleid
                         JOIN pg_roles r ON r.oid=m.member WHERE g.rolname=ANY(%s)"""
        owners = list(config["roles"].values())
        before = sorted(root.execute(memberships, (owners,)).fetchall())
        assert before == sorted(
            row
            for role in owners
            for row in (
                (role, creator, True, False, False, root.info.user),
                (role, login, False, False, True, creator),
            )
        )
        with psycopg.connect(dsn, user=login, autocommit=True) as admin:
            with pytest.raises(PermissionError, match="owner membership"):
                target.create_empty(admin)
            assert_reset(admin)
        assert sorted(root.execute(memberships, (owners,)).fetchall()) == before
        assert (
            root.execute(
                "SELECT FROM pg_database WHERE datname=%s",
                (config["databases"]["private"],),
            ).fetchone()
            is None
        )


@pytest.mark.postgres
@pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only")
def test_admin_drift_and_unverifiable_reset(settings: Path, pin: Path) -> None:
    dsn = os.environ["TEST_DATABASE_URL"]
    with (
        _database(settings, pin, "working", "working") as (target, db),
        psycopg.connect(dsn, autocommit=True) as root,
    ):
        admin = sql.Identifier(db.info.user)
        for role, flag, undo in (
            (admin, "CREATEDB", "NOCREATEDB"),
            (admin, "CREATEROLE", "NOCREATEROLE"),
            (sql.Identifier("app_provisioner"), "NOCREATEDB", "CREATEDB"),
        ):
            root.execute(sql.SQL("ALTER ROLE {} {}").format(role, sql.SQL(flag)))
            with pytest.raises(PermissionError, match="attributes"):
                target.migrate(db)
            root.execute(sql.SQL("ALTER ROLE {} {}").format(role, sql.SQL(undo)))
        database = sql.Identifier(db.info.dbname)
        root.execute(sql.SQL("GRANT TEMP ON DATABASE {} TO {}").format(database, admin))
        with pytest.raises(PermissionError, match="privileges"):
            target.migrate(db)
        root.execute(
            sql.SQL("REVOKE TEMP ON DATABASE {} FROM {}").format(database, admin)
        )
        other = sql.Identifier("test_" + uuid4().hex)
        root.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(other, admin))
        try:
            with pytest.raises(PermissionError, match="privileges"):
                target.migrate(db)
        finally:
            root.execute(sql.SQL("DROP DATABASE {}").format(other))

        for peer in (db.info.user, root.info.user):
            with (
                psycopg.connect(dsn, dbname=db.info.dbname, user=peer),
                pytest.raises(PermissionError, match="closed"),
            ):
                target.migrate(db)
            assert_reset(db)
        workload = sql.Identifier(expected_logins(settings)["reader"])
        root.execute(
            sql.SQL("GRANT CREATE ON DATABASE {} TO {}").format(database, workload)
        )
        with pytest.raises(PermissionError, match="closed"):
            target.migrate(db)
        root.execute(
            sql.SQL("REVOKE CREATE ON DATABASE {} FROM {}").format(database, workload)
        )
        assert target.migrate(db) == "w001_base"
        assert_reset(db)

        for fail in (True, False):
            with psycopg.connect(
                dsn, dbname=db.info.dbname, user=db.info.user
            ) as selected:
                with (
                    pytest.raises(ValueError, match="Idle"),
                    target._selected(selected, across_transactions=True),
                ):
                    selected.execute("SELECT 1")
                    if fail:
                        raise RuntimeError("interrupted load")
                assert selected.closed


def assert_reset(db: Database) -> None:
    assert db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    with db.transaction():
        assert db.execute("SELECT session_user, current_user").fetchone() == (
            db.info.user,
            db.info.user,
        )


def assert_closed(db: Database, logins: dict[str, str]) -> None:
    assert_reset(db)
    with db.transaction():
        for login in logins.values():
            assert db.execute(
                "SELECT has_database_privilege(%s::name, current_database(), 'CONNECT')",
                (login,),
            ).fetchone() == (False,)


@pytest.mark.postgres
@pytest.mark.parametrize(
    ("tier", "revision"),
    [
        ("working", "w001_base"),
        ("working", "w009_consensus"),
        ("authority", "p001_authority"),
        ("authority", "p002_promotion"),
    ],
)
def test_migration_grants(settings: Path, pin: Path, tier: str, revision: str) -> None:
    history: History = "working" if tier == "working" else "protected"
    original = "w001_base" if tier == "working" else "p001_authority"
    pin.write_text(pin.read_text().replace(original, revision))
    if revision == "w001_base":
        pin.write_text(pin.read_text().replace("cloudsqliamserviceaccount", ""))
    logins = expected_logins(settings)
    with _database(settings, pin, tier, history) as (target, db):
        assert target.migrate(db) == revision
        assert target.migrate(db) == revision
        assert_reset(db)
        with db.transaction():
            assert db.execute(
                "SELECT pg_get_userbyid(relowner) FROM pg_class WHERE relname=%s",
                ("alembic_" + history,),
            ).fetchone() == (plan(settings, pin)["sql"]["roles"][history],)
        with pytest.raises(ValueError, match="authority"):
            target.grant_authority(db)
        assert_closed(db, logins)
        check_access(db, logins, history, revision, set())


def check_access(
    db: Database,
    logins: dict[str, str],
    history: History,
    revision: str,
    allowed: set[str],
) -> None:
    for duty, login in logins.items():
        if duty not in allowed:
            with pytest.raises(
                psycopg.OperationalError, match="permission denied for database"
            ):
                psycopg.connect(
                    os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname, user=login
                ).close()
            continue
        with psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname, user=login
        ) as reader:
            assert verify_revision(reader, history, revision) == revision
            denied = [
                "CREATE TABLE public.extra (id int)",
                "CREATE TEMP TABLE extra (id int)",
                "CREATE SCHEMA extra",
                f"DELETE FROM public.alembic_{history}",
            ]
            if history == "protected":
                if revision == "p003_control_lock":
                    assert reader.execute("""
                        SELECT bool_or(has_function_privilege(p.oid, 'EXECUTE'))
                        FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                        WHERE n.nspname='rehearsal'""").fetchone() == (
                        duty == "accountant",
                    )
                    denied.append("SELECT * FROM rehearsal.active")
                for function, actor in (
                    ("approve_scope", "approver"),
                    ("record_verdict", "reviewer"),
                    ("reserve", "accountant"),
                ):
                    assert reader.execute(
                        "SELECT has_function_privilege(%s::regproc::oid, 'EXECUTE')",
                        ("authority." + function,),
                    ).fetchone() == (duty == actor,)
                denied.extend(
                    ["DELETE FROM authority.scope", "SELECT * FROM authority.principal"]
                )
            else:
                for view in (
                    "snapshot",
                    "relationship",
                    "evidence",
                    "reporting",
                    "lineage",
                    "dependency",
                    "context",
                    "component",
                    "term",
                ):
                    assert reader.execute(
                        "SELECT has_table_privilege(%s, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')",
                        ("serving." + view,),
                    ).fetchone() == (False,)
                    reader.execute(
                        sql.SQL("SELECT * FROM serving.{}").format(sql.Identifier(view))
                    )
                # Exercise the same representative answers as the private restore.
                test_export._queries(reader)
                denied.extend(
                    [
                        "SELECT * FROM projection.snapshot",
                        "SELECT * FROM projection.evidence",
                        "SELECT * FROM projection.reporting",
                    ]
                )
            for role in (
                "app_provisioner",
                "app_working",
                "app_protected",
                "app_serving",
                db.info.user,
            ):
                with (
                    pytest.raises(psycopg.errors.InsufficientPrivilege),
                    reader.transaction(),
                ):
                    reader.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(role)))
            for query in denied:
                with (
                    pytest.raises(psycopg.errors.InsufficientPrivilege),
                    reader.transaction(),
                ):
                    reader.execute(query)


@pytest.mark.postgres
@pytest.mark.parametrize(
    ("tier", "reader"), [("snapshot", "reader"), ("sibling", "sibling_reader")]
)
def test_restore_grants(
    settings: Path,
    pin: Path,
    graph: Database,
    tmp_path: Path,
    tier: str,
    reader: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_export._freeze(graph)
    build_consensus(graph, "example")
    with test_export._closed_database() as source:
        release = export_release(graph, source, tmp_path, "example")
    graph.close()
    logins = expected_logins(settings)
    pin.write_text(
        pin.read_text()
        .replace("s000_base", "s001_projection")
        .replace(f'{tier} = ""', f'{tier} = "{release.manifest_sha256}"')
    )
    with _database(settings, pin, tier, "serving") as (target, db):
        with pytest.raises(ValueError, match="loader"):
            target.migrate(db)
        with db.transaction(), pytest.raises(ValueError, match="Idle"):
            target.restore_and_grant(db, release.directory)
        with psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True) as root:
            roles = (sql.Identifier(logins[reader]), sql.Identifier(logins["producer"]))
            root.execute(sql.SQL("GRANT {} TO {}").format(*roles))
            with pytest.raises(PermissionError, match="membership"):
                target.restore_and_grant(db, release.directory)
            root.execute(sql.SQL("REVOKE {} FROM {}").format(*roles))
            for grantee in (roles[0], sql.Identifier("cloudsqliamserviceaccount")):
                root.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(grantee)
                )
                try:
                    with pytest.raises(PermissionError):
                        target.restore_and_grant(db, release.directory)
                finally:
                    root.execute(
                        sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(
                            grantee
                        )
                    )
        original = pin.read_text()
        for bad in ("", "b" * 64):
            pin.write_text(original.replace(release.manifest_sha256, bad))
            with pytest.raises(ValueError, match="Unapproved"):
                target.restore_and_grant(db, release.directory)
            wrong = replace(target, approved_digest=plan_digest(plan(settings, pin)))
            with pytest.raises(ValueError):
                wrong.restore_and_grant(db, release.directory)
            assert_closed(db, logins)
        pin.write_text(original)
        assert target.restore_and_grant(db, release.directory) == "s001_projection"
        assert_reset(db)
        with db.transaction():
            assert (
                db.execute("""SELECT has_database_privilege('app_serving',current_database(),'CREATE'),
                has_schema_privilege('app_serving','public','CREATE')""").fetchone()
                == (False, False)
            )
        check_access(db, logins, "serving", "s001_projection", {reader})
        with pytest.raises(PermissionError, match="closed"):
            target.restore_and_grant(db, release.directory)

    # An unexpected default grant must leave even a successfully loaded copy closed.
    with _database(settings, pin, tier, "serving") as (target, db):
        with target._selected(db):
            db.execute(
                sql.SQL("ALTER DEFAULT PRIVILEGES GRANT USAGE ON SCHEMAS TO {}").format(
                    sql.Identifier(logins[reader])
                )
            )
        with pytest.raises(PermissionError, match="projection"):
            target.restore_and_grant(db, release.directory)
        assert_closed(db, logins)
        with pytest.raises(PermissionError, match="closed"):
            target.restore_and_grant(db, release.directory)

    restore = export.restore_release

    def corrupt(
        db: Database, path: Path, digest: str, *, _administrator: str
    ) -> export.VerifiedRelease:
        with db.transaction():
            assert db.execute("SELECT session_user, current_user").fetchone() == (
                _administrator,
                "app_serving",
            )
        loaded = restore(db, path, digest, _administrator=_administrator)
        with db.transaction():
            db.execute("UPDATE projection.evidence SET locator='changed'")
        return loaded

    monkeypatch.setattr(export, "restore_release", corrupt)
    with _database(settings, pin, tier, "serving") as (target, db):
        with pytest.raises(ValueError, match="differs"):
            target.restore_and_grant(db, release.directory)
        assert_closed(db, logins)
        check_access(db, logins, "serving", "s001_projection", set())
