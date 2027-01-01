"""Private configuration contract using only synthetic inputs."""

import os
import tomllib
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg import export
from prima_cell_kg.checkpoint import Run
from prima_cell_kg.checkpoint_storage import Journal
from prima_cell_kg.consensus import build_consensus
from prima_cell_kg.development import development_plan
from prima_cell_kg.export import export_release
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.provision import (
    Target,
    VerifiedPostgres,
    _membership,
    marker_objects,
    plan_digest,
)
from prima_cell_kg.schema import Database, verify_revision
from prima_cell_kg.schema import Target as History
from tests import test_export
from tests.test_checkpoint_storage import Bucket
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
    text = text.replace("project_number = 0", "project_number = 42")
    path.write_text(text)
    return path


def plan(settings: Path, pin: Path) -> dict[str, Any]:
    return development_plan(
        settings, owner_pin=pin, effective_project=PROJECT, resource_project=PROJECT
    )


def expected_logins(settings: Path) -> dict[str, str]:
    accounts = tomllib.loads(settings.read_text())["accounts"]
    return {duty: f"{account}@{PROJECT}.iam" for duty, account in accounts.items()}


def opt_in(pin: Path) -> None:
    pin.write_text(
        pin.read_text().replace(
            "allow_postgres_creator = false", "allow_postgres_creator = true"
        )
    )


def test_creator_opt_in(settings: Path, pin: Path) -> None:
    original = pin.read_text()
    strict = plan(settings, pin)
    assert strict["sql"]["allow_postgres_creator"] is False
    pin.write_text(original.replace("allow_postgres_creator = false", ""))
    assert plan(settings, pin) == strict
    pin.write_text(original)
    opt_in(pin)
    enabled = plan(settings, pin)
    assert enabled["sql"]["allow_postgres_creator"] is True
    assert plan_digest(enabled) != plan_digest(strict)
    for invalid in ('"true"', "1", '"postgres"'):
        pin.write_text(original.replace("= false", f"= {invalid}"))
        with pytest.raises(ValueError):
            plan(settings, pin)
    pin.write_text(original.replace("cloudsqliamserviceaccount", ""))
    opt_in(pin)
    with pytest.raises(ValueError):
        plan(settings, pin)
    pin.write_text(original)
    settings.write_text("allow_postgres_creator = true\n" + settings.read_text())
    with pytest.raises(ValueError):
        plan(settings, pin)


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
    assert result["project_number"] == 42
    assert result["batch"] == {
        "subnetwork": f"projects/{PROJECT}/regions/test-region"
        "/subnetworks/test-batch-subnetwork",
        "machine_type": "test-batch-machine-type",
        "worker": "batch_pull",
        "billing_tolerance_usd_micros": 0,
    }
    # Only the identity that can read the registry may run the Batch job.
    for duty, account in result["service_accounts"].items():

        def propose(worker: str = account) -> str:
            return plan_probe(
                result,
                owner_project=PROJECT,
                worker=worker,
                approved_reference=image.reference,
                container=image,
                maximum_usd_micros=1,
            ).worker

        if duty == "batch_pull":
            assert propose() == account
        else:
            with pytest.raises(ValueError, match="registry reader"):
                propose()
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
        for duty in ("reviewer", "approver", "producer", "accountant", "broker")
    }
    assert database["connection_name"] == f"{PROJECT}:test-region:test-instance"
    assert database["connector"] == {"ip_type": "PRIVATE", "enable_iam_auth": True}
    assert database["cloudsql.iam_authentication"] == "on"
    assert database["ssl_mode"] == "ENCRYPTED_ONLY"
    assert not database["public_ip"]
    assert result["storage"] == {
        "uniform_bucket_level_access": True,
        "public_access_prevention": "enforced",
        "dev": {
            "bucket": "test-dev-bucket",
            "build_source": {
                "object_prefix": "build-source/",
                "get": ["image_publisher"],
            },
            "checkpoint": {
                "object_prefix": "checkpoints/",
                "create": "broker",
                "get": ["broker"],
            },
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


def test_external_cluster_is_optional(settings: Path, pin: Path) -> None:
    text = settings.read_text()
    lines = text.splitlines()
    names = ("worker_region = ", "worker = ", "converter = ")
    kept = [line for line in lines if not line.startswith(names)]
    assert len(lines) - len(kept) == len(names)
    settings.write_text("\n".join(kept))
    result = plan(settings, pin)
    assert not {"worker", "converter"} & result["service_accounts"].keys()
    assert result["worker_region"] is None
    assert result["gar"]["readers"] == ["batch_pull"]
    # Leaving out only some of them is a mistake, not a smaller plan.
    for name in names:
        settings.write_text(
            "\n".join(line for line in lines if not line.startswith(name))
        )
        with pytest.raises(ValueError):
            plan(settings, pin)


def test_object_scope(settings: Path, pin: Path) -> None:
    storage = plan(settings, pin)["storage"]
    prefix = storage["release"]["object_prefix"]
    assert "test-release-prefix/file".startswith(prefix)
    assert not "test-release-prefix-other/file".startswith(prefix)
    assert not "other/file".startswith(prefix)
    # The image publisher must not reach the checkpoints in the same bucket.
    source, checkpoint = (
        storage["dev"][key]["object_prefix"] for key in ("build_source", "checkpoint")
    )
    assert not source.startswith(checkpoint) and not checkpoint.startswith(source)
    journal = Journal(Bucket(), cast(Run, SimpleNamespace(run_id="run")))
    assert journal.name.startswith(checkpoint)


def test_billing_tolerance_comes_only_from_the_owner(settings: Path, pin: Path) -> None:
    field = "batch_billing_tolerance_usd_micros"
    original = pin.read_text()
    assert f"{field} = 0 " in original
    pin.write_text(original.replace(f"{field} = 0 ", f"{field} = 50000 "))
    assert plan(settings, pin)["batch"]["billing_tolerance_usd_micros"] == 50_000
    for line in (f"{field} = 50001 ", f"{field} = -1 ", f"{field} = true ", "# "):
        pin.write_text(original.replace(f"{field} = 0 ", line))
        with pytest.raises(ValueError):
            plan(settings, pin)
    # The workload settings cannot supply it, with or without the pin.
    settings.write_text(f"{field} = 50000\n" + settings.read_text())
    for text in (original, original.replace(f"{field} = 0 ", "# ")):
        pin.write_text(text)
        with pytest.raises(ValueError, match="development"):
            plan(settings, pin)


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
        ('"test-release-bucket"', '"test-dev-bucket"'),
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
        ('"test-dev-bucket"', '"../other"'),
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


# Statement and undo for the managed group, as observed on Cloud SQL.
PROVIDER: tuple[tuple[str, str | None], ...] = (
    (
        "CREATE ROLE cloudsqlsuperuser LOGIN CREATEDB CREATEROLE",
        "DROP ROLE cloudsqlsuperuser",
    ),
    ("CREATE ROLE cloudsqlagent LOGIN", "DROP ROLE cloudsqlagent"),
    ("CREATE ROLE cloudsqlimportexport LOGIN", "DROP ROLE cloudsqlimportexport"),
    ("CREATE ROLE cloudsqllogical", "DROP ROLE cloudsqllogical"),
    ("CREATE ROLE postgres LOGIN CREATEROLE CREATEDB", "DROP ROLE postgres"),
    (
        "GRANT cloudsqlsuperuser TO cloudsqlagent, cloudsqlimportexport, cloudsqllogical, postgres",
        None,
    ),
    ("GRANT pg_monitor, pg_signal_backend TO cloudsqlsuperuser", None),
    ("GRANT pg_checkpoint TO cloudsqlsuperuser WITH ADMIN OPTION", None),
)


def provider_database(root: Database, cleanup: ExitStack, dsn: str) -> Database:
    """Mimic the provider's closed database, which holds one marker-owned table."""
    root.execute("CREATE DATABASE cloudsqladmin")
    cleanup.callback(root.execute, "DROP DATABASE cloudsqladmin WITH (FORCE)")
    root.execute("REVOKE ALL ON DATABASE cloudsqladmin FROM PUBLIC")
    db = cleanup.enter_context(
        psycopg.connect(dsn, dbname="cloudsqladmin", autocommit=True)
    )
    db.execute("CREATE TABLE provider_object (id int)")
    db.execute("ALTER TABLE provider_object OWNER TO cloudsqliamserviceaccount")
    return db


@pytest.mark.postgres
@pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only")
def test_marker_object_exception() -> None:
    """Accept only one relation that the marker owns in the provider's database."""
    marker = "cloudsqliamserviceaccount"
    url = os.environ["TEST_DATABASE_URL"]
    with psycopg.connect(url, autocommit=True) as root, ExitStack() as cleanup:
        root.execute(f"CREATE ROLE {marker} NOLOGIN")
        cleanup.callback(root.execute, f"DROP ROLE {marker}")
        root.execute("CREATE ROLE test_login LOGIN")
        cleanup.callback(root.execute, "DROP ROLE test_login")
        root.execute(f"GRANT {marker} TO test_login")
        _membership(root, "test_login", marker)
        inside = provider_database(root, cleanup, url)
        assert marker_objects(root, marker) == [("cloudsqladmin", 10, "pg_class", "o")]
        _membership(root, "test_login", marker)

        own = f"ALTER TABLE provider_object OWNER TO {marker}"
        disown = "ALTER TABLE provider_object OWNER TO CURRENT_USER"
        for db, drift, restore in (
            # A second object of the accepted kind
            (
                inside,
                f"CREATE TABLE second (id int); ALTER TABLE second OWNER TO {marker}",
                "DROP TABLE second",
            ),
            # One object, but of another kind
            (
                inside,
                f"{disown}; CREATE SCHEMA other AUTHORIZATION {marker}",
                f"DROP SCHEMA other; {own}",
            ),
            # One relation, but a grant instead of ownership
            (
                inside,
                f"{disown}; GRANT SELECT ON provider_object TO {marker}",
                f"REVOKE SELECT ON provider_object FROM {marker}; {own}",
            ),
            # Another database, besides the accepted object and instead of it
            (
                root,
                f"CREATE TABLE stray (id int); ALTER TABLE stray OWNER TO {marker}",
                "DROP TABLE stray",
            ),
            # A right on a shared object
            (
                root,
                f"GRANT CONNECT ON DATABASE cloudsqladmin TO {marker}",
                f"REVOKE CONNECT ON DATABASE cloudsqladmin FROM {marker}",
            ),
            # The database no longer belongs to the bootstrap superuser.
            (
                root,
                "ALTER DATABASE cloudsqladmin OWNER TO test_login",
                "ALTER DATABASE cloudsqladmin OWNER TO CURRENT_USER",
            ),
        ):
            db.execute(drift)
            with pytest.raises(PermissionError, match="marker role object"):
                _membership(root, "test_login", marker)
            db.execute(restore)
            _membership(root, "test_login", marker)

        inside.execute("DROP TABLE provider_object")
        _membership(root, "test_login", marker)
        root.execute("CREATE TABLE stray (id int)")
        cleanup.callback(root.execute, "DROP TABLE stray")
        root.execute(f"ALTER TABLE stray OWNER TO {marker}")
        with pytest.raises(PermissionError, match="marker role object"):
            _membership(root, "test_login", marker)


def _owners(
    root: Database, cleanup: ExitStack, target: Target, config: dict[str, Any]
) -> Target:
    """The CI initdb identity is separate from the synthetic postgres login."""
    creator = root
    if config["allow_postgres_creator"]:
        for query, undo in PROVIDER:
            root.execute(query)
            if undo is not None:
                cleanup.callback(root.execute, undo)
        creator = cleanup.enter_context(
            psycopg.connect(
                os.environ["TEST_DATABASE_URL"], user="postgres", autocommit=True
            )
        )

        assert creator.execute("SHOW createrole_self_grant").fetchone() == ("",)
    for duty, name in config["roles"].items():
        role = sql.Identifier(name)
        creator.execute(
            sql.SQL("CREATE ROLE {} NOLOGIN {}").format(
                role, sql.SQL("CREATEDB" if duty == "provisioner" else "NOCREATEDB")
            )
        )
        cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(role))
        creator.execute(
            sql.SQL("GRANT {} TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE").format(
                role, sql.Identifier(config["administrator"])
            )
        )

    if creator is root:
        return target
    for name in config["roles"].values():
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            creator.execute(sql.SQL("SET ROLE {}").format(sql.Identifier(name)))
    creator.close()

    def oid(name: str) -> int:
        row = root.execute(
            "SELECT oid FROM pg_roles WHERE rolname=%s", (name,)
        ).fetchone()
        assert row and isinstance(row[0], int)
        return row[0]

    evidence = VerifiedPostgres(
        target.connection_name,
        target.approved_digest,
        oid("postgres"),
        root.info.user,
        oid(config["administrator"]),
        {duty: oid(name) for duty, name in config["roles"].items()},
    )
    return replace(target, verified_postgres=evidence)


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
        target = _owners(root, cleanup, target, result["sql"])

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
            creator_target.verify_bootstrap(admin, maintenance=True)
            assert_reset(admin)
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
            creator_target.verify_bootstrap(db, maintenance=False)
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
            if target.verified_postgres:
                root.execute("SET ROLE postgres")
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
            root.execute("SET ROLE NONE")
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
def test_creator_exception_before_creation(
    settings: Path, pin: Path, creator_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Reject drift on either grant before switching roles or creating anything."""
    monkeypatch.setenv("TEST_DATABASE_URL", creator_dsn)
    dsn = creator_dsn
    strict = pin.read_text()
    opt_in(pin)
    enabled = pin.read_text()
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
    account = sql.Identifier(login)
    with psycopg.connect(dsn, autocommit=True) as root, ExitStack() as cleanup:
        root.execute("CREATE ROLE cloudsqliamserviceaccount NOLOGIN")
        cleanup.callback(root.execute, "DROP ROLE cloudsqliamserviceaccount")
        root.execute(sql.SQL("CREATE ROLE {} LOGIN").format(account))
        cleanup.callback(root.execute, sql.SQL("DROP ROLE {}").format(account))
        root.execute(sql.SQL("GRANT cloudsqliamserviceaccount TO {}").format(account))
        target = _owners(root, cleanup, target, config)
        record = target.verified_postgres
        assert record is not None
        root.execute("REVOKE ALL ON DATABASE postgres FROM PUBLIC")
        cleanup.callback(
            root.execute, "GRANT CONNECT,TEMP ON DATABASE postgres TO PUBLIC"
        )
        root.execute(
            sql.SQL("GRANT CONNECT ON DATABASE postgres TO {}").format(account)
        )
        cleanup.callback(
            root.execute,
            sql.SQL("REVOKE CONNECT ON DATABASE postgres FROM {}").format(account),
        )
        db = cleanup.enter_context(psycopg.connect(dsn, user=login, autocommit=True))
        target.verify_bootstrap(db, maintenance=True)

        def refused(attempt: Target = target) -> None:
            snapshot = "SELECT * FROM pg_auth_members ORDER BY oid"
            before = root.execute(snapshot).fetchall()
            with pytest.raises(PermissionError):
                attempt.create_empty(db)
            assert_reset(db)
            assert root.execute(snapshot).fetchall() == before
            assert (
                root.execute(
                    "SELECT FROM pg_database WHERE datname=%s",
                    (config["databases"]["private"],),
                ).fetchone()
                is None
            )

        original_ids = dict(record.role_oids)
        saved = replace(record, role_oids=original_ids)
        original_ids.clear()
        assert saved == record
        for bad in (
            None,
            replace(record, connection_name="other"),
            replace(record, approved_digest="other"),
            replace(record, postgres_oid=10),
            replace(record, bootstrap_name="postgres"),
            replace(record, administrator_oid=record.postgres_oid),
            replace(record, role_oids={}),
            replace(record, role_oids=dict(record.role_oids) | {"extra": 123}),
            replace(
                record,
                role_oids=dict(record.role_oids)
                | {"working": record.role_oids["protected"]},
            ),
        ):
            refused(replace(target, verified_postgres=bad))
        pin.write_text(strict)
        default = replace(target, approved_digest=plan_digest(plan(settings, pin)))
        refused(default)
        refused(replace(default, verified_postgres=None))
        pin.write_text(enabled)

        for drift, restore in (
            (
                "ALTER ROLE cloudsqlsuperuser NOLOGIN",
                "ALTER ROLE cloudsqlsuperuser LOGIN",
            ),
            (
                "ALTER ROLE cloudsqlsuperuser NOCREATEDB",
                "ALTER ROLE cloudsqlsuperuser CREATEDB",
            ),
            (
                "ALTER ROLE cloudsqlsuperuser NOCREATEROLE",
                "ALTER ROLE cloudsqlsuperuser CREATEROLE",
            ),
            (
                "ALTER ROLE cloudsqlsuperuser SUPERUSER",
                "ALTER ROLE cloudsqlsuperuser NOSUPERUSER",
            ),
            (
                "ALTER ROLE cloudsqlsuperuser REPLICATION",
                "ALTER ROLE cloudsqlsuperuser NOREPLICATION",
            ),
            (
                "ALTER ROLE cloudsqlsuperuser BYPASSRLS",
                "ALTER ROLE cloudsqlsuperuser NOBYPASSRLS",
            ),
            (
                "REVOKE pg_monitor FROM cloudsqlsuperuser",
                "GRANT pg_monitor TO cloudsqlsuperuser",
            ),
            (
                "GRANT pg_monitor TO cloudsqlsuperuser WITH ADMIN TRUE",
                "GRANT pg_monitor TO cloudsqlsuperuser WITH ADMIN FALSE",
            ),
            (
                "GRANT cloudsqlsuperuser TO cloudsqlagent WITH ADMIN TRUE",
                "GRANT cloudsqlsuperuser TO cloudsqlagent WITH ADMIN FALSE",
            ),
            (
                "GRANT pg_signal_backend TO cloudsqlsuperuser WITH SET FALSE",
                "GRANT pg_signal_backend TO cloudsqlsuperuser WITH SET TRUE",
            ),
            (
                "GRANT cloudsqlsuperuser TO cloudsqlimportexport WITH INHERIT FALSE",
                "GRANT cloudsqlsuperuser TO cloudsqlimportexport WITH INHERIT TRUE",
            ),
            # The expected row, but from another grantor.
            (
                (
                    "GRANT pg_monitor TO pg_write_all_data WITH ADMIN OPTION;"
                    "REVOKE pg_monitor FROM cloudsqlsuperuser;"
                    "GRANT pg_monitor TO cloudsqlsuperuser GRANTED BY pg_write_all_data"
                ),
                (
                    "REVOKE pg_monitor FROM cloudsqlsuperuser GRANTED BY pg_write_all_data;"
                    "REVOKE pg_monitor FROM pg_write_all_data;"
                    "GRANT pg_monitor TO cloudsqlsuperuser"
                ),
            ),
            (
                "REVOKE cloudsqlsuperuser FROM cloudsqllogical",
                "GRANT cloudsqlsuperuser TO cloudsqllogical",
            ),
            (
                "GRANT cloudsqlsuperuser TO pg_write_all_data",
                "REVOKE cloudsqlsuperuser FROM pg_write_all_data",
            ),
            # What the group's own roles belong to, one step further.
            *(
                (
                    f"GRANT pg_read_all_data TO {role}",
                    f"REVOKE pg_read_all_data FROM {role}",
                )
                for role in ("pg_checkpoint", "pg_monitor", "pg_signal_backend")
            ),
            (
                "REVOKE pg_stat_scan_tables FROM pg_monitor",
                "GRANT pg_stat_scan_tables TO pg_monitor",
            ),
            (
                "GRANT pg_read_all_stats TO pg_monitor WITH ADMIN TRUE",
                "GRANT pg_read_all_stats TO pg_monitor WITH ADMIN FALSE",
            ),
            (
                "GRANT pg_read_all_stats TO pg_monitor WITH SET FALSE",
                "GRANT pg_read_all_stats TO pg_monitor WITH SET TRUE",
            ),
            (
                "GRANT pg_read_all_settings TO pg_monitor WITH INHERIT FALSE",
                "GRANT pg_read_all_settings TO pg_monitor WITH INHERIT TRUE",
            ),
            (
                (
                    "GRANT pg_read_all_stats TO pg_write_all_data WITH ADMIN OPTION;"
                    "REVOKE pg_read_all_stats FROM pg_monitor;"
                    "GRANT pg_read_all_stats TO pg_monitor GRANTED BY pg_write_all_data"
                ),
                (
                    "REVOKE pg_read_all_stats FROM pg_monitor GRANTED BY pg_write_all_data;"
                    "REVOKE pg_read_all_stats FROM pg_write_all_data;"
                    "GRANT pg_read_all_stats TO pg_monitor"
                ),
            ),
            # The group may regrant pg_checkpoint. Its own grants are drift too.
            (
                "SET ROLE cloudsqlsuperuser; GRANT pg_checkpoint TO pg_write_all_data; RESET ROLE",
                "REVOKE pg_checkpoint FROM pg_write_all_data GRANTED BY cloudsqlsuperuser",
            ),
            ("ALTER ROLE postgres NOCREATEROLE", "ALTER ROLE postgres CREATEROLE"),
            ("ALTER ROLE postgres SUPERUSER", "ALTER ROLE postgres NOSUPERUSER"),
            (
                "ALTER ROLE postgres RENAME TO other_creator",
                "ALTER ROLE other_creator RENAME TO postgres",
            ),
            (
                "GRANT app_working TO postgres WITH SET TRUE",
                "GRANT app_working TO postgres WITH SET FALSE",
            ),
            (
                "GRANT app_serving TO postgres WITH INHERIT TRUE",
                "GRANT app_serving TO postgres WITH INHERIT FALSE",
            ),
            (
                "GRANT pg_read_all_data TO postgres",
                "REVOKE pg_read_all_data FROM postgres",
            ),
            (
                "GRANT cloudsqlsuperuser TO postgres WITH ADMIN TRUE",
                "GRANT cloudsqlsuperuser TO postgres WITH ADMIN FALSE",
            ),
            ("GRANT postgres TO {}", "REVOKE postgres FROM {}"),
            (
                "GRANT pg_read_all_data TO cloudsqlsuperuser",
                "REVOKE pg_read_all_data FROM cloudsqlsuperuser",
            ),
            (
                "GRANT cloudsqliamserviceaccount TO {} WITH SET FALSE",
                "GRANT cloudsqliamserviceaccount TO {} WITH SET TRUE",
            ),
            (
                "GRANT cloudsqliamserviceaccount TO {} WITH INHERIT FALSE",
                "GRANT cloudsqliamserviceaccount TO {} WITH INHERIT TRUE",
            ),
            (
                "GRANT cloudsqliamserviceaccount TO {} WITH ADMIN TRUE",
                "GRANT cloudsqliamserviceaccount TO {} WITH ADMIN FALSE",
            ),
        ):
            root.execute(sql.SQL(drift).format(account))
            refused()
            root.execute(sql.SQL(restore).format(account))
            # A later case must fail for its own reason, not a leftover change.
            target.verify_bootstrap(db, maintenance=True)

        # ADMIN lets the creator regrant, including to itself. These are extra
        # memberships under a different grantor, not edits to the bootstrap row.
        root.execute("CREATE ROLE extra_workload LOGIN")
        cleanup.callback(root.execute, "DROP ROLE extra_workload")
        for grant, revoke in (
            (
                "GRANT app_working TO postgres WITH SET TRUE, INHERIT FALSE, ADMIN FALSE",
                "REVOKE app_working FROM postgres",
            ),
            (
                "GRANT app_serving TO extra_workload",
                "REVOKE app_serving FROM extra_workload",
            ),
        ):
            root.execute("SET ROLE postgres")
            root.execute(grant)
            root.execute("SET ROLE NONE")
            refused()
            root.execute("SET ROLE postgres")
            root.execute(revoke)
            root.execute("SET ROLE NONE")
            target.verify_bootstrap(db, maintenance=True)

        # An unauthorized ADMIN capability also makes an unrelated grant possible.
        root.execute("CREATE ROLE extra_group NOLOGIN")
        cleanup.callback(root.execute, "DROP ROLE extra_group")
        for issuer in (account, sql.Identifier("app_working")):
            root.execute(
                sql.SQL("GRANT extra_group TO {} WITH ADMIN TRUE").format(issuer)
            )
            root.execute(sql.SQL("SET ROLE {}").format(issuer))
            root.execute("GRANT extra_group TO extra_workload")
            root.execute("SET ROLE NONE")
            refused()
            root.execute(sql.SQL("REVOKE extra_group FROM {} CASCADE").format(issuer))
            target.verify_bootstrap(db, maintenance=True)

        # Replace just the grantor, keeping the member and all flags identical.
        root.execute("CREATE ROLE marker_manager NOLOGIN")
        cleanup.callback(root.execute, "DROP ROLE marker_manager")
        root.execute(
            "GRANT cloudsqliamserviceaccount TO marker_manager WITH ADMIN TRUE"
        )
        root.execute(
            sql.SQL("REVOKE cloudsqliamserviceaccount FROM {}").format(account)
        )
        root.execute("SET ROLE marker_manager")
        root.execute(sql.SQL("GRANT cloudsqliamserviceaccount TO {}").format(account))
        root.execute("SET ROLE NONE")
        refused()
        root.execute("SET ROLE marker_manager")
        root.execute(
            sql.SQL("REVOKE cloudsqliamserviceaccount FROM {}").format(account)
        )
        root.execute("SET ROLE NONE")
        root.execute(sql.SQL("GRANT cloudsqliamserviceaccount TO {}").format(account))
        target.verify_bootstrap(db, maintenance=True)

        root.execute("SET ROLE postgres")
        root.execute(sql.SQL("REVOKE app_working FROM {}").format(account))
        root.execute("SET ROLE NONE")
        refused()
        root.execute(
            sql.SQL(
                "GRANT app_working TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE"
            ).format(account)
        )
        refused()
        # A valid delegated row depends on creator ADMIN. PostgreSQL rejects
        # its removal before our verifier can observe that isolated mutation.
        root.execute(sql.SQL("REVOKE app_working FROM {}").format(account))
        root.execute("SET ROLE postgres")
        root.execute(
            sql.SQL(
                "GRANT app_working TO {} WITH INHERIT FALSE, SET TRUE, ADMIN FALSE"
            ).format(account)
        )
        root.execute("SET ROLE NONE")
        target.verify_bootstrap(db, maintenance=True)
        with pytest.raises(psycopg.errors.DependentObjectsStillExist):
            root.execute("REVOKE ADMIN OPTION FOR app_working FROM postgres RESTRICT")
        target.verify_bootstrap(db, maintenance=True)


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


PROTECTED_FUNCTIONS = {
    "approver": [
        "authority.allow_route",
        "authority.approve_candidate",
        "authority.approve_scope",
    ],
    "reviewer": ["authority.record_verdict"],
    "accountant": ["authority.settle", "rehearsal.confirm"],
    "broker": ["authority.reserve"],
    "admission": [],
    "publication": ["rehearsal.begin_change", "rehearsal.record"],
}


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
                assert reader.execute("""
                    SELECT n.nspname || '.' || p.proname, has_schema_privilege(n.oid, 'USAGE')
                    FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
                    WHERE n.nspname IN ('authority', 'rehearsal')
                      AND has_function_privilege(p.oid, 'EXECUTE')
                    ORDER BY 1""").fetchall() == [
                    (name, True) for name in PROTECTED_FUNCTIONS[duty]
                ]
                denied.extend(
                    ["SELECT * FROM rehearsal.active", "DELETE FROM authority.scope"]
                )
                if duty in ("admission", "publication"):
                    assert reader.execute(
                        "SELECT login, duty FROM authority.principal WHERE enabled ORDER BY login"
                    ).fetchall() == sorted(
                        (logins[role], "accountant" if role == "broker" else role)
                        for role in (
                            "accountant",
                            "approver",
                            "broker",
                            "producer",
                            "reviewer",
                        )
                    )
                else:
                    assert reader.execute(
                        "SELECT has_any_column_privilege('authority.principal', 'SELECT')"
                    ).fetchone() == (False,)
                    denied.append("SELECT * FROM authority.principal")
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
                *(
                    ["postgres"]
                    if reader.execute(
                        "SELECT 1 FROM pg_roles WHERE rolname='postgres'"
                    ).fetchone()
                    else []
                ),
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
    creator_dsn: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    test_export._freeze(graph)
    build_consensus(graph, "example")
    with test_export._closed_database() as source:
        release = export_release(graph, source, tmp_path, "example")
    graph.close()
    if tier == "sibling":
        monkeypatch.setenv("TEST_DATABASE_URL", creator_dsn)
        opt_in(pin)
    logins = expected_logins(settings)
    pin.write_text(
        pin.read_text()
        .replace("s000_base", export.SERVING)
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
            if target.verified_postgres:
                wrong = replace(
                    wrong,
                    verified_postgres=replace(
                        target.verified_postgres, approved_digest=wrong.approved_digest
                    ),
                )
            with pytest.raises(ValueError):
                wrong.restore_and_grant(db, release.directory)
            assert_closed(db, logins)
        pin.write_text(original)
        assert target.restore_and_grant(db, release.directory) == export.SERVING
        assert_reset(db)
        with db.transaction():
            assert (
                db.execute("""SELECT has_database_privilege('app_serving',current_database(),'CREATE'),
                has_schema_privilege('app_serving','public','CREATE')""").fetchone()
                == (False, False)
            )
        check_access(db, logins, "serving", export.SERVING, {reader})
        with pytest.raises(PermissionError, match="closed"):
            target.restore_and_grant(db, release.directory)

    # A pin for another packaged format never opens this copy.
    pin.write_text(original.replace(export.SERVING, "s001_projection"))
    with _database(settings, pin, tier, "serving") as (target, db):
        with pytest.raises(ValueError, match="pinned serving revision"):
            target.restore_and_grant(db, release.directory)
        assert_closed(db, logins)
    pin.write_text(original)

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
        check_access(db, logins, "serving", export.SERVING, set())
