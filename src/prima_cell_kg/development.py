"""Offline development planning only. No clients, credentials or dispatch."""

import re
import tomllib
from pathlib import Path
from typing import Any

from psycopg import sql

from prima_cell_kg.schema import Target as History
from prima_cell_kg.schema import _history

# Application access after bootstrapping empty databases. The independent
# authority owner grants narrower entry points through the protected migration.
_CONNECTIONS = {
    "working": ("ingestion", "publisher"),
    "authority": ("approver", "accountant", "reviewer"),
    "snapshot": ("reader",),
    "sibling": ("sibling_reader",),
}
_ACCOUNTS = {duty for duties in _CONNECTIONS.values() for duty in duties} | {
    "producer",
    "worker",
    "builder",
}
HISTORIES: dict[str, History] = {
    "working": "working",
    "authority": "protected",
    "snapshot": "serving",
    "sibling": "serving",
}
_ROUTES = {"slurm": "cpu_seconds", "batch": "usd_micros", "model": "tokens"}
_NAME = r"[a-z][a-z0-9-]{0,61}[a-z0-9]"
_PROJECT = r"[a-z][a-z0-9-]{4,28}[a-z0-9]"


def _fields(value: object, fields: set[str]) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError("Missing or unexpected development settings")
    return value


def _name(value: object, pattern: str = _NAME) -> str:
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise ValueError("Invalid or missing development identifier")
    return value


def _distinct(value: object, fields: set[str], pattern: str) -> dict[str, str]:
    table = _fields(value, fields)
    result = {k: _name(v, pattern) for k, v in table.items()}
    if len(set(result.values())) != len(result):
        raise ValueError("Reused development identifier")
    return result


def _limit(value: object, *, minimum: int = 1, bits: int = 63) -> int:
    if type(value) is not int or not minimum <= value < 2**bits:
        raise ValueError("Invalid development bound")
    return value


def _routes(settings: dict[str, Any]) -> dict[str, dict[str, str | int]]:
    limits: dict[str, dict[str, str | int]] = {}
    for channel, unit in _ROUTES.items():
        fields = {unit, "source_id", "max_age_seconds"}
        if channel == "slurm":
            fields.add("gpu_seconds")
        row = _fields(settings[channel], fields)
        limits[channel] = {
            "unit": unit,
            "ceiling": _limit(row[unit]),
            "gpu_seconds_ceiling": _limit(row.get("gpu_seconds", 0), minimum=0),
            "source_id": _name(row["source_id"]),
            "max_age_seconds": _limit(row["max_age_seconds"], bits=31),
        }
    return limits


def _grants(tier: str, database: str, logins: dict[str, str]) -> str:
    """Bootstrap as owner in one transaction on a fresh, closed database."""
    db = sql.Identifier(database)
    statements: list[sql.Composable] = [
        sql.SQL(
            "DO $$ BEGIN IF current_database() <> {} THEN RAISE EXCEPTION 'wrong database'; END IF; END $$"
        ).format(sql.Literal(database)),
    ]
    for duty in _CONNECTIONS[tier]:
        login = sql.Identifier(logins[duty])
        statements.extend(
            [
                sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(db, login),
                sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(login),
                sql.SQL("GRANT SELECT ON public.{} TO {}").format(
                    sql.Identifier(f"alembic_{HISTORIES[tier]}"), login
                ),
            ]
        )
        if tier in ("snapshot", "sibling"):
            statements.extend(
                [
                    sql.SQL("GRANT USAGE ON SCHEMA sdk TO {}").format(login),
                    sql.SQL("GRANT SELECT ON sdk.projection TO {}").format(login),
                ]
            )
        elif duty == "ingestion":
            statements.extend(
                [
                    sql.SQL("GRANT USAGE ON SCHEMA staging TO {}").format(login),
                    sql.SQL("GRANT INSERT ON staging.candidate TO {}").format(login),
                ]
            )
        elif duty == "publisher":
            statements.extend(
                [
                    sql.SQL("GRANT USAGE ON SCHEMA publication TO {}").format(login),
                    sql.SQL(
                        "REVOKE EXECUTE ON FUNCTION publication.promote(text) FROM PUBLIC"
                    ),
                    sql.SQL(
                        "GRANT EXECUTE ON FUNCTION publication.promote(text) TO {}"
                    ).format(login),
                ]
            )
    return sql.SQL(";\n").join(statements).as_string() + ";"


def development_plan(
    settings: Path, *, owner_pin: Path, effective_project: str, resource_project: str
) -> dict[str, Any]:
    """Compare explicit targets to a separately administered development pin.

    The trusted caller fixes the pin path and obtains effective client and
    resource projects independently. Never accept these from the workload.
    """
    if owner_pin.samefile(settings):
        raise ValueError("Independent owner pin required")
    try:
        pin = _fields(
            tomllib.loads(owner_pin.read_text()),
            {"development_project", "administrators", "revisions"},
        )
        config = tomllib.loads(settings.read_text())
    except ValueError:
        raise ValueError("Invalid private development configuration") from None
    project = _name(pin["development_project"], _PROJECT)
    if config.get("environment") != "development" or any(
        _name(value, _PROJECT) != project
        for value in (config.get("project"), effective_project, resource_project)
    ):
        raise ValueError("Development project mismatch")

    names = {
        "region",
        "worker_region",
        "network",
        "instance",
        "staging_bucket",
        "staging_prefix",
        "release_prefix",
        "release_bucket",
        "registry",
        "managed_credential_name",
    }
    bounds = {
        "retention_seconds",
        "managed_credential_version",
        "max_parallel_jobs",
        "max_attempts",
    }
    _fields(
        config,
        names | bounds | {"environment", "project", "accounts", "databases", *_ROUTES},
    )
    for key in names:
        _name(config[key])
    for key in bounds:
        _limit(config[key])
    if config["retention_seconds"] > 3_155_760_000:
        raise ValueError("Retention exceeds storage limit")
    if config["staging_bucket"] == config["release_bucket"]:
        raise ValueError("Separate buckets required")
    databases = _distinct(
        config["databases"], set(_CONNECTIONS), r"[a-z][a-z0-9_]{0,62}"
    )
    if {"postgres", "template0", "template1", "cloudsqladmin"} & set(
        databases.values()
    ):
        raise ValueError("Application databases required")
    accounts = _distinct(config["accounts"], _ACCOUNTS, _PROJECT)
    histories: set[str] = set(HISTORIES.values())
    admins = _distinct(pin["administrators"], histories | {"provisioner"}, _PROJECT)
    if set(accounts.values()) & set(admins.values()):
        raise ValueError("Administrator cannot be a workload")
    revisions = _fields(pin["revisions"], histories)
    for history in set(HISTORIES.values()):
        if revisions[history] not in _history(history):
            raise ValueError("Revision not in packaged history")
    accounts.update(admins)
    logins = {duty: f"{account}@{project}.iam" for duty, account in accounts.items()}
    if any(len(login) > 63 for login in logins.values()):
        raise ValueError("Database login too long")
    region = config["region"]
    return {
        "environment": "development",
        "project": project,
        "project_flag": f"--project={project}",
        "region": region,
        "worker_region": config["worker_region"],
        "network": f"projects/{project}/global/networks/{config['network']}",
        "registry": f"{region}-docker.pkg.dev/{project}/{config['registry']}",
        "managed_credential": {
            "project": project,
            "name": config["managed_credential_name"],
            "consumer": "ingestion",
            "version": config["managed_credential_version"],
        },
        "service_accounts": {
            key: f"{login}.gserviceaccount.com" for key, login in logins.items()
        },
        "sql": {
            "connection_name": f"{project}:{region}:{config['instance']}",
            "database_version": "POSTGRES_16",
            "cloudsql.iam_authentication": "on",
            "public_ip": False,
            "ssl_mode": "ENCRYPTED_ONLY",
            "connector": {"ip_type": "PRIVATE", "enable_iam_auth": True},
            "databases": databases,
            "revisions": revisions,
            "administrators": {duty: logins[duty] for duty in admins},
            "bootstrap": {
                tier: _grants(tier, db, logins) for tier, db in databases.items()
            },
        },
        "storage": {
            "uniform_bucket_level_access": True,
            "public_access_prevention": "enforced",
            "staging": {
                "bucket": config["staging_bucket"],
                "object_prefix": config["staging_prefix"] + "/",
                "create": "worker",
                "get": ["ingestion", "publisher"],
            },
            "release": {
                "bucket": config["release_bucket"],
                "object_prefix": config["release_prefix"] + "/",
                "create": "publisher",
                "get": ["builder"],
                "if_generation_match": 0,
                "retention_seconds": config["retention_seconds"],
                "retention_lock": "pending separate approval",
            },
        },
        "max_parallel_jobs": config["max_parallel_jobs"],
        "max_attempts": config["max_attempts"],
        "proposed_routes": _routes(config),
    }
