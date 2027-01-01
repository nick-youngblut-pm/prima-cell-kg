"""Offline development planning only. No clients, credentials or dispatch."""

import re
import tomllib
from pathlib import Path
from typing import Any

from prima_cell_kg.schema import Target as History
from prima_cell_kg.schema import _history

_READERS = {"snapshot": "reader", "sibling": "sibling_reader"}
_AUTHORITY = ("approver", "accountant", "broker", "reviewer", "producer")
_SERVICES = ("admission", "publication")
# Only an external Slurm cluster needs these. Set all of them or none.
_EXTERNAL = {"worker", "converter"}
_ACCOUNTS = {
    *_AUTHORITY,
    *_SERVICES,
    *_READERS.values(),
    "ingestion",
    "publisher",
    "image_publisher",
    "batch_pull",
    "builder",
}
VIEWS = (
    "snapshot",
    "relationship",
    "evidence",
    "reporting",
    "lineage",
    "dependency",
    "context",
    "term",
    "component",
)
HISTORIES: dict[str, History] = {
    "working": "working",
    "authority": "protected",
    "snapshot": "serving",
    "sibling": "serving",
}
_ROUTES = {"slurm": "cpu_seconds", "batch": "usd_micros", "model": "tokens"}
_NAME = r"[a-z][a-z0-9-]{0,61}[a-z0-9]"
_PROJECT = r"[a-z][a-z0-9-]{4,28}[a-z0-9]"
# The most a final Batch bill may differ from priced usage, 0.05 USD per job.
# The owner approved this for M1 development. The pin sets the value in force.
MAX_BILLING_TOLERANCE_USD_MICROS = 50_000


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
        pin = tomllib.loads(owner_pin.read_text())
        pin.setdefault("allow_postgres_creator", False)
        _fields(
            pin,
            {
                "development_project",
                "development_project_number",
                "batch_billing_tolerance_usd_micros",
                "iam_marker",
                "administrator",
                "allow_postgres_creator",
                "roles",
                "revisions",
                "models",
                "manifest_sha256",
            },
        )
        config = tomllib.loads(settings.read_text())
    except ValueError:
        raise ValueError("Invalid private development configuration") from None
    project = _name(pin["development_project"], _PROJECT)
    project_number = _limit(pin["development_project_number"])
    tolerance = _limit(pin["batch_billing_tolerance_usd_micros"], minimum=0)
    if tolerance > MAX_BILLING_TOLERANCE_USD_MICROS:
        raise ValueError("Batch billing tolerance exceeds the approved maximum")
    if pin["iam_marker"] not in ("", "cloudsqliamserviceaccount"):
        raise ValueError("Unsupported IAM marker")
    allow_creator = pin["allow_postgres_creator"]
    if type(allow_creator) is not bool or (allow_creator and not pin["iam_marker"]):
        raise ValueError("Invalid development creator policy")
    if config.get("environment") != "development" or any(
        _name(value, _PROJECT) != project
        for value in (config.get("project"), effective_project, resource_project)
    ):
        raise ValueError("Development project mismatch")

    names = {
        "region",
        "network",
        "batch_subnetwork",
        "batch_machine_type",
        "instance",
        "staging_bucket",
        "staging_prefix",
        "release_prefix",
        "release_bucket",
        "checkpoint_bucket",
        "registry",
        "image",
        "managed_credential_name",
    }
    bounds = {
        "retention_seconds",
        "managed_credential_version",
        "max_parallel_jobs",
        "max_attempts",
    }
    external = "worker_region" in config
    if external:
        names.add("worker_region")
    _fields(
        config,
        names
        | bounds
        | {"image_sha256", "environment", "project", "accounts", "databases", *_ROUTES},
    )
    for key in names:
        _name(config[key])
    _name(config["image_sha256"], r"[0-9a-f]{64}")
    for key in bounds:
        _limit(config[key])
    if config["retention_seconds"] > 3_155_760_000:
        raise ValueError("Retention exceeds storage limit")
    buckets = ("staging_bucket", "release_bucket", "checkpoint_bucket")
    if len({config[key] for key in buckets}) != len(buckets):
        raise ValueError("Separate buckets required")
    databases = _distinct(
        config["databases"], {"private", *_READERS}, r"[a-z][a-z0-9_]{0,62}"
    )
    if {"postgres", "template0", "template1", "cloudsqladmin"} & set(
        databases.values()
    ):
        raise ValueError("Application databases required")
    duties = _ACCOUNTS | _EXTERNAL if external else _ACCOUNTS
    accounts = _distinct(config["accounts"], duties, _PROJECT)
    histories: set[str] = set(HISTORIES.values())
    administrator = _name(pin["administrator"], _PROJECT)
    roles = _distinct(
        pin["roles"], histories | {"provisioner"}, r"[a-z][a-z0-9_]{0,62}"
    )
    if any(
        role.startswith(("pg_", "cloudsql"))
        or role in {"postgres", "public", "none", "session_user", "current_user"}
        for role in roles.values()
    ):
        raise ValueError("Reserved database role")
    if administrator in accounts.values():
        raise ValueError("Administrator cannot be a workload")
    revisions = _fields(pin["revisions"], histories)
    for history in set(HISTORIES.values()):
        if revisions[history] not in _history(history):
            raise ValueError("Revision not in packaged history")
    models = _fields(pin["models"], {"producer", "reviewer"})
    for model in models.values():
        for value in _fields(model, {"name", "version"}).values():
            _name(value, r"[a-z0-9][a-z0-9._/-]{0,127}")
    if models["producer"]["name"] == models["reviewer"]["name"]:
        raise ValueError("Independent reviewer model required")
    manifests = _fields(pin["manifest_sha256"], set(_READERS))
    for digest in manifests.values():
        if digest != "":
            _name(digest, r"[0-9a-f]{64}")
            if revisions["serving"] == "s000_base":
                raise ValueError("Unsupported projection revision")
    accounts["administrator"] = administrator
    logins = {duty: f"{account}@{project}.iam" for duty, account in accounts.items()}
    if any(len(login) > 63 for login in logins.values()):
        raise ValueError("Database login too long")
    region = config["region"]
    repository = f"{region}-docker.pkg.dev/{project}/{config['registry']}"
    return {
        "environment": "development",
        "project": project,
        "project_number": project_number,
        "project_flag": f"--project={project}",
        "region": region,
        "worker_region": config.get("worker_region"),
        "network": f"projects/{project}/global/networks/{config['network']}",
        "batch": {
            "subnetwork": f"projects/{project}/regions/{region}"
            f"/subnetworks/{config['batch_subnetwork']}",
            "machine_type": config["batch_machine_type"],
            "worker": "batch_pull",
            "billing_tolerance_usd_micros": tolerance,
        },
        "registry": repository,
        "gar": {
            "format": "DOCKER",
            "private": True,
            "image": f"{repository}/{config['image']}@sha256:{config['image_sha256']}",
            "writer": "image_publisher",
            "readers": ["converter", "batch_pull"] if external else ["batch_pull"],
        },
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
            "administrator": logins["administrator"],
            "allow_postgres_creator": allow_creator,
            "roles": roles,
            "iam_marker": pin["iam_marker"],
            "principals": {duty: logins[duty] for duty in _AUTHORITY},
            "services": {duty: logins[duty] for duty in _SERVICES},
            "models": models,
            "restores": {
                tier: {
                    "reader": logins[duty],
                    "manifest_sha256": manifests[tier],
                    "views": VIEWS,
                }
                for tier, duty in _READERS.items()
                if manifests[tier]
            },
        },
        "storage": {
            "uniform_bucket_level_access": True,
            "public_access_prevention": "enforced",
            "staging": {
                "bucket": config["staging_bucket"],
                "object_prefix": config["staging_prefix"] + "/",
                "create": "worker" if external else None,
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
            # The broker is the only client.
            "checkpoint": {
                "bucket": config["checkpoint_bucket"],
                "object_prefix": "checkpoints/",
                "create": "broker",
                "get": ["broker"],
            },
        },
        "max_parallel_jobs": config["max_parallel_jobs"],
        "max_attempts": config["max_attempts"],
        "proposed_routes": _routes(config),
    }
