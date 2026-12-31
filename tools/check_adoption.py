"""Gate a saved import-only plan against independently recorded resource identities."""

import argparse
import hashlib
import json
import os
import re
import signal
import subprocess
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import urlunsplit
from zipfile import BadZipFile, ZipFile

PROVIDER = "registry.terraform.io/hashicorp/google"
SERVICE = "servicenetworking.googleapis.com"
NETWORK = "google_compute_network.private"
SUBNET = "google_compute_subnetwork.clients"
ADDRESS = "google_compute_global_address.allocation"
PEERING = "google_service_networking_connection.sql"
DATABASE = "google_sql_database_instance.development"
REPOSITORY = "google_artifact_registry_repository.images"


class Refusal(ValueError):
    """Only fixed diagnostic categories can leave the private workspace."""


def require(ok: bool, category: str = "plan or inventory") -> None:
    if not ok:
        raise Refusal(category)


def inventory(pins: dict[str, str]) -> dict[str, dict[str, str]]:
    """Construct exact IDs, including provider-specific import and state formats."""
    require(
        set(pins)
        == {
            "project",
            "region",
            "network",
            "subnet",
            "reservation",
            "registry",
            "instance",
            "network_id",
            "subnet_id",
            "reservation_created",
            "registry_created",
            "sql_identity",
        }
    )
    require(
        all(isinstance(x, str) and x.strip() and "/" not in x for x in pins.values())
    )
    project, region = pins["project"], pins["region"]
    root = f"projects/{project}"
    network = f"{root}/global/networks/{pins['network']}"
    url = f"https://www.googleapis.com/compute/v1/{network}"
    return {
        NETWORK: {"id": network, "network_id": pins["network_id"]},
        SUBNET: {
            "id": f"{root}/regions/{region}/subnetworks/{pins['subnet']}",
            "subnetwork_id": pins["subnet_id"],
            "network": url,
        },
        ADDRESS: {
            "id": f"{root}/global/addresses/{pins['reservation']}",
            "creation_timestamp": pins["reservation_created"],
            "network": url,
        },
        PEERING: {"id": f"{network}:{SERVICE}", "network": network, "service": SERVICE},
        DATABASE: {
            "id": pins["instance"],
            "project": project,
            "region": region,
            "service_account_email_address": pins["sql_identity"],
        },
        REPOSITORY: {
            "id": f"{root}/locations/{region}/repositories/{pins['registry']}",
            "create_time": pins["registry_created"],
        },
    }


def check(plan: dict[str, Any], pins: dict[str, str], *, clean: bool) -> None:
    expected = inventory(pins)
    require(plan["terraform_version"] == "1.17.3" and plan["format_version"] == "1.2")
    require(plan["complete"] is True and plan["errored"] is False)
    require(plan["applyable"] is (not clean))
    require(not plan.get("resource_drift"), "resource drift")
    for key in (
        "deferred_changes",
        "action_invocations",
        "output_changes",
    ):
        require(not plan.get(key))
    require(all(c["status"] == "pass" for c in plan["checks"]))
    providers = plan["configuration"]["provider_config"]
    require(
        set(providers) == {"google"}
        and providers["google"]["full_name"] == PROVIDER
        and providers["google"]["version_constraint"] == "8.12.0"
    )
    config = plan["configuration"]["root_module"]
    require(not config.get("module_calls") and not config.get("outputs"))
    snapshots = []
    for root in (
        config,
        plan["prior_state"]["values"]["root_module"],
        plan["planned_values"]["root_module"],
    ):
        require(not root.get("child_modules"))
        records = root["resources"]
        require(
            len(records) == len(expected)
            and {r["address"] for r in records} == set(expected)
        )
        if root is not config:
            snapshots.append({r["address"]: r["values"] for r in records})
        for record in records:
            require(record["mode"] == "managed" and not record.get("provisioners"))
            if root is config:
                require(record["provider_config_key"] == "google")
            else:
                require(record["provider_name"] == PROVIDER)
    pending = set(expected)
    for record in plan["resource_changes"]:
        address = record["address"]
        require(address in pending)
        pending.remove(address)
        require(record["provider_name"] == PROVIDER and record["mode"] == "managed")
        require(
            not any(
                k in record for k in ("previous_address", "deposed", "action_reason")
            )
        )
        change = record["change"]
        require(
            change["actions"] == ["no-op"] and not change["after_unknown"],
            "planned action",
        )
        require(
            change["before"] == change["after"]
            and change.get("before_identity") == change.get("after_identity")
        )
        state = change["after"]
        require(all(s[address] == state for s in snapshots))
        for key, value in expected[address].items():
            require(str(state[key]) == value, "resource identity")
        if address == PEERING:
            require(state["reserved_peering_ranges"] == [pins["reservation"]])
        if address == DATABASE:
            (ip,) = state["settings"][0]["ip_configuration"]
            require(
                ip["private_network"] == expected[NETWORK]["id"]
                and ip["ipv4_enabled"] is False
            )
        if clean:
            require("importing" not in change)
        else:
            target = expected[address]["id"]
            if address == DATABASE:
                target = f"projects/{pins['project']}/instances/{target}"
            require(change["importing"] == {"id": target})
    require(not pending)


def verify_source(saved: Path) -> dict[str, Any]:
    # The archive layout is specific to the pinned CLI. Reject new layouts.
    source = Path(__file__).resolve().parents[1] / "infrastructure"
    files = {
        f"tfconfig/m-/{name}": name for name in ("main.tf", "versions.tf", "imports.tf")
    }
    files[".terraform.lock.hcl"] = ".terraform.lock.hcl"
    with ZipFile(saved) as archive:
        expected = {
            *files,
            "tfplan",
            "tfstate",
            "tfstate-prev",
            "tfconfig/modules.json",
        }
        require(sorted(archive.namelist()) == sorted(expected), "archive layout")
        for member, name in files.items():
            require(
                archive.read(member)
                == (source / name).read_bytes()
                == Path(name).read_bytes(),
                "reviewed source",
            )
        # Terraform 1.17.3 keeps the backend snapshot metadata here.
        # The tfstate-prev member can have an empty lineage and serial zero.
        return plan_snapshot(archive.read("tfstate"))


def plan_snapshot(data: bytes) -> dict[str, Any]:
    try:
        snapshot = json.loads(data)
    except ValueError:
        raise Refusal("plan state") from None
    if not isinstance(snapshot, dict) or type(snapshot.get("serial")) is not int:
        raise Refusal("plan state")
    return dict(snapshot)


PREFIX = "development/v1"


def verify_backend(
    backend: dict[str, Any],
    custody: dict[str, str],
    pins: dict[str, str],
    *,
    clean: bool,
    env: dict[str, str],
) -> dict[str, Any]:
    """Check a separately authorized bucket and exact state revision before use."""
    require(
        isinstance(custody, dict)
        and set(custody) == {"bucket", "project_number", "created", "generation"}
        and all(isinstance(v, str) and v.strip() for v in custody.values())
        and re.fullmatch(r"[0-9]+", custody["project_number"]) is not None
        and isinstance(backend, dict)
        and isinstance(backend.get("config"), dict),
        "backend",
    )
    bucket = custody["bucket"]
    generation = custody["generation"]
    require(
        re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", bucket) is not None
        and generation.isascii()
        and generation.isdecimal()
        and re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", pins["project"]) is not None
        and backend.get("type") == "gcs"
        and {k: v for k, v in backend["config"].items() if v is not None}
        == {"bucket": bucket, "prefix": PREFIX},
        "backend",
    )

    def read(*args: str, scoped: bool = True) -> dict[str, Any]:
        project = ["--project=" + pins["project"]] if scoped else []
        cmd = ["gcloud", "--quiet", *project, *args]
        try:
            result = json.loads(
                subprocess.check_output(
                    cmd, stderr=subprocess.DEVNULL, env=env, timeout=60
                )
            )
        except (subprocess.SubprocessError, ValueError, OSError):
            raise Refusal("backend metadata") from None
        require(isinstance(result, dict), "backend metadata")
        return dict(result)

    # Limit the private projection to identity and routing properties.
    config = read(
        "config",
        "list",
        "--format=json(core.project,core.account,api_endpoint_overrides,"
        "auth.impersonate_service_account,auth.access_token_file,"
        "auth.credential_file_override,core.universe_domain,auth.disable_credentials)",
        scoped=False,  # --project would hide a different active project.
    )
    core = config.get("core")
    require(
        isinstance(core, dict)
        and core.get("project") == pins["project"]
        and bool(core.get("account"))
        and core.get("universe_domain", "googleapis.com") == "googleapis.com"
        and not config.get("api_endpoint_overrides")
        and not config.get("auth"),
        "client configuration",
    )

    project = read("projects", "describe", pins["project"], "--format=json")
    uri = urlunsplit(("gs", bucket, "", "", ""))
    meta = read("storage", "buckets", "describe", uri, "--raw", "--format=json")

    def nested(data: dict[str, Any], key: str) -> dict[str, Any]:
        value = data.get(key)
        if not isinstance(value, dict):
            raise Refusal("bucket controls")
        return dict(value)

    iam = nested(meta, "iamConfiguration")
    require(
        project.get("projectId") == pins["project"]
        and str(project.get("projectNumber"))
        == custody["project_number"]
        == str(meta.get("projectNumber"))
        and meta.get("name") == bucket
        and meta.get("timeCreated") == custody["created"]
        and meta.get("location") == pins["region"].upper()
        and meta.get("storageClass") == "STANDARD"
        and nested(iam, "uniformBucketLevelAccess").get("enabled") is True
        and iam.get("publicAccessPrevention") == "enforced"
        and nested(meta, "versioning").get("enabled") is True
        and str(nested(meta, "softDeletePolicy").get("retentionDurationSeconds"))
        == "604800"
        and meta.get("locationType") == "region"
        and not meta.get("objectRetention")
        and not meta.get("lifecycle")
        and not meta.get("encryption")
        and not meta.get("retentionPolicy")
        and not meta.get("defaultEventBasedHold"),
        "bucket controls",
    )
    path = f"{uri}/{PREFIX}/default.tfstate"
    info = read("storage", "objects", "describe", path, "--raw", "--format=json")
    require(str(info.get("generation")) == generation, "state generation")
    current = read("storage", "cat", path + "#" + generation)
    expected = inventory(pins) if clean else {}
    records = current.get("resources")
    require(
        current.get("version") == 4
        and isinstance(current.get("lineage"), str)
        and current["lineage"]
        and type(current.get("serial")) is int
        and current.get("outputs") == {}
        and isinstance(records, list)
        and len(records) == len(expected),
        "state presence",
    )
    for record in current["resources"]:
        require(
            isinstance(record, dict)
            and record.get("mode") == "managed"
            and "module" not in record
            and isinstance(record.get("instances"), list)
            and len(record["instances"]) == 1,
            "state identity",
        )
        address = f"{record.get('type')}.{record.get('name')}"
        require(address in expected, "state identity")
        values = expected.pop(address)
        instance = record["instances"][0]
        require(
            isinstance(instance, dict)
            and "deposed" not in instance
            and "index_key" not in instance
            and isinstance(instance.get("attributes"), dict)
            and all(
                k in instance["attributes"] and str(instance["attributes"][k]) == v
                for k, v in values.items()
            ),
            "state identity",
        )
    return current


def run() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("plan", type=Path)
    action = parser.add_mutually_exclusive_group()
    action.add_argument(
        "--clean", action="store_true", help="require a post-import no-op"
    )
    action.add_argument(
        "--adopt",
        metavar="REVIEWED_SHA256",
        help="write only the verified imports to state",
    )
    args = parser.parse_args()
    require(
        not any(
            k.startswith(
                (
                    "TF_CLI_ARGS",
                    "TF_LOG",
                    "CLOUDSDK_API_ENDPOINT_OVERRIDES_",
                    "GOOGLE_BACKEND_",
                    "GOOGLE_CREDENTIALS",
                    "GOOGLE_APPLICATION_CREDENTIALS",
                    "GOOGLE_CLOUD_KEYFILE_JSON",
                    "GCLOUD_KEYFILE_JSON",
                    "GOOGLE_OAUTH_ACCESS_TOKEN",
                    "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
                    "CLOUDSDK_CONFIG",
                    "CLOUDSDK_ACTIVE_CONFIG_NAME",
                    "CLOUDSDK_AUTH_",
                    "CLOUDSDK_CORE_ACCOUNT",
                    "GOOGLE_UNIVERSE_DOMAIN",
                    "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
                    "CLOUDSDK_CORE_UNIVERSE_DOMAIN",
                    "STORAGE_EMULATOR_HOST",
                    "GOOGLE_ENCRYPTION_KEY",
                    "GOOGLE_KMS_ENCRYPTION_KEY",
                )
            )
            or (k.startswith("GOOGLE_") and k.endswith("_CUSTOM_ENDPOINT"))
            for k in os.environ
        ),
        "environment",
    )
    require(
        not any(
            k in os.environ
            for k in (
                "TF_DATA_DIR",
                "TF_WORKSPACE",
                "TF_CLI_CONFIG_FILE",
                "TF_REATTACH_PROVIDERS",
            )
        ),
        "environment",
    )
    workspace = Path(".terraform/environment")
    require(
        not workspace.exists() or workspace.read_text().strip() == "default",
        "workspace",
    )
    env = dict(os.environ, TF_CLI_CONFIG_FILE=os.devnull)
    cwd = Path.cwd()
    for path in (cwd, cwd.parent):
        require(
            not path.is_symlink()
            and path.stat().st_uid == os.getuid()
            and path.stat().st_mode & 0o077 == 0,
            "permissions",
        )
    custody = cwd.parent / "custody.json"
    for path in (
        cwd / "terraform.tfstate",
        cwd / "errored.tfstate",
        cwd.parent / "state" / "development.tfstate",
    ):
        require(not path.is_symlink() and not path.exists(), "local state")
    for path in (
        args.inventory,
        args.plan,
        custody,
        Path(".terraform/terraform.tfstate"),
    ):
        require(
            path.is_file()
            and not path.is_symlink()
            and path.stat().st_uid == os.getuid()
            and path.stat().st_mode & 0o077 == 0,
            "permissions",
        )
    pins = json.loads(args.inventory.read_text())
    inventory(pins)
    backend = json.loads(Path(".terraform/terraform.tfstate").read_text())["backend"]
    payload = args.plan.read_bytes()
    digest = hashlib.sha256(payload).hexdigest()
    with tempfile.TemporaryDirectory(dir=Path.cwd()) as temp:
        saved = Path(temp) / "saved.tfplan"
        saved.write_bytes(payload)
        snapshot = verify_source(saved)
        data = subprocess.check_output(
            ["terraform", "show", "-json", str(saved)],
            stderr=subprocess.DEVNULL,
            env=env,
        )
        check(json.loads(data), pins, clean=args.clean)
        if args.adopt is not None:
            require(digest == args.adopt, "binary digest")
        current = verify_backend(
            backend, json.loads(custody.read_text()), pins, clean=args.clean, env=env
        )
        require(
            current["lineage"] == snapshot.get("lineage")
            and current["serial"] == snapshot.get("serial"),
            "plan state",
        )
        if args.adopt is not None:
            with tempfile.NamedTemporaryFile(
                dir=cwd.parent, prefix="adoption-", suffix=".log", delete=False
            ) as log:
                print(
                    "Starting import. Preserve the private diagnostic",
                    Path(log.name).name,
                    flush=True,
                )
                # Let the foreground child handle SIGINT and flush state itself.
                previous = signal.signal(signal.SIGINT, lambda *_: None)
                try:
                    subprocess.run(
                        [
                            "terraform",
                            "apply",
                            "-input=false",
                            "-lock-timeout=30s",
                            str(saved),
                        ],
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        check=True,
                        env=env,
                    )
                except (OSError, subprocess.CalledProcessError, KeyboardInterrupt):
                    raise SystemExit(
                        "Import interrupted. State may be partial. Follow recovery."
                    ) from None
                finally:
                    signal.signal(signal.SIGINT, previous)
                print("Imported to state", digest)
        else:
            print(
                "Verified clean state" if args.clean else "Verified import plan", digest
            )


if __name__ == "__main__":
    os.umask(0o077)
    try:
        run()
    except Refusal as reason:
        raise SystemExit(f"Refused at check for {reason}.") from None
    except subprocess.CalledProcessError:
        raise SystemExit("Terraform could not inspect the saved plan.") from None
    except (
        AttributeError,
        BadZipFile,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        IndexError,
    ):
        raise SystemExit(
            "Verification or cleanup failed. If import started, reconcile state before proceeding."
        ) from None
