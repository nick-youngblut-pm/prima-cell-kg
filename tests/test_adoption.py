"""Public synthetic plans only. Never invoke a provider in these tests."""

import copy
import hashlib
import json
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any
from zipfile import ZipFile

import pytest

from tools import check_adoption as gate
from tools.public_check import file_violation

PINS = {
    "project": "example-demo",
    "region": "us-east1",
    "instance": "sample-sql",
    "network": "sample-network",
    "subnet": "sample-subnet",
    "reservation": "sample-address",
    "registry": "sample-images",
    "network_id": "12345",
    "subnet_id": "12346",
    "reservation_created": "2026-01-01T10:00:00Z",
    "registry_created": "2026-01-01T11:00:00Z",
    "sql_identity": "sample@example.invalid",
}


def sample(clean: bool = False) -> dict[str, Any]:
    inventory = gate.inventory(PINS)
    configs, resources, changes = [], [], []
    for address, values in inventory.items():
        state: dict[str, Any] = dict(values)
        target = values["id"]
        if address == gate.PEERING:
            state["reserved_peering_ranges"] = ["sample-address"]
        if address == gate.DATABASE:
            state["settings"] = [
                {
                    "ip_configuration": [
                        {
                            "private_network": inventory[gate.NETWORK]["id"],
                            "ipv4_enabled": False,
                        }
                    ]
                }
            ]
            target = "projects/example-demo/instances/sample-sql"
        base = {"address": address, "mode": "managed"}
        configs.append(dict(base, provider_config_key="google"))
        resources.append(dict(base, provider_name=gate.PROVIDER, values=state))
        change: dict[str, Any] = {
            "actions": ["no-op"],
            "before": copy.deepcopy(state),
            "after": state,
            "after_unknown": {},
        }
        if not clean:
            change["importing"] = {"id": target}
        changes.append(dict(base, provider_name=gate.PROVIDER, change=change))
    root = {"root_module": {"resources": resources}}
    return {
        "terraform_version": "1.17.3",
        "format_version": "1.2",
        "applyable": not clean,
        "complete": True,
        "errored": False,
        "checks": [{"status": "pass"}],
        "configuration": {
            "provider_config": {
                "google": {"full_name": gate.PROVIDER, "version_constraint": "8.12.0"}
            },
            "root_module": {"resources": configs},
        },
        "prior_state": {"values": copy.deepcopy(root)},
        "planned_values": root,
        "resource_changes": changes,
    }


@pytest.mark.parametrize("clean", [True, False])
def test_exact_inventory(clean: bool) -> None:
    plan = sample(clean)
    gate.check(plan, PINS, clean=clean)
    with pytest.raises(ValueError):
        gate.check(plan, PINS, clean=not clean)


@pytest.mark.parametrize(
    "actions",
    [
        ["create"],
        ["update"],
        ["delete"],
        ["forget"],
        ["read"],
        ["delete", "create"],
        ["create", "delete"],
    ],
)
def test_no_mutations(actions: list[str]) -> None:
    plan = sample()
    plan["resource_changes"][1]["change"]["actions"] = actions
    with pytest.raises(gate.Refusal, match="planned action"):
        gate.check(plan, PINS, clean=False)


@pytest.mark.parametrize(
    "address",
    [
        "google_project_iam_policy.shared",
        "google_project_service.api",
        "google_compute_network.shared",
        "google_compute_firewall.extra",
        "google_sql_database_instance.other",
    ],
)
def test_no_extra_resources(address: str) -> None:
    plan = sample()
    extra = copy.deepcopy(plan["resource_changes"][0])
    extra["address"] = address
    plan["resource_changes"].append(extra)
    with pytest.raises(ValueError):
        gate.check(plan, PINS, clean=False)


@pytest.mark.parametrize("field", list(PINS))
def test_pinned_inventory(field: str) -> None:
    with pytest.raises(ValueError):
        gate.check(sample(), dict(PINS, **{field: "different"}), clean=False)


@pytest.mark.parametrize(
    "key",
    ["resource_drift", "deferred_changes", "action_invocations", "output_changes"],
)
def test_no_other_effects(key: str) -> None:
    with pytest.raises(
        gate.Refusal,
        match="resource drift" if key == "resource_drift" else "plan or inventory",
    ):
        gate.check(dict(sample(), **{key: [{}]}), PINS, clean=False)


def test_refuse_indirect_dependency_changes() -> None:
    for resource, field, value in (
        (gate.SUBNET, "network", "shared"),
        (gate.PEERING, "reserved_peering_ranges", ["sample-address", "unrelated"]),
        (
            gate.DATABASE,
            "settings",
            [
                {
                    "ip_configuration": [
                        {"private_network": "shared", "ipv4_enabled": False}
                    ]
                }
            ],
        ),
    ):
        plan = sample()
        entry = next(r for r in plan["resource_changes"] if r["address"] == resource)
        for side in ("before", "after"):
            entry["change"][side][field] = value
        plan["prior_state"]["values"] = copy.deepcopy(plan["planned_values"])
        with pytest.raises(ValueError):
            gate.check(plan, PINS, clean=False)


def test_refuse_incomplete_ambiguous_or_moved_imports() -> None:
    for kind in (
        "missing",
        "duplicate",
        "move",
        "wrong",
        "failed",
        "provisioner",
        "wrong-state",
    ):
        plan = sample()
        rows = plan["resource_changes"]
        if kind == "missing":
            rows.pop()
        elif kind == "duplicate":
            rows[-1] = rows[0]
        elif kind == "move":
            rows[0]["previous_address"] = "renamed"
        elif kind == "wrong":
            rows[0]["change"]["importing"]["id"] = "other"
        elif kind == "failed":
            plan["checks"][0]["status"] = "unknown"
        elif kind == "provisioner":
            plan["configuration"]["root_module"]["resources"][0]["provisioners"] = [{}]
        else:
            plan["prior_state"]["values"]["root_module"]["resources"][0]["values"][
                "id"
            ] = "different"
        with pytest.raises(ValueError):
            gate.check(plan, PINS, clean=False)


CUSTODY = {
    "bucket": "example-state",
    "project_number": "123456789",
    "generation": "234",
    "created": "2026-01-01T10:00:00Z",
}
BACKEND = {
    "type": "gcs",
    "config": {"bucket": "example-state", "prefix": "development/v1"},
}


def cloud_data(clean: bool = False) -> dict[str, Any]:
    resources = []
    if clean:
        for address, values in gate.inventory(PINS).items():
            kind, name = address.split(".")
            resources.append(
                {
                    "type": kind,
                    "name": name,
                    "mode": "managed",
                    "instances": [{"attributes": values}],
                }
            )
    return {
        "config": {
            "core": {"project": "example-demo", "account": "operator@example.invalid"}
        },
        "projects": {"projectId": PINS["project"], "projectNumber": "123456789"},
        "buckets": {
            "name": "example-state",
            "projectNumber": "123456789",
            "timeCreated": CUSTODY["created"],
            "location": "US-EAST1",
            "locationType": "region",
            "storageClass": "STANDARD",
            "iamConfiguration": {
                "uniformBucketLevelAccess": {"enabled": True},
                "publicAccessPrevention": "enforced",
            },
            "versioning": {"enabled": True},
            "softDeletePolicy": {"retentionDurationSeconds": "604800"},
        },
        "objects": {"generation": "234"},
        "cat": {
            "version": 4,
            "lineage": "synthetic",
            "serial": 2,
            "outputs": {},
            "resources": resources,
        },
    }


def mock_reads(monkeypatch: pytest.MonkeyPatch, data: dict[str, Any]) -> None:
    def read(cmd: list[str], **kwargs: Any) -> bytes:
        if cmd[0] == "terraform":
            assert cmd[1] == "show"
            return json.dumps(sample()).encode()
        assert cmd[:2] == ["gcloud", "--quiet"]
        args = cmd[2:]
        if args[:2] != ["config", "list"]:
            assert args.pop(0) == "--project=example-demo"
        assert not any(a.startswith("--project") for a in args)
        part = args[0] if args[0] in ("projects", "config") else args[1]
        if part == "cat":
            assert cmd[-1].endswith("/development/v1/default.tfstate#234")
        return json.dumps(data[part]).encode()

    monkeypatch.setattr(subprocess, "check_output", read)


@pytest.mark.parametrize(
    "field",
    [
        "bucket",
        "prefix",
        "credentials",
        "storage_custom_endpoint",
        "impersonate_service_account",
    ],
)
def test_backend_configuration(field: str) -> None:
    changed = copy.deepcopy(BACKEND)
    config = changed["config"]
    assert isinstance(config, dict)
    config[field] = "elsewhere"
    with pytest.raises(gate.Refusal, match="backend"):
        gate.verify_backend(changed, CUSTODY, PINS, clean=False, env={})


@pytest.mark.parametrize(
    ("section", "key", "value", "reason"),
    [
        (
            "config",
            "auth",
            {"impersonate_service_account": "someone"},
            "client configuration",
        ),
        (
            "config",
            "api_endpoint_overrides",
            {"storage": "other"},
            "client configuration",
        ),
        ("projects", "projectNumber", "000", "bucket controls"),
        ("buckets", "projectNumber", "000", "bucket controls"),
        ("buckets", "timeCreated", "different", "bucket controls"),
        ("buckets", "objectRetention", {"mode": "Enabled"}, "bucket controls"),
        ("buckets", "locationType", "multi-region", "bucket controls"),
        ("buckets", "lifecycle", {"rule": [{}]}, "bucket controls"),
        ("buckets", "encryption", {"defaultKmsKeyName": "other"}, "bucket controls"),
        ("buckets", "versioning", {"enabled": False}, "bucket controls"),
        (
            "buckets",
            "iamConfiguration",
            {"uniformBucketLevelAccess": {"enabled": False}},
            "bucket controls",
        ),
        (
            "buckets",
            "iamConfiguration",
            {
                "uniformBucketLevelAccess": {"enabled": True},
                "publicAccessPrevention": "inherited",
            },
            "bucket controls",
        ),
        (
            "buckets",
            "softDeletePolicy",
            {"retentionDurationSeconds": "0"},
            "bucket controls",
        ),
        ("buckets", "defaultEventBasedHold", True, "bucket controls"),
        ("buckets", "retentionPolicy", {"retentionPeriod": "3600"}, "bucket controls"),
        ("objects", "generation", "233", "state generation"),
        ("cat", "resources", [{}], "state presence"),
    ],
)
def test_storage_drift(
    monkeypatch: pytest.MonkeyPatch, section: str, key: str, value: Any, reason: str
) -> None:
    data = cloud_data()
    data[section][key] = value
    mock_reads(monkeypatch, data)
    with pytest.raises(gate.Refusal, match=reason):
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=False, env={})


@pytest.mark.parametrize("active", ["other-demo", None, "example-demo"])
def test_active_project(monkeypatch: pytest.MonkeyPatch, active: str | None) -> None:
    data = cloud_data()
    mock_reads(monkeypatch, data)
    reads = subprocess.check_output
    calls: list[list[str]] = []

    def read(cmd: list[str], **kwargs: Any) -> bytes:
        calls.append(cmd)
        if "config" not in cmd:
            return bytes(reads(cmd, **kwargs))
        # As gcloud does, report an explicit --project over the active one.
        flags = [a.split("=", 1)[1] for a in cmd if a.startswith("--project=")]
        core = dict(data["config"]["core"], project=flags[0] if flags else active)
        if core["project"] is None:
            del core["project"]
        return json.dumps({"core": core}).encode()

    monkeypatch.setattr(subprocess, "check_output", read)
    if active == PINS["project"]:
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=False, env={})
        assert len(calls) > 1
    else:
        with pytest.raises(gate.Refusal, match="client configuration"):
            gate.verify_backend(BACKEND, CUSTODY, PINS, clean=False, env={})
        assert len(calls) == 1


def test_missing_controls(monkeypatch: pytest.MonkeyPatch) -> None:
    data = cloud_data()
    mock_reads(monkeypatch, data)
    for field in ("versioning", "softDeletePolicy", "iamConfiguration"):
        value = data["buckets"].pop(field)
        with pytest.raises(gate.Refusal, match="bucket controls"):
            gate.verify_backend(BACKEND, CUSTODY, PINS, clean=False, env={})
        data["buckets"][field] = value
    data["buckets"]["versioning"] = None
    mock_reads(monkeypatch, data)
    with pytest.raises(gate.Refusal, match="bucket controls"):
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=False, env={})
    incorrect: list[Any] = [{}, {**CUSTODY, "generation": 123}]
    for invalid in incorrect:
        with pytest.raises(gate.Refusal, match="backend"):
            gate.verify_backend(BACKEND, invalid, PINS, clean=False, env={})


def test_clean_state(monkeypatch: pytest.MonkeyPatch) -> None:
    data = cloud_data(True)
    mock_reads(monkeypatch, data)
    gate.verify_backend(BACKEND, CUSTODY, PINS, clean=True, env={})
    instances = data["cat"]["resources"][0]["instances"]
    instances.append({})
    with pytest.raises(gate.Refusal, match="state identity"):
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=True, env={})
    instances.pop()
    instances[0]["attributes"]["id"] = "wrong"
    with pytest.raises(gate.Refusal, match="state identity"):
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=True, env={})
    data["cat"]["resources"] = []
    with pytest.raises(gate.Refusal, match="state presence"):
        gate.verify_backend(BACKEND, CUSTODY, PINS, clean=True, env={})


@pytest.mark.parametrize(
    "data", [b"invalid", b"[]", b'{"serial":false}', b'{"serial":true}']
)
def test_invalid_snapshot(data: bytes) -> None:
    with pytest.raises(gate.Refusal, match="plan state"):
        gate.plan_snapshot(data)


def test_guard_before_apply(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = tmp_path / "work"
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    work.mkdir(mode=0o700)
    tmp_path.chmod(0o700)
    (work / ".terraform").mkdir()
    backend = BACKEND
    custody = tmp_path / "custody.json"
    custody.write_text(json.dumps(CUSTODY))
    custody.chmod(0o600)
    (work / ".terraform/terraform.tfstate").write_text(json.dumps({"backend": backend}))
    (work / ".terraform/terraform.tfstate").chmod(0o600)
    source = Path(__file__).resolve().parents[1] / "infrastructure"
    binary = tmp_path / "saved"
    pins = tmp_path / "pins"
    pins.write_text(json.dumps(PINS))
    with ZipFile(binary, "w") as archive:
        for name in ("main.tf", "versions.tf", "imports.tf", ".terraform.lock.hcl"):
            data = (source / name).read_bytes()
            (work / name).write_bytes(data)
            archive.writestr(
                name if name.startswith(".") else f"tfconfig/m-/{name}", data
            )
        archive.writestr("tfstate", json.dumps(cloud_data()["cat"]))
        for name in ("tfplan", "tfstate-prev", "tfconfig/modules.json"):
            archive.writestr(name, b"")
    pins.chmod(0o600)
    binary.chmod(0o600)
    monkeypatch.chdir(work)
    calls = []
    initial = signal.getsignal(signal.SIGINT)

    def mock_apply(args: list[str], **kwargs: Any) -> None:
        assert callable(signal.getsignal(signal.SIGINT))
        signal.raise_signal(signal.SIGINT)
        calls.append(Path(args[-1]).read_bytes())

    monkeypatch.setattr(subprocess, "run", mock_apply)
    mock_reads(monkeypatch, cloud_data())
    args = ["checker", str(pins), str(binary), "--adopt", "bad"]
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(gate.Refusal, match="binary digest"):
        gate.run()
    assert not calls
    args[-1] = hashlib.sha256(binary.read_bytes()).hexdigest()
    for variable in (
        "TF_LOG_PROVIDER",
        "TF_LOG_CORE",
        "GOOGLE_COMPUTE_CUSTOM_ENDPOINT",
        "GOOGLE_UNIVERSE_DOMAIN",
        "GOOGLE_CLOUD_UNIVERSE_DOMAIN",
        "CLOUDSDK_CORE_UNIVERSE_DOMAIN",
        "CLOUDSDK_CONFIG",
        "CLOUDSDK_ACTIVE_CONFIG_NAME",
        "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT",
        "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
        "CLOUDSDK_AUTH_ACCESS_TOKEN_FILE",
        "CLOUDSDK_API_ENDPOINT_OVERRIDES_STORAGE",
        "GOOGLE_BACKEND_STORAGE_CUSTOM_ENDPOINT",
        "TF_REATTACH_PROVIDERS",
        "TF_CLI_CONFIG_FILE",
        "TF_CLI_ARGS_apply",
        "TF_WORKSPACE",
    ):
        with monkeypatch.context() as scoped:
            scoped.setenv(variable, "unsafe")
            with pytest.raises(gate.Refusal, match="environment"):
                gate.run()
    selection = work / ".terraform/environment"
    selection.write_text("unapproved")
    with pytest.raises(gate.Refusal, match="workspace"):
        gate.run()
    selection.write_text("default")
    pins.chmod(0o644)
    with pytest.raises(gate.Refusal, match="permissions"):
        gate.run()
    pins.chmod(0o600)
    leftover = work / "errored.tfstate"
    leftover.touch()
    with pytest.raises(gate.Refusal, match="local state"):
        gate.run()
    leftover.unlink()
    for field in ("serial", "lineage"):
        with monkeypatch.context() as scoped:
            wrong = cloud_data()
            wrong["cat"][field] = 42 if field == "serial" else "different"
            mock_reads(scoped, wrong)
            with pytest.raises(gate.Refusal, match="plan state"):
                gate.run()
    current = state / "development.tfstate"
    current.touch()
    with pytest.raises(gate.Refusal, match="local state"):
        gate.run()
    current.unlink()
    config_path = work / ".terraform/terraform.tfstate"
    original = config_path.read_bytes()
    config_path.write_text(
        json.dumps({"backend": {"type": "local", "config": {"path": "elsewhere"}}})
    )
    with pytest.raises(gate.Refusal, match="backend"):
        gate.run()
    config_path.write_bytes(original)
    assert not calls
    with monkeypatch.context() as scoped:

        def interrupted(*args: Any, **kwargs: Any) -> None:
            raise subprocess.CalledProcessError(1, "terraform")

        scoped.setattr(subprocess, "run", interrupted)
        with pytest.raises(SystemExit, match="State may be partial"):
            gate.run()
    assert signal.getsignal(signal.SIGINT) == initial
    gate.run()
    assert signal.getsignal(signal.SIGINT) == initial
    assert calls == [binary.read_bytes()]
    (work / "main.tf").write_text("different")
    with pytest.raises(gate.Refusal, match="reviewed source"):
        gate.run()
    assert len(calls) == 1


def test_public_scan_scope() -> None:
    for path in (
        "example.tf",
        "infrastructure/run.tfvars",
        "infrastructure/plan.tfplan",
        "sample.tfstate",
        "infrastructure/bootstrap/extra.tf",
        "infrastructure/backend.hcl",
    ):
        assert file_violation(path, b"sample") == "file type"
    assert file_violation("infrastructure/main.tf", b"example") is None
    assert file_violation("infrastructure/main.tf", b"ghp_" + b"x" * 36) == "credential"
