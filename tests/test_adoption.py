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
    with pytest.raises(ValueError):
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
    with pytest.raises(ValueError):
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


def test_guard_before_apply(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    work = tmp_path / "work"
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    work.mkdir(mode=0o700)
    tmp_path.chmod(0o700)
    (work / ".terraform").mkdir()
    backend = {"type": "local", "config": {"path": str(state / "development.tfstate")}}
    (work / ".terraform/terraform.tfstate").write_text(json.dumps({"backend": backend}))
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
        for name in ("tfplan", "tfstate", "tfstate-prev", "tfconfig/modules.json"):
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
    monkeypatch.setattr(
        subprocess, "check_output", lambda *a, **kw: json.dumps(sample())
    )
    args = ["checker", str(pins), str(binary), "--adopt", "bad"]
    monkeypatch.setattr(sys, "argv", args)
    with pytest.raises(ValueError):
        gate.run()
    assert not calls
    args[-1] = hashlib.sha256(binary.read_bytes()).hexdigest()
    for variable in (
        "TF_REATTACH_PROVIDERS",
        "TF_CLI_CONFIG_FILE",
        "TF_CLI_ARGS_apply",
        "TF_WORKSPACE",
    ):
        with monkeypatch.context() as scoped:
            scoped.setenv(variable, "unsafe")
            with pytest.raises(ValueError):
                gate.run()
    selection = work / ".terraform/environment"
    selection.write_text("unapproved")
    with pytest.raises(ValueError):
        gate.run()
    selection.write_text("default")
    pins.chmod(0o644)
    with pytest.raises(ValueError):
        gate.run()
    pins.chmod(0o600)
    current = state / "development.tfstate"
    current.touch()
    with pytest.raises(ValueError):
        gate.run()
    current.unlink()
    config_path = work / ".terraform/terraform.tfstate"
    original = config_path.read_bytes()
    config_path.write_text(
        json.dumps({"backend": {"type": "local", "config": {"path": "elsewhere"}}})
    )
    with pytest.raises(ValueError):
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
    with pytest.raises(ValueError):
        gate.run()
    assert len(calls) == 1


def test_public_scan_scope() -> None:
    for path in (
        "example.tf",
        "infrastructure/run.tfvars",
        "infrastructure/plan.tfplan",
        "sample.tfstate",
        "infrastructure/backend.hcl",
    ):
        assert file_violation(path, b"sample") == "file type"
    assert file_violation("infrastructure/main.tf", b"example") is None
    assert file_violation("infrastructure/main.tf", b"ghp_" + b"x" * 36) == "credential"
