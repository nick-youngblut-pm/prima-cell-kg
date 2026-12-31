"""One action per process, recovering from the run ID and private files only."""

from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from prima_cell_kg.authority import AUTHORITY_REVISION
from prima_cell_kg.checkpoint import (
    Amount,
    Exposure,
    Hold,
    Manifest,
    MemoryAccounting,
)
from prima_cell_kg.unattended import Schedule
from tests import test_development
from tests.test_batch_probe import Service
from tests.test_broker import Fence
from tests.test_checkpoint_storage import Bucket
from tests.test_development import PROJECT
from tests.test_slurm_probe import SQUASHFS, Cluster
from tools import live

pin = test_development.pin
settings = test_development.settings

CONTAINERS = Path(__file__).resolve().parents[1] / "containers"
Result = dict[str, Any]


def fill(template: Path, values: dict[str, object]) -> str:
    """Complete an example file, keeping its fields under test."""
    lines = []
    for line in template.read_text().splitlines():
        key = line.partition(" = ")[0]
        if key in values:
            value = values.pop(key)
            text = f'"{value}"' if isinstance(value, str) else str(value)
            line = f"{key} = {text}"
        lines.append(line)
    assert not values
    return "\n".join(lines) + "\n"


@dataclass
class World:
    """Everything outside the processes that run single actions."""

    root: Path
    clients: live.Clients
    cluster: Cluster
    service: Service
    bucket: Bucket
    now: Callable[[], int]
    runs: dict[str, str] = field(default_factory=dict)

    def execute(self, run_id: str, *action: str) -> Result:
        options = ["--config", str(self.root / "live.toml"), "--project", PROJECT]
        return live.execute([*options, "--run-id", run_id, *action], self.clients)

    def configure(self, run_id: str, section: str, values: dict[str, object]) -> Result:
        """Write a run file, then return the scope that needs approval."""
        common: dict[str, object] = {
            "run_id": run_id,
            "objective": "Sum integers",
            "revision": "example",
            "policy": "v1",
            "session": str(uuid4()),
            "model": "example-model",
            "main_cap": 5,
            "delegate_caps": [2, 3],
            "session_seconds": 3600,
            "acceptance_seconds": 60,
            "recipe": "sha256:" + "c" * 64,
            "squashfs": "sha256:" + sha256(SQUASHFS).hexdigest(),
        }
        text = (CONTAINERS / "run.example.toml").read_text()
        text = text.replace('inputs = [""]', f'inputs = ["{"d" * 64}"]')
        head, slurm, batch = text.replace("[slurm]", "[batch]").split("[batch]")
        body = f"[{section}]" + {"slurm": slurm, "batch": batch}[section]
        template = self.root / "template"
        template.write_text(head)
        path = self.root / f"{run_id}.toml"
        path.write_text(fill(template, common))
        template.write_text(body)
        path.write_text(path.read_text() + fill(template, values))
        scope = self.execute(run_id, "scope")
        self.confirm(run_id, scope["scope_id"])
        return scope

    def confirm(self, run_id: str, scope_id: str) -> None:
        now = self.now()
        lines = [f'scope_id = "{scope_id}"']
        for route in ("batch", "model", "slurm"):
            lines += [f"[routes.{route}]", f"observed_at = {now}"]
            lines.append(f"enforced_until = {now + 7200}")
        (self.root / f"{run_id}.meters.toml").write_text("\n".join(lines))


def build(
    root: Path, settings: Path, pin: Path, now: Callable[[], int], connect: Any
) -> World:
    settings.write_text(
        settings.read_text()
        .replace("usd_micros = 10", "usd_micros = 1000")
        .replace("cpu_seconds = 10", "cpu_seconds = 5000")
        .replace("max_parallel_jobs = 10", "max_parallel_jobs = 1")
        .replace("max_age_seconds = 10", "max_age_seconds = 120")
    )
    pin.write_text(pin.read_text().replace("p000_base", AUTHORITY_REVISION))
    squashfs = root / "image.sqsh"
    squashfs.write_bytes(SQUASHFS)
    (root / "attempts").mkdir()
    (root / "live.toml").write_text(
        fill(
            CONTAINERS / "live.example.toml",
            {
                "settings": str(settings),
                "owner_pin": str(pin),
                "runs": str(root),
                "accounting": "service=example",
                "account": "test-account",
                "qos": "test-qos",
                "allocation_cpus": 2,
                "kill_grace_seconds": 150,
                "attempts": str(root / "attempts"),
                "squashfs": str(squashfs),
            },
        )
    )
    cluster, service, bucket = Cluster(), Service(), Bucket()

    def open_bucket(name: str, *, project: str, project_number: int) -> Bucket:
        assert (name, project) == ("test-checkpoint-bucket", PROJECT)
        assert project_number == 42
        return bucket

    clients = live.Clients(
        connect, open_bucket, cluster, lambda _: service, lambda _: service
    )
    return World(root, clients, cluster, service, bucket, now)


BATCH: dict[str, object] = {
    "slurm_run": "compute",
    "slurm_job_id": "101",
    "max_seconds": 330,
    "micros_per_second": 2,
    "fixed_micros": 30,
}
Approve = Callable[[str], None]
Apply = Callable[[str, Result], None]


def rehearse_slurm(world: World, approve: Approve, apply: Apply) -> None:
    """Follow the documented order for both phases."""
    compute = {"max_seconds": 1000, "max_attempts": 1}
    scope = world.configure("compute", "slurm", dict(compute))
    assert [t["maximum"]["units"] for t in scope["tasks"]] == [10, 900, 900]
    approve("compute")
    assert world.execute("compute", "start")["attempts"] == []
    with pytest.raises(Hold):
        world.execute("compute", "start")
    with pytest.raises(Hold, match="first phase"):
        world.execute("compute", "submit", "resume")
    first = world.execute("compute", "submit", "write")["attempts"][0]
    assert (first["job_id"], first["state"]) == ("100", "pending")
    with pytest.raises(Hold):
        world.execute("compute", "submit", "write")
    world.cluster.finish(world.root / "attempts", "100")
    # A lost acknowledgement. The next process knows only the run ID.
    world.cluster.lose_ack = True
    with pytest.raises(Hold, match="unconfirmed"):
        world.execute("compute", "submit", "resume")
    world.cluster.lose_ack = False
    found = world.execute("compute", "inspect", "--holder", "scheduled")
    assert [a["job_id"] for a in found["attempts"]] == ["100", "101"]
    world.cluster.finish(world.root / "attempts", "101")
    done = world.execute("compute", "inspect")["attempts"]
    assert [a["state"] for a in done] == ["succeeded", "succeeded"]
    for name in ("write", "resume"):
        receipt = world.execute("compute", "settle", name)
        assert (receipt["units"], receipt["cancelled"]) == (40, False)
        apply("compute", receipt)
    world.execute("compute", "inspect")


def rehearse_batch(world: World, approve: Approve, apply: Apply) -> None:
    """Continue under a second scope, which names the finished Slurm job."""
    first = world.execute("compute", "scope")
    later = world.configure("cloud", "batch", dict(BATCH))
    assert later["scope_id"] != first["scope_id"]
    with pytest.raises(Hold):
        world.execute("cloud", "submit", "probe")
    approve("cloud")
    world.execute("cloud", "start")
    world.service.lose_ack = True
    with pytest.raises(Hold, match="unconfirmed"):
        world.execute("cloud", "submit", "probe")
    assert world.execute("cloud", "inspect")["attempts"][0]["state"] == "pending"
    world.service.finish()
    world.execute("cloud", "inspect")
    with pytest.raises(Hold, match="billing"):
        world.execute("cloud", "settle", "probe")
    bill = ["--usage-usd-micros", "315", "--receipt-id", "bill-1"]
    bill += ["--observed-at", str(world.now())]
    with pytest.raises(ValueError, match="accounting mismatch"):
        world.execute("cloud", "settle", "probe", *bill, "--billed-usd-micros", "316")
    receipt = world.execute(
        "cloud", "settle", "probe", *bill, "--billed-usd-micros", "315"
    )
    assert receipt["units"] == 315
    apply("cloud", receipt)
    final = world.execute("cloud", "inspect")
    balances = {b["route"]: b for b in final["balances"]}
    assert balances["batch"]["charged"]["units"] == 315
    assert balances["batch"]["outstanding"] == 0
    with pytest.raises(Hold):
        world.execute("cloud", "submit", "probe")
    assert world.service.created == 1 and len(world.cluster.rows) == 2


class Ledger(MemoryAccounting):
    """Protected accounting stand-in that outlives each action."""

    open = False

    def start_session(self, now: int) -> None:
        if self.open:
            raise Hold("session reservation mismatch")
        self.open = True

    def check(self, manifest: Manifest, now: int) -> Exposure:
        if not self.open:
            raise Hold("closed session")
        return super().check(manifest, now)


@dataclass
class Local:
    world: World
    fence: Fence
    ledgers: dict[str, Ledger]

    def approve(self, run_id: str) -> None:
        config = live._load(self.world.root / "live.toml", live.Config)
        schedule = live.approved(config, PROJECT, run_id).schedule
        ceilings = {
            limit.route: Amount(limit.ceiling, limit.gpu_seconds_ceiling)
            for limit in schedule.controls.limits
        }
        self.ledgers[schedule.scope_id] = Ledger(
            schedule.run("v1"),
            self.fence.time + 7200,
            ceilings,
            tuple(t.grant for t in schedule.tasks),
        )

    def apply(self, run_id: str, receipt: Result) -> None:
        for ledger in self.ledgers.values():
            for key in ledger.reserved:
                if str(key) == receipt["attempt"]:
                    ledger.settled[key] = Amount(receipt["units"])


@pytest.fixture
def local(
    tmp_path: Path, settings: Path, pin: Path, monkeypatch: pytest.MonkeyPatch
) -> Local:
    root = tmp_path / "live"
    root.mkdir()
    fence = Fence(1_600_000_000)
    ledgers: dict[str, Ledger] = {}

    def accounting(db: None, schedule: Schedule, *_: object) -> Ledger:
        if schedule.scope_id not in ledgers:
            raise Hold("no approved scope")
        return ledgers[schedule.scope_id]

    monkeypatch.setattr(live, "LedgerFence", lambda *_: fence)
    monkeypatch.setattr(live, "ScheduledAccounting", accounting)
    world = build(root, settings, pin, fence.now, lambda _: nullcontext())
    return Local(world, fence, ledgers)


def test_documented_order(local: Local) -> None:
    rehearse_slurm(local.world, local.approve, local.apply)
    rehearse_batch(local.world, local.approve, local.apply)


def started(local: Local) -> World:
    local.world.configure("run", "slurm", {"max_seconds": 1000, "max_attempts": 1})
    local.approve("run")
    local.world.execute("run", "start")
    return local.world


def test_lease_is_returned_even_after_a_hold(local: Local) -> None:
    world = started(local)
    world.cluster.lose_ack = True
    with pytest.raises(Hold, match="unconfirmed"):
        world.execute("run", "submit", "write")
    (data,) = (content for _, content in world.bucket.objects.values())
    assert f'"expires_at":{local.fence.time}'.encode() in data
    world.execute("run", "inspect")


def test_changed_configuration_leaves_the_approved_scope(local: Local) -> None:
    world = started(local)
    path = world.root / "live.toml"
    path.write_text(path.read_text().replace('"test-qos"', '"other-qos"'))
    with pytest.raises(Hold, match="no approved scope"):
        world.execute("run", "submit", "write")
    assert not world.cluster.rows


def test_batch_needs_the_named_slurm_result(local: Local) -> None:
    world = started(local)
    batch = BATCH | {"slurm_run": "run"}
    world.configure("cloud", "batch", batch)
    local.approve("cloud")
    with pytest.raises(Hold, match="no saved attempt"):
        world.execute("cloud", "start")
    assert not world.service.created


def test_disabled_batch_service_stops_before_reservation(local: Local) -> None:
    world = local.world
    rehearse_slurm(world, local.approve, local.apply)
    world.configure("cloud", "batch", dict(BATCH))
    local.approve("cloud")
    world.execute("cloud", "start")
    world.service.error = Hold("Batch API is not enabled")
    with pytest.raises(Hold, match="not enabled"):
        world.execute("cloud", "submit", "probe")
    assert not any(
        intent.work.route == "batch"
        for ledger in local.ledgers.values()
        for intent, _ in ledger.reserved.values()
    )
    world.service.error = None
    world.execute("cloud", "submit", "probe")


@pytest.mark.parametrize("run_id", ["../run", "", "Run", "other"])
def test_run_id_cannot_leave_the_run_directory(local: Local, run_id: str) -> None:
    started(local)
    with pytest.raises((Hold, FileNotFoundError)):
        local.world.execute(run_id, "scope")


def test_project_must_match_the_owner_pin(local: Local) -> None:
    world = started(local)
    options = ["--config", str(world.root / "live.toml"), "--run-id", "run"]
    with pytest.raises(ValueError, match="project mismatch"):
        live.execute([*options, "--project", "other-project", "inspect"], world.clients)
    with pytest.raises(SystemExit):
        live.execute([*options, "inspect"], world.clients)


def test_static_database_password_is_refused() -> None:
    with pytest.raises(Hold, match="password"):
        live.connect("host=localhost password=" + "x" * 3)


def test_first_phase_cannot_repeat_after_success(local: Local) -> None:
    world = started(local)
    world.execute("run", "submit", "write")
    world.cluster.finish(world.root / "attempts", "100")
    with pytest.raises(Hold, match="duplicate"):
        world.execute("run", "submit", "write")
    assert len(world.cluster.rows) == 1
