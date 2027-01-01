"""One action per process, recovering from the run ID and private files only."""

import os
import socket
import tempfile
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from threading import Thread
from typing import Any
from uuid import UUID, uuid4

import pytest

from prima_cell_kg.authority import AUTHORITY_REVISION
from prima_cell_kg.checkpoint import (
    Amount,
    Exposure,
    Hold,
    Manifest,
    MemoryAccounting,
)
from prima_cell_kg.checkpoint_storage import Journal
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


def without(text: str, *fields: str) -> str:
    """Delete lines that an example file marks as Slurm only."""
    lines = text.splitlines(keepends=True)
    kept = [line for line in lines if not line.startswith(fields)]
    assert len(lines) - len(kept) == len(fields)
    return "".join(kept)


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

    def configure(
        self,
        run_id: str,
        section: str,
        values: dict[str, object],
        limits: tuple[int, int, int] | None = None,
    ) -> Result:
        """Write a run file, then return the scope that needs approval."""
        caps = limits or LIMITS[section]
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
            "slurm_cpu_seconds": caps[0],
            "batch_usd_micros": caps[1],
            "model_tokens": caps[2],
        }
        text = (CONTAINERS / "run.example.toml").read_text()
        if section == "slurm":
            common["recipe"] = "sha256:" + "c" * 64
            common["squashfs"] = "sha256:" + sha256(SQUASHFS).hexdigest()
        else:
            text = without(text, "recipe = ", "squashfs = ")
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
        .replace("tokens = 10", "tokens = 30")
        .replace("max_parallel_jobs = 10", "max_parallel_jobs = 1")
        .replace("max_age_seconds = 10", "max_age_seconds = 120")
    )
    pin.write_text(
        pin.read_text()
        .replace("p001_authority", AUTHORITY_REVISION)
        .replace("tolerance_usd_micros = 0", "tolerance_usd_micros = 1")
    )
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
                "database_socket": "/example",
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

    broker = (f"test-broker@{PROJECT}.iam.gserviceaccount.com", PROJECT)

    def open_bucket(
        name: str, *, credentials: object, project: str, project_number: int
    ) -> Bucket:
        assert (name, project) == ("test-checkpoint-bucket", PROJECT)
        assert project_number == 42 and credentials == broker
        return bucket

    def jobs(credentials: object) -> Service:
        assert credentials == broker
        return service

    def logs(project: str, credentials: object) -> Service:
        assert (project, credentials) == (PROJECT, broker)
        return service

    clients = live.Clients(
        connect, lambda *identity: identity, open_bucket, cluster, jobs, logs
    )
    return World(root, clients, cluster, service, bucket, now)


# CPU-seconds, USD millionths and tokens per run, below the shared 5000, 1000
# and 30. A run keeps one unit on the route it does not use.
LIMITS = {"slurm": (1800, 1, 10), "batch": (1, 690, 10)}
BATCH: dict[str, object] = {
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
        assert world.execute("compute", "settle", name) == receipt
        apply("compute", receipt)
        assert world.execute("compute", "settle", name) == receipt
    world.execute("compute", "inspect")


def rehearse_batch(world: World, approve: Approve, apply: Apply) -> None:
    """Follow the documented order. One job runs both phases."""
    world.configure("cloud", "batch", dict(BATCH))
    with pytest.raises(Hold):
        world.execute("cloud", "submit", "probe")
    approve("cloud")
    world.execute("cloud", "start")
    world.service.lose_ack = True
    with pytest.raises(Hold, match="unconfirmed"):
        world.execute("cloud", "submit", "probe")
    world.service.lose_ack = False
    assert world.execute("cloud", "inspect")["attempts"][0]["state"] == "pending"
    world.service.finish()
    # The second log line arrives late. A repeated inspection completes the job.
    output = world.service.output
    world.service.output = output[:1]
    with pytest.raises(Hold, match="incomplete job evidence"):
        world.execute("cloud", "inspect")
    world.service.output = output
    (attempt,) = world.execute("cloud", "inspect")["attempts"]
    assert attempt["state"] == "succeeded"
    with pytest.raises(Hold, match="billing"):
        world.execute("cloud", "settle", "probe")
    bill = ["--usage-usd-micros", "315", "--receipt-id", "bill-1"]
    bill += ["--observed-at", str(world.now())]
    with pytest.raises(ValueError, match="accounting mismatch"):
        world.execute("cloud", "settle", "probe", *bill, "--billed-usd-micros", "317")
    receipt = world.execute(
        "cloud", "settle", "probe", *bill, "--billed-usd-micros", "316"
    )
    # One millionth is within the pinned tolerance. The bill is charged.
    assert receipt["units"] == 316
    assert receipt["priced_usage_usd_micros"] == 315
    bill[1] = "316"
    with pytest.raises(Hold, match="differs from the saved receipt"):
        world.execute("cloud", "settle", "probe", *bill, "--billed-usd-micros", "316")
    apply("cloud", receipt)
    final = world.execute("cloud", "inspect")
    balances = {b["route"]: b for b in final["balances"]}
    assert balances["batch"]["charged"]["units"] == 316
    assert balances["batch"]["outstanding"] == 0
    with pytest.raises(Hold):
        world.execute("cloud", "submit", "probe")
    assert world.service.created == 1


def rehearse_problems(world: World, approve: Approve, apply: Apply) -> None:
    """Resolve refused and cancelled jobs on both backends."""
    created = world.service.created
    # The scheduler cancels a job before it starts.
    world.configure("early", "slurm", {"max_seconds": 1000, "max_attempts": 1})
    approve("early")
    world.execute("early", "start")
    world.execute("early", "submit", "write")
    world.cluster.queue.pop("102")
    world.cluster.rows["102"] |= {"State": "CANCELLED", "End": "2020-01-01T00:00:00"}
    with pytest.raises(Hold, match="cancellation evidence"):
        world.execute("early", "inspect")
    receipt = world.execute("early", "settle", "write")
    assert (receipt["units"], receipt["cancelled"]) == (0, True)
    apply("early", receipt)
    (attempt,) = world.execute("early", "inspect")["attempts"]
    assert attempt["state"] == "cancelled"

    # The service refuses the only request.
    world.configure("refused", "batch", dict(BATCH))
    approve("refused")
    world.execute("refused", "start")
    world.service.refuse = True
    with pytest.raises(Hold, match="unconfirmed Batch"):
        world.execute("refused", "submit", "probe")
    world.service.refuse = False
    for action in (("inspect",), ("submit", "probe")):
        with pytest.raises(Hold, match="missing submission or cancellation"):
            world.execute("refused", *action)
    # Only the accountant can say that nothing ran, from the audit log.
    (attempt,) = live_status(world, "refused")["attempts"]
    cancelled = receipt | {
        "attempt": str(UUID(attempt["attempt"])),
        "receipt_id": "refused",
        "observed_at": world.now(),
    }
    apply("refused", cancelled)
    (attempt,) = world.execute("refused", "inspect")["attempts"]
    assert attempt["state"] == "cancelled"
    with pytest.raises(Hold):
        world.execute("refused", "submit", "probe")

    # The owner cancels a job that already ran and cost something.
    world.configure("stopped", "batch", dict(BATCH))
    approve("stopped")
    world.execute("stopped", "start")
    world.execute("stopped", "submit", "probe")
    world.service.finish("CANCELLED")
    (attempt,) = world.execute("stopped", "inspect")["attempts"]
    assert attempt["state"] == "failed"
    bill = ["--usage-usd-micros", "40", "--billed-usd-micros", "40"]
    bill += ["--receipt-id", "bill-2", "--observed-at", str(world.now())]
    receipt = world.execute("stopped", "settle", "probe", *bill)
    assert (receipt["units"], receipt["cancelled"]) == (40, False)
    apply("stopped", receipt)
    world.execute("stopped", "inspect")
    assert world.service.created == created + 1


def live_status(world: World, run_id: str) -> Result:
    """Read the saved checkpoint of a run that is on hold."""
    config = live._load(world.root / "live.toml", live.Config)
    item = live.approved(config, PROJECT, run_id)
    journal = Journal(world.bucket, item.schedule.run(item.file.policy))
    return live.status(journal.read().manifest)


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
                    if receipt["cancelled"]:
                        ledger.cancelled.add(key)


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
    world = build(root, settings, pin, fence.now, lambda *_: nullcontext())
    return Local(world, fence, ledgers)


def remove_cluster(world: World, settings: Path) -> None:
    """Delete everything that the example files mark as Slurm only."""
    path = world.root / "live.toml"
    path.write_text(path.read_text().partition("[slurm]")[0])
    fields = ("worker_region = ", "worker = ", "converter = ")
    text = without(settings.read_text(), *fields)
    assert "cpu_seconds = 5000" in text
    settings.write_text(text.replace("cpu_seconds = 5000", "cpu_seconds = 1"))


def test_documented_order(local: Local, settings: Path) -> None:
    """Batch needs no cluster, conversion or Slurm result."""
    remove_cluster(local.world, settings)
    rehearse_batch(local.world, local.approve, local.apply)
    assert not local.world.cluster.calls


def test_slurm_needs_an_approved_site(local: Local, settings: Path) -> None:
    world = started(local)
    remove_cluster(world, settings)
    for action in (("scope",), ("start",), ("submit", "write"), ("inspect",)):
        with pytest.raises(Hold, match="shared ceiling|no approved Slurm site"):
            world.execute("run", *action)
    settings.write_text(
        settings.read_text().replace("cpu_seconds = 1\n", "cpu_seconds = 5000\n")
    )
    with pytest.raises(Hold, match="no approved Slurm site"):
        world.execute("run", "submit", "write")
    assert not world.cluster.rows


def test_slurm_needs_planned_cluster_accounts(local: Local, settings: Path) -> None:
    """A leftover site section cannot enable Slurm without an approved plan."""
    world = started(local)
    fields = ("worker_region = ", "worker = ", "converter = ")
    settings.write_text(without(settings.read_text(), *fields))
    with pytest.raises(Hold, match="no approved Slurm site"):
        world.execute("run", "scope")
    assert not world.cluster.rows


def test_conversion_record_belongs_to_slurm(local: Local) -> None:
    world = started(local)
    path = world.root / "run.toml"
    text = path.read_text()
    for fields in (("recipe = ",), ("squashfs = ",), ("recipe = ", "squashfs = ")):
        path.write_text(without(text, *fields))
        with pytest.raises(Hold, match="conversion record"):
            world.execute("run", "scope")
    world.configure("cloud", "batch", dict(BATCH))
    path = world.root / "cloud.toml"
    path.write_text(f'recipe = "sha256:{"c" * 64}"\n' + path.read_text())
    with pytest.raises(Hold, match="conversion record"):
        world.execute("cloud", "scope")


def test_slurm_order(local: Local) -> None:
    rehearse_slurm(local.world, local.approve, local.apply)


def test_refused_and_cancelled_jobs(local: Local) -> None:
    rehearse_slurm(local.world, local.approve, local.apply)
    rehearse_problems(local.world, local.approve, local.apply)


def test_refused_batch_reservation_recovers(local: Local) -> None:
    world = local.world
    scope = world.configure("cloud", "batch", dict(BATCH))
    local.approve("cloud")
    world.execute("cloud", "start")
    ledger = local.ledgers[scope["scope_id"]]
    ledger.ceilings["batch"] = Amount(1)
    with pytest.raises(Hold, match="insufficient budget"):
        world.execute("cloud", "submit", "probe")
    assert not ledger.reserved and not live_status(world, "cloud")["attempts"]
    ledger.ceilings["batch"] = Amount(690)
    assert not world.execute("cloud", "inspect")["attempts"]
    world.execute("cloud", "submit", "probe")
    assert world.service.created == 1


def test_run_limits_stay_below_the_shared_ceilings(local: Local) -> None:
    compute = {"max_seconds": 1000, "max_attempts": 1}
    for limits in ((5001, 1, 10), (1800, 1001, 10), (1800, 1, 31)):
        with pytest.raises(Hold, match="shared ceiling"):
            local.world.configure("run", "slurm", dict(compute), limits)


def test_scope_refuses_a_short_kill_grace(local: Local) -> None:
    local.world.cluster.config = "KillWait = 91 sec\nOverTimeLimit = 0 min\n"
    with pytest.raises(Hold, match="kill grace"):
        started(local)


def test_repeated_settle_returns_the_first_output(local: Local) -> None:
    world = started(local)
    world.execute("run", "submit", "write")
    world.cluster.finish(world.root / "attempts", "100")
    first = world.execute("run", "settle", "write")
    local.fence.time += 5
    assert world.execute("run", "settle", "write") == first
    (path,) = world.root.glob("run.*.receipt.json")
    assert path.stat().st_mode & 0o777 == 0o600
    world.cluster.rows["100"] |= {"ElapsedRaw": "30", "CPUTimeRAW": "60"}
    with pytest.raises(Hold, match="differs"):
        world.execute("run", "settle", "write")
    path.write_text("{")
    with pytest.raises(Hold, match="unreadable"):
        world.execute("run", "settle", "write")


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


def test_run_file_cannot_set_the_billing_tolerance(local: Local) -> None:
    world = local.world
    world.configure("cloud", "batch", dict(BATCH))
    path = world.root / "cloud.toml"
    original = path.read_text()
    for prefix in ("", "batch_"):
        line = prefix + "billing_tolerance_usd_micros = 9\n"
        for text in (line + original, original + line):
            path.write_text(text)
            with pytest.raises(Hold, match="invalid private configuration"):
                world.execute("cloud", "scope")


def test_disabled_batch_service_stops_before_reservation(local: Local) -> None:
    world = local.world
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


@pytest.fixture
def proxy(monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    """A short, owner-only directory, because socket paths are limited."""
    for name in list(os.environ):
        if name.startswith("PG"):
            monkeypatch.delenv(name)
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        yield Path(directory)


def test_database_session_uses_only_the_forwarded_socket(proxy: Path) -> None:
    """The real client library sends the planned names to the Unix socket."""
    received = []
    with socket.socket(socket.AF_UNIX) as server:
        server.bind(str(proxy / ".s.PGSQL.5432"))
        server.listen()
        server.settimeout(5)

        def answer() -> None:
            peer, _ = server.accept()
            with peer:
                received.append(peer.recv(4096))

        thread = Thread(target=answer)
        thread.start()
        with pytest.raises(Hold, match="^database unavailable$"):
            live.connect(str(proxy), "private", "test-broker@example-test.iam")
        thread.join()
    (startup,) = received
    assert b"user\0test-broker@example-test.iam\0" in startup
    assert b"database\0private\0" in startup


def test_database_settings_cannot_be_redirected(
    proxy: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("PGHOSTADDR", "PGSERVICE", "PGPASSWORD", "PGOPTIONS"):
        with monkeypatch.context() as changed:
            changed.setenv(name, "x")
            with pytest.raises(Hold, match="PG"):
                live.connect(str(proxy), "private", "broker")
    proxy.chmod(0o750)
    for directory in (str(proxy), "relative", "localhost", str(proxy / "missing")):
        with pytest.raises(Hold, match="socket"):
            live.connect(directory, "private", "broker")


def test_first_phase_cannot_repeat_after_success(local: Local) -> None:
    world = started(local)
    world.execute("run", "submit", "write")
    world.cluster.finish(world.root / "attempts", "100")
    with pytest.raises(Hold, match="duplicate"):
        world.execute("run", "submit", "write")
    assert len(world.cluster.rows) == 1
