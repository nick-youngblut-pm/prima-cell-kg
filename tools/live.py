"""Run one approved development probe, one action per invocation.

A fresh session needs only the run ID and the private configuration. The
protected ledger must already hold the owner's approval for the exact scope.
"""

import argparse
import json
import os
import re
import stat
import sys
import tomllib
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, replace
from hashlib import sha256
from pathlib import Path
from typing import Any, cast
from uuid import UUID

import msgspec
import psycopg

from prima_cell_kg.authority import batch_bound, model_bound
from prima_cell_kg.broker import Fence, JournalStore, LedgerFence
from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Checkpoint,
    Grant,
    Hold,
    Manifest,
    Notes,
    Route,
    Work,
)
from prima_cell_kg.checkpoint_storage import Bucket, Journal
from prima_cell_kg.cloud_storage import impersonate, open_bucket
from prima_cell_kg.development import development_plan
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.unattended import (
    Connection,
    Controls,
    Meter,
    Schedule,
    ScheduledAccounting,
    Task,
)
from tools import batch_handoff, slurm_probe
from tools.batch_handoff import Probe, SlurmResult, plan_probe
from tools.batch_probe import BatchProbe, GoogleJobs, GoogleLogs, Jobs, Logs
from tools.slurm_probe import SlurmProbe


class Config(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    settings: str
    owner_pin: str
    runs: str
    database_socket: str
    writers: tuple[str, ...]
    lease_seconds: int
    slurm: slurm_probe.Site


class Limits(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """What the owner approves for this run alone, within the shared ceilings."""

    slurm_cpu_seconds: int
    slurm_gpu_seconds: int
    batch_usd_micros: int
    model_tokens: int

    def amount(self, route: Route) -> Amount:
        return {
            "slurm": Amount(self.slurm_cpu_seconds, self.slurm_gpu_seconds),
            "batch": Amount(self.batch_usd_micros),
            "model": Amount(self.model_tokens),
        }[route]


class SlurmRun(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    max_seconds: int
    max_attempts: int


class BatchRun(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    slurm_run: str
    slurm_job_id: str
    max_seconds: int
    micros_per_second: int
    fixed_micros: int


class RunFile(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    run_id: str
    objective: str
    inputs: tuple[str, ...]
    revision: str
    policy: str
    session: UUID
    model: str
    main_cap: int
    delegate_caps: tuple[int, ...]
    session_seconds: int
    acceptance_seconds: int
    data_class: str
    recipe: str
    squashfs: str
    limits: Limits
    slurm: SlurmRun | None = None
    batch: BatchRun | None = None


class Window(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    observed_at: int
    enforced_until: int


class Meters(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    """Fresh confirmation from the route owners that their limits still hold."""

    scope_id: str
    routes: dict[str, Window]


def _load[T](path: Path, kind: type[T]) -> T:
    try:
        return msgspec.convert(tomllib.loads(path.read_text()), kind)
    except (msgspec.ValidationError, tomllib.TOMLDecodeError):
        raise Hold("invalid private configuration") from None


@dataclass(frozen=True)
class Clients:
    """External connections. Tests replace all of them."""

    connect: Callable[[str, str, str], Connection]
    identity: Callable[[str, str], Any] = impersonate
    bucket: Callable[..., Bucket] = open_bucket
    run: slurm_probe.Runner = slurm_probe.run
    jobs: Callable[[Any], Jobs] = GoogleJobs
    logs: Callable[[str, Any], Logs] = GoogleLogs


def connect(directory: str, database: str, login: str) -> Connection:
    """Open the broker's session through its proxy's Unix socket.

    The proxy authenticates whoever reaches the socket as the broker, so only
    the current user may enter its directory.
    """
    if any(name.startswith("PG") for name in os.environ):
        raise Hold("unset every PG* variable, they redirect the connection")
    try:
        found = os.lstat(directory)
    except OSError:
        raise Hold("missing database socket directory") from None
    if (
        not directory.startswith("/")
        or not stat.S_ISDIR(found.st_mode)
        or found.st_uid != os.getuid()
        or found.st_mode & 0o077
    ):
        raise Hold("database socket needs an absolute, owner-only directory")
    try:
        return psycopg.connect(
            host=directory,
            port=5432,
            dbname=database,
            user=login,
            connect_timeout=10,
            autocommit=True,
        )
    except psycopg.Error:
        raise Hold("database unavailable") from None


@dataclass(frozen=True)
class Approved:
    """One run rebuilt from private configuration, without any connection."""

    config: Config
    plan: Mapping[str, Any]
    file: RunFile
    schedule: Schedule
    probe: Probe | None

    @property
    def container(self) -> ContainerImage:
        return self.schedule.run(self.file.policy).require_container()


def _controls(plan: Mapping[str, Any], limits: Limits) -> Controls:
    """Bind this run's own limits. The shared ceilings only cap them.

    The scope ID covers the run's limits but not the shared ceilings, so the
    limits of a later run cannot invalidate an earlier checkpoint.
    """
    shared = Controls.from_plan(plan)
    own = []
    for limit in shared.limits:
        amount = limits.amount(limit.route)
        if not amount.fits(Amount(limit.ceiling, limit.gpu_seconds_ceiling)):
            raise Hold("run limit exceeds the shared ceiling")
        own.append(
            replace(limit, ceiling=amount.units, gpu_seconds_ceiling=amount.gpu_seconds)
        )
    return replace(shared, limits=tuple(own))


def approved(config: Config, project: str, run_id: str) -> Approved:
    """Derive the exact scope. Any changed setting changes its identifier."""
    if not re.fullmatch("[a-z0-9][a-z0-9-]{0,62}", run_id):
        raise Hold("invalid run ID")
    plan = development_plan(
        Path(config.settings),
        owner_pin=Path(config.owner_pin),
        effective_project=project,
        resource_project=project,
    )
    file = _load(Path(config.runs) / f"{run_id}.toml", RunFile)
    if file.run_id != run_id or (file.slurm is None) == (file.batch is None):
        raise Hold("invalid run configuration")
    container = ContainerImage(plan["gar"]["image"], file.recipe, file.squashfs)
    controls = _controls(plan, file.limits)
    caps = (file.main_cap, *file.delegate_caps)
    request = json.dumps(["session-v1", run_id, str(file.session), file.model, caps])
    session = Work("session", "model", sha256(request.encode()).hexdigest())
    tasks = [
        Task(
            Grant(session, Amount(*model_bound(*caps)), 1),
            file.data_class,
            file.model,
            file.session_seconds,
        )
    ]
    probe = None
    if file.slurm is not None:
        for phase in ("write", "resume"):
            work = slurm_probe.work(config.slurm, container, phase)
            grant = Grant(work, config.slurm.bound, file.slurm.max_attempts)
            tasks.append(
                Task(grant, file.data_class, "attempts", file.slurm.max_seconds)
            )
    if file.batch is not None:
        batch = file.batch
        cost = batch_bound(
            seconds=batch.max_seconds,
            micros_per_second=batch.micros_per_second,
            fixed_micros=batch.fixed_micros,
            tries=1,
        )
        probe = plan_probe(
            plan,
            owner_project=project,
            worker=plan["service_accounts"][plan["batch"]["worker"]],
            approved_reference=container.reference,
            conversion=container,
            slurm_job_id=batch.slurm_job_id,
            maximum_usd_micros=cost[0],
        )
        work = Work("probe", "batch", probe.request_digest, controls.target)
        grant = Grant(work, Amount(*cost), 1)
        tasks.append(Task(grant, file.data_class, "volume", batch.max_seconds))
    schedule = Schedule(
        run_id=run_id,
        objective=file.objective,
        inputs=file.inputs,
        revision=file.revision,
        image=container.oci_manifest.removeprefix("sha256:"),
        session=file.session,
        acceptance_seconds=file.acceptance_seconds,
        main_cap=file.main_cap,
        delegate_caps=file.delegate_caps,
        tasks=tuple(tasks),
        controls=controls,
        container=container,
    )
    return Approved(config, plan, file, schedule, probe)


def scope(item: Approved, clients: Clients) -> dict[str, Any]:
    """Describe what the owner is asked to approve. Opens no session."""
    if item.file.slurm is not None:
        slurm_probe.check_grace(item.config.slurm, clients.run)
    return {
        "scope_id": item.schedule.scope_id,
        "policy": item.file.policy,
        "routes": [asdict(limit) for limit in item.schedule.controls.limits],
        "tasks": [
            {
                "name": task.grant.work.name,
                "route": task.grant.work.route,
                "maximum": asdict(task.grant.maximum),
                "attempts": task.grant.max_attempts,
                "seconds": task.max_seconds,
            }
            for task in item.schedule.tasks
        ],
    }


def _slurm(item: Approved, clients: Clients, fence: Fence) -> SlurmProbe:
    if item.file.slurm is None:
        raise Hold("not a Slurm run")
    return SlurmProbe(
        item.config.slurm,
        item.container,
        item.file.slurm.max_seconds,
        fence.now,
        clients.run,
    )


def _unspent(item: Approved, earlier: Manifest) -> None:
    """Refuse limits that would approve the first run's budget a second time."""
    shared = {b.route: b for b in Controls.from_plan(item.plan).limits}
    own = {limit.route: limit for limit in item.schedule.controls.limits}
    if {b.route for b in earlier.last_budget} != shared.keys():
        raise Hold("inspect the Slurm run first")
    for balance in earlier.last_budget:
        limit, ceiling = own[balance.route], shared[balance.route]
        total = balance.charged + Amount(limit.ceiling, limit.gpu_seconds_ceiling)
        if not total.fits(Amount(ceiling.ceiling, ceiling.gpu_seconds_ceiling)):
            raise Hold(f"{balance.route} limit includes what the Slurm run spent")


def _slurm_result(
    item: Approved, clients: Clients, bucket: Bucket, fence: Fence
) -> SlurmResult:
    """Load the verified second phase from the finished Slurm run."""
    if item.file.batch is None:
        raise Hold("not a Batch run")
    source = approved(item.config, item.plan["project"], item.file.batch.slurm_run)
    run = source.schedule.run(source.file.policy)
    manifest = Journal(bucket, run).read().manifest
    attempt = _latest(manifest, "resume")
    job_id = attempt.job_id
    if attempt.state != "succeeded" or job_id != item.file.batch.slurm_job_id:
        raise Hold("no verified Slurm result")
    _unspent(item, manifest)
    backend = _slurm(source, clients, fence)
    result = backend.output(attempt.intent, job_id)
    checkpoint = slurm_probe._read(
        backend.directory(attempt.intent.attempt_id) / "probe/checkpoint"
    )
    if (
        result is None
        or checkpoint is None
        or sha256(result).hexdigest() != attempt.output_digest
        or source.container != item.container
    ):
        raise Hold("Slurm result changed")
    return SlurmResult(job_id, source.container, checkpoint, result)


@dataclass(frozen=True)
class Session:
    item: Approved
    journal: Journal
    fence: Fence
    accounting: ScheduledAccounting
    backend: SlurmProbe | BatchProbe

    @property
    def store(self) -> JournalStore:
        return JournalStore(
            self.journal,
            frozenset(self.item.config.writers),
            self.fence,
            self.accounting,
            self.backend,
        )

    @contextmanager
    def lease(self, holder: str) -> Iterator[Checkpoint]:
        """Hold the lease for one action and hand it back afterwards."""
        store = self.store
        ttl = self.item.config.lease_seconds
        current = store.acquire(self.item.file.run_id, holder, ttl)
        try:
            yield current
        finally:
            with suppress(Hold):
                store.release(store.read(current.lease))


@contextmanager
def session(item: Approved, clients: Clients) -> Iterator[Session]:
    plan = item.plan
    credentials = clients.identity(plan["service_accounts"]["broker"], plan["project"])
    bucket = clients.bucket(
        plan["storage"]["checkpoint"]["bucket"],
        credentials=credentials,
        project=plan["project"],
        project_number=plan["project_number"],
    )
    database = plan["sql"]["databases"]["private"]
    login = plan["sql"]["principals"]["broker"]
    with clients.connect(item.config.database_socket, database, login) as db:
        fence = LedgerFence(db, item.file.run_id, database, login)
        fence.now()
        backend: SlurmProbe | BatchProbe
        if item.probe is None or item.file.batch is None:
            backend = _slurm(item, clients, fence)
        else:
            backend = BatchProbe(
                item.probe,
                plan["project_number"],
                item.container,
                item.file.batch.max_seconds,
                _slurm_result(item, clients, bucket, fence),
                clients.jobs(credentials),
                clients.logs(plan["project"], credentials),
            )
        accounting = ScheduledAccounting(
            db,
            item.schedule,
            item.file.policy,
            _meters(item),
            backend if isinstance(backend, BatchProbe) else None,
        )
        yield Session(item, Journal(bucket, accounting.run), fence, accounting, backend)


def _meters(item: Approved) -> tuple[Meter, ...]:
    path = Path(item.config.runs) / f"{item.file.run_id}.meters.toml"
    found = _load(path, Meters)
    limits = {limit.route: limit for limit in item.schedule.controls.limits}
    if found.routes.keys() != limits.keys():
        raise Hold("missing enforcement confirmation")
    return tuple(
        Meter(
            found.scope_id,
            limits[cast(Route, route)],
            window.observed_at,
            window.enforced_until,
        )
        for route, window in found.routes.items()
    )


def _latest(manifest: Manifest, name: str) -> Attempt:
    attempts = [a for a in manifest.attempts if a.intent.work.name == name]
    if not attempts:
        raise Hold("no saved attempt")
    return attempts[-1]


def status(manifest: Manifest) -> dict[str, Any]:
    return {
        "run_id": manifest.run.run_id,
        "attempts": [
            {
                "work": a.intent.work.name,
                "attempt": a.intent.attempt_id.hex,
                "job_id": a.job_id,
                "state": a.state,
                "output_sha256": a.output_digest,
            }
            for a in manifest.attempts
        ],
        "balances": [asdict(b) for b in manifest.last_budget],
    }


def start(live: Session, holder: str) -> dict[str, Any]:
    """Create the checkpoint once, then reserve the model session.

    Run it again after an interruption between the two steps. The ledger
    accepts this session reservation only once.
    """
    store = live.store
    with suppress(Hold):
        store.release(store.create(Notes(), holder, live.item.config.lease_seconds))
    with live.lease(holder) as current:
        live.accounting.start_session(live.fence.now())
        return status(current.manifest)


def submit(live: Session, holder: str, name: str) -> dict[str, Any]:
    """Reconcile, then dispatch one approved task at most once."""
    works = {t.grant.work.name: t.grant.work for t in live.item.schedule.tasks}
    if name not in works or name == "session":
        raise Hold("work outside approved scope")
    store = live.store
    with live.lease(holder) as current:
        current = store.recover(current)
        if isinstance(live.backend, BatchProbe):
            live.backend.ready()
        else:
            live.backend.ready(current.manifest, cast(slurm_probe.Phase, name))
        current = store.renew(current, live.item.config.lease_seconds)
        return status(store.dispatch(current, works[name]).manifest)


def inspect(live: Session, holder: str) -> dict[str, Any]:
    """Reconnect to saved work and refresh the checkpoint. Never submits."""
    with live.lease(holder) as current:
        return status(live.store.recover(current).manifest)


@dataclass(frozen=True)
class Billing:
    """Final priced usage and billing, reconciled by the accountant."""

    usage_usd_micros: int
    billed_usd_micros: int
    receipt_id: str
    observed_at: int


def _first(path: Path, receipt: dict[str, Any]) -> dict[str, Any]:
    """Save the first output and return it on every repeat.

    The ledger holds the scope if a settled attempt gets a second observation
    time. Usage that changed since then needs the accountant, not a new file.
    """
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    with suppress(FileExistsError), open(os.open(path, flags, 0o600), "w") as f:
        f.write(json.dumps(receipt))
    try:
        saved: dict[str, Any] = json.loads(path.read_text())
    except ValueError:
        raise Hold("unreadable saved receipt") from None
    if saved | {"observed_at": receipt["observed_at"]} != receipt:
        raise Hold("usage differs from the saved receipt")
    return saved


def settle(live: Session, name: str, billing: Billing | None) -> dict[str, Any]:
    """Print arguments for the accountant's `authority.settle`. Settles nothing."""
    attempt = _latest(live.journal.read().manifest, name)
    route = attempt.intent.work.route
    limit = next(x for x in live.item.schedule.controls.limits if x.route == route)
    gpu_seconds, cancelled = 0, False
    if isinstance(live.backend, SlurmProbe):
        if billing is not None:
            raise Hold("Slurm usage comes from its own accounting")
        receipt = live.backend.receipt(attempt.intent, attempt.job_id)
        units, gpu_seconds = receipt.cpu_seconds, receipt.gpu_seconds
        cancelled = receipt.cancelled
        receipt_id, observed_at = f"slurm-{receipt.job_id}", live.fence.now()
    else:
        if billing is None:
            raise Hold("missing final Batch billing")
        backend = live.backend
        backend.lookup(attempt.intent, attempt.job_id)
        saved = batch_handoff.recorded(attempt, backend.container)
        final = batch_handoff.inspect(
            backend.probe,
            saved,
            backend.evidence.matches,
            slurm=backend.slurm,
            receipt=batch_handoff.Receipt(
                saved.bind(backend.probe),
                billing.usage_usd_micros,
                billing.billed_usd_micros,
            ),
        )
        units = final.charged_usd_micros
        receipt_id, observed_at = billing.receipt_id, billing.observed_at
    result = {
        "attempt": str(attempt.intent.attempt_id),
        "source_id": limit.source_id,
        "receipt_id": receipt_id,
        "observed_at": observed_at,
        "units": units,
        "gpu_seconds": gpu_seconds,
        "cancelled": cancelled,
    }
    if billing is not None:
        # Show the accountant any difference that the tolerance accepted.
        result["priced_usage_usd_micros"] = billing.usage_usd_micros
    file = f"{live.item.file.run_id}.{attempt.intent.attempt_id.hex}.receipt.json"
    return _first(Path(live.item.config.runs) / file, result)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--project", required=True, help="explicit development project")
    parser.add_argument("--run-id", required=True)
    actions = parser.add_subparsers(dest="action", required=True)
    actions.add_parser("scope", help="print the scope to approve")
    for name in ("start", "submit", "inspect"):
        action = actions.add_parser(name)
        action.add_argument("--holder", default="manual")
        if name == "submit":
            action.add_argument("work", choices=("write", "resume", "probe"))
    action = actions.add_parser("settle", help="print a receipt for the accountant")
    action.add_argument("work", choices=("write", "resume", "probe"))
    for field in ("usage-usd-micros", "billed-usd-micros", "observed-at"):
        action.add_argument(f"--{field}", type=int)
    action.add_argument("--receipt-id")
    return parser


def execute(argv: list[str], clients: Clients) -> dict[str, Any]:
    options = _parser().parse_args(argv)
    config = _load(options.config, Config)
    item = approved(config, options.project, options.run_id)
    if options.action == "scope":
        return scope(item, clients)
    with session(item, clients) as live:
        if options.action == "start":
            return start(live, options.holder)
        if options.action == "submit":
            return submit(live, options.holder, options.work)
        if options.action == "inspect":
            return inspect(live, options.holder)
        final = [getattr(options, name) for name in Billing.__dataclass_fields__]
        if any(value is not None for value in final) and None in final:
            raise Hold("incomplete Batch billing")
        billing = None if None in final else Billing(*final)
        return settle(live, options.work, billing)


def main() -> None:
    try:
        print(json.dumps(execute(sys.argv[1:], Clients(connect)), indent=2))
    except (Hold, ValueError) as error:
        # Reconcile before any further action. Never retry a submission.
        sys.exit(f"Hold: {error}")


if __name__ == "__main__":
    main()
