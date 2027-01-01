"""Operator commands for the synthetic development deployment.

Each call runs one named action under one duty and leaves a private record.
Nothing here grants approval, infers a target or continues to a next step.
"""

import argparse
import json
import os
import signal
import sys
import tomllib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import msgspec

from prima_cell_kg import drill, duties, export, inventory, reader, release_storage
from prima_cell_kg.cloudsql import Deployment, impersonate
from prima_cell_kg.development import _READERS, HISTORIES, development_plan
from prima_cell_kg.provision import (
    PROVIDER_DATABASE,
    Target,
    VerifiedPostgres,
    plan_digest,
)
from prima_cell_kg.schema import Database

STEPS = (
    "check-maintenance",
    "create",
    "check",
    "prepare",
    "migrate",
    "seal",
    "stage",
    "enroll",
    "grant",
    "restore",
)
_PROVISIONER = {"create", "prepare", "seal"}
_SUMMARY = ("result", "discrepancies", "failures", "untested")
type Record = dict[str, Any]


class Outcome(dict[str, Any]):
    """Results so far. Save them early if a crash must not lose them."""

    save: Callable[[str], None]


class Interrupted(KeyboardInterrupt):
    """A request to stop that still lets cleanup run."""


@contextmanager
def _signals() -> Iterator[None]:
    """Raise on the first SIGHUP or SIGTERM and ignore the rest until exit."""
    stopped = []
    # Under nohup a hangup is already ignored. Leave it so.
    previous = {
        number: signal.getsignal(number)
        for number in (signal.SIGHUP, signal.SIGTERM)
        if signal.getsignal(number) is not signal.SIG_IGN
    }

    def stop(number: int, frame: object) -> None:
        stopped.append(number)
        for each in previous:
            signal.signal(each, signal.SIG_IGN)
        raise Interrupted(signal.Signals(number).name)

    try:
        for number in previous:
            signal.signal(number, stop)
        yield
    finally:
        if not stopped:
            for number, handler in previous.items():
                signal.signal(number, handler)


@contextmanager
def _evidence(
    directory: Path, started: Record, operator: Callable[[], str]
) -> Iterator[Outcome]:
    """Persist the intent and the person before acting.

    A record without a finished or failed line is an unknown outcome.
    """
    root = directory.resolve(strict=True)
    info = root.stat()
    if (
        not root.is_dir()
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
        or any((path / ".git").exists() for path in (root, *root.parents))
    ):
        raise PermissionError("Private evidence directory outside a checkout required")

    path = root / f"{datetime.now(UTC):%Y%m%dT%H%M%S}-{uuid4().hex}.jsonl"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:

        def write(event: str, values: Record) -> None:
            row = {"event": event, "time": datetime.now(UTC).isoformat(), **values}
            stream.write(json.dumps(row, default=str) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

        write("started", started)
        export._sync_directory(root)
        outcome = Outcome()
        outcome.save = lambda event: write(event, outcome)
        try:
            outcome["operator"] = operator()
            outcome.save("identified")
            yield outcome
        except BaseException as error:
            write(
                "failed",
                {**outcome, "error": type(error).__name__, "message": str(error)},
            )
            raise
        write("finished", outcome)


def _provider_refusal(live: Deployment) -> str:
    """Try the provider's own database as the administrator, who must be refused."""
    return drill._refusal(live.session, "administrator", PROVIDER_DATABASE)


def _provision(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    config = live.plan()["sql"]
    step = args.step
    if (step == "restore") != (args.directory is not None):
        raise ValueError("Only restore takes a release directory")
    evidence = None
    if args.creator_record is not None:
        evidence = VerifiedPostgres(**tomllib.loads(args.creator_record.read_text()))
    target = Target(
        live.settings,
        live.owner_pin,
        live.approved_digest,
        live.project,
        live.connection_name.partition(":")[0],
        live.connection_name,
        args.tier,
        evidence,
    )
    maintenance = step in ("check-maintenance", "create")
    database = "postgres" if maintenance else config["databases"][target.physical]
    owner = "provisioner" if step in _PROVISIONER else HISTORIES[args.tier]
    roles = [] if step.startswith("check") else [config["roles"][owner]]
    if step == "restore":
        roles.append(config["roles"]["provisioner"])
    out |= {
        "login": config["administrator"],
        "database": database,
        "effective_roles": roles,
    }
    actions: dict[str, Callable[[Database], object]] = {
        "check-maintenance": lambda db: target.verify_bootstrap(db, maintenance=True),
        "check": lambda db: target.verify_bootstrap(db, maintenance=False),
        "create": target.create_empty,
        "prepare": target.prepare,
        "migrate": target.migrate,
        "seal": target.seal_private,
        "stage": target.stage_working,
        "enroll": target.enroll,
        "grant": target.grant_authority,
        "restore": lambda db: target.restore_and_grant(db, args.directory),
    }
    with live.session("administrator", database, autocommit=step == "create") as db:
        if maintenance:
            out["provider_database"] = refusal = _provider_refusal(live)
            if refusal != "denied":
                raise PermissionError("The provider database must refuse us")
        out["result"] = actions[step](db) or "completed"
    return True


def _inventory(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    plan = live.plan()
    config = plan["sql"]
    workloads = [
        account.removesuffix(".gserviceaccount.com")
        for duty, account in plan["service_accounts"].items()
        if duty != "administrator"
    ]
    with live.session("administrator", "postgres") as db:
        seen = inventory.observe(db, config, workloads)
    out["observed"] = asdict(seen)
    out["discrepancies"] = inventory.discrepancies(seen, config, workloads)
    out["provider_database"] = refusal = _provider_refusal(live)
    if refusal != "denied":
        out["discrepancies"].append(
            f"Database {PROVIDER_DATABASE}: expected administrator denied, found {refusal}"
        )
    return not out["discrepancies"]


@contextmanager
def _private(live: Deployment, duty: str, out: Record) -> Iterator[Database]:
    plan = live.plan()
    out["duty"] = duty
    out["login"] = plan["sql"]["principals"][duty]
    with live.session(duty, plan["sql"]["databases"]["private"]) as db:
        yield db


def _approve_scope(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    with _private(live, "approver", out) as db:
        duties.approve_scope(db, args.scope, args.policy, args.expires_at)
    return True


def _allow_route(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    with _private(live, "approver", out) as db:
        duties.allow_route(
            db,
            live.plan()["proposed_routes"],
            args.scope,
            args.route,
            ceiling=args.ceiling,
            gpu_seconds=args.gpu_seconds,
            source_id=args.source_id,
            max_age_seconds=args.max_age_seconds,
        )
    return True


def _approve_candidate(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    with _private(live, "approver", out) as db:
        duties.approve_candidate(db, args.scope, args.candidate)
    return True


def _reserve(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    with _private(live, "broker", out) as db:
        new = duties.reserve(
            db,
            args.scope,
            args.policy,
            args.attempt,
            args.route,
            args.request_digest,
            args.units,
            args.gpu_seconds,
        )
    out["result"] = "reserved" if new else "replay"
    return new


def _settle(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    receipt = duties.read_receipt(args.receipt.read_bytes(), args.receipt_sha256)
    out["receipt"] = msgspec.to_builtins(receipt)
    with _private(live, "accountant", out) as db:
        out["result"] = duties.settle(db, receipt)
    return out["result"] in ("settled", "replay")


def _drill(live: Deployment, args: argparse.Namespace, out: Outcome) -> bool:
    def announce(scope: str) -> None:
        out["scope"] = scope
        out.save("approving")

    report = drill.Report(announce)
    try:
        with _signals():
            drill.run(
                lambda duty, database: live.session(duty, database, autocommit=True),
                live.plan(),
                args.target,
                report,
            )
    finally:
        # Keep what was seen before an error or interruption.
        out |= {
            "untested": report.untested,
            "scope": report.scope,
            "checks": [asdict(check) for check in report.checks],
            "failures": [asdict(c) for c in report.checks if not c.passed],
        }
    return not out["failures"]


def _read(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    plan = live.plan()
    pin = reader.Snapshot(args.snapshot, args.release, args.audience)
    database = plan["sql"]["databases"][args.tier]
    with live.session(_READERS[args.tier], database) as db:
        answers = [
            {**asdict(result), "lineage": [asdict(x) for x in items]}
            for result in reader.lookup(db, pin, args.source, args.scope)
            for items in [reader.lineage(db, pin, result)]
        ]
    text = json.dumps(answers, default=str, indent=1)
    out |= {"results": len(answers), "sha256": sha256(text.encode()).hexdigest()}
    print(text)
    return True


def _bucket(live: Deployment, plan: dict[str, Any], duty: str) -> Any:
    return release_storage.open_bucket(
        impersonate(plan["service_accounts"][duty], live.project),
        project=live.project,
        name=plan["storage"]["release"]["bucket"],
    )


def _archive(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    plan = live.plan()
    scope = plan["storage"]["release"]
    release = release_storage.sealed(args.directory, args.manifest_sha256)
    if release.release_id != drill.SYNTHETIC_RELEASE:
        raise ValueError("Only the synthetic release may be archived")
    builder = _bucket(live, plan, "builder")
    target = {
        "bucket": scope["bucket"],
        "prefix": scope["object_prefix"],
        "release_id": release.release_id,
    }
    release_storage.check_unused(builder, **target)
    out["uploaded"] = []

    def verify(item: release_storage.ObjectPin) -> str:
        out["uploaded"].append(asdict(item))
        return release_storage.verify_object(builder, item, **target)

    # Reserve the pins file first. A failure leaves the uploads in the record.
    fd = os.open(args.pins, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as stream:
            pin = release_storage.archive(
                _bucket(live, plan, "publisher"),
                release,
                bucket=scope["bucket"],
                prefix=scope["object_prefix"],
                verify=verify,
            )
            stream.write(msgspec.json.encode(pin))
            stream.flush()
            os.fsync(stream.fileno())
    except BaseException:
        args.pins.unlink()
        raise
    return True


def _fetch(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    plan = live.plan()
    scope = plan["storage"]["release"]
    pin = release_storage.read_pins(args.pins.read_bytes())
    if pin.release_id != drill.SYNTHETIC_RELEASE:
        raise ValueError("Only the synthetic release may be fetched")
    out["directory"] = release_storage.fetch(
        _bucket(live, plan, "builder"),
        pin,
        args.output,
        bucket=scope["bucket"],
        prefix=scope["object_prefix"],
        manifest_sha256=args.manifest_sha256,
    )
    return True


def _storage_denials(live: Deployment, args: argparse.Namespace, out: Record) -> bool:
    plan = live.plan()
    item = release_storage.read_pins(args.pins.read_bytes()).objects[-1]
    if item.bucket != plan["storage"]["release"]["bucket"]:
        raise ValueError("Unapproved release bucket")
    # A successful builder read shows that the pinned object exists.
    release_storage._read(_bucket(live, plan, "builder"), item)
    out["checks"] = {
        duty: release_storage.read_denied(_bucket(live, plan, duty), item)
        for duty in sorted(plan["service_accounts"].keys() - {"builder"})
    }
    return set(out["checks"].values()) == {"denied"}


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m prima_cell_kg.live")
    parser.add_argument("--settings", type=Path, required=True)
    parser.add_argument("--owner-pin", type=Path, required=True)
    parser.add_argument("--project", required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("plan", help="print the plan and its digest offline")

    def add(name: str, run: Callable[..., bool]) -> argparse.ArgumentParser:
        command = commands.add_parser(name)
        command.add_argument("--approved-digest", required=True)
        command.add_argument("--instance", required=True, metavar="CONNECTION_NAME")
        command.add_argument("--evidence", type=Path, required=True)
        command.set_defaults(run=run)
        return command

    def options(command: argparse.ArgumentParser, kind: Any, *names: str) -> None:
        for name in names:
            command.add_argument("--" + name, type=kind, required=True)

    add("inventory", _inventory)
    command = add("provision", _provision)
    command.add_argument("step", choices=STEPS)
    command.add_argument("--tier", choices=tuple(HISTORIES), required=True)
    command.add_argument("--creator-record", type=Path)
    command.add_argument("--directory", type=Path)
    command = add("approve-scope", _approve_scope)
    options(command, str, "scope", "policy")
    options(command, datetime.fromisoformat, "expires-at")
    command = add("allow-route", _allow_route)
    options(command, str, "scope", "source-id")
    options(command, int, "ceiling", "gpu-seconds", "max-age-seconds")
    command.add_argument("--route", choices=("slurm", "batch", "model"), required=True)
    options(add("approve-candidate", _approve_candidate), str, "scope", "candidate")
    command = add("reserve", _reserve)
    options(command, str, "scope", "policy", "route", "request-digest")
    options(command, int, "units", "gpu-seconds")
    options(command, UUID, "attempt")
    command = add("settle", _settle)
    options(command, Path, "receipt")
    options(command, str, "receipt-sha256")
    add("drill", _drill).add_argument("target", choices=drill.TARGETS)
    command = add("read", _read)
    command.add_argument("--tier", choices=tuple(_READERS), required=True)
    options(command, str, "snapshot", "release", "audience", "source", "scope")
    command = add("archive", _archive)
    options(command, Path, "directory", "pins")
    options(command, str, "manifest-sha256")
    command = add("fetch", _fetch)
    options(command, Path, "pins", "output")
    options(command, str, "manifest-sha256")
    options(add("storage-denials", _storage_denials), Path, "pins")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Return zero only when the action committed and every check passed."""
    args = _parser().parse_args(argv)
    if args.command == "plan":
        plan = development_plan(
            args.settings,
            owner_pin=args.owner_pin,
            effective_project=args.project,
            resource_project=args.project,
        )
        print(json.dumps({"plan": plan, "sha256": plan_digest(plan)}, indent=1))
        return 0
    live = Deployment(
        args.settings,
        args.owner_pin,
        args.approved_digest,
        args.project,
        args.instance,
    )
    started = {key: value for key, value in vars(args).items() if key != "run"}
    try:
        with _evidence(args.evidence, started, live.operator) as out:
            passed: bool = args.run(live, args, out)
            out["passed"] = passed
    except Exception as error:  # noqa: BLE001 - keep provider diagnostics private
        print(f"Held: {type(error).__name__}. Check the record.", file=sys.stderr)
        return 2
    summary = {k: out[k] for k in _SUMMARY if k in out}
    print(json.dumps({"passed": passed, **summary}), file=sys.stderr)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
