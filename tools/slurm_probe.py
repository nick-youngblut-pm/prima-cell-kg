"""Submit and inspect the two-phase Slurm probe with fixed argument vectors.

The first phase writes a checkpoint and the second completes it from a verified
copy. The unique job name carries the attempt token, because accounting does
not keep comments on every cluster.
"""

import json
import os
import re
import shlex
import subprocess
import time
import tomllib
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path
from typing import Literal, Protocol
from uuid import UUID

from containers.provenance import digest
from prima_cell_kg.authority import slurm_bound
from prima_cell_kg.checkpoint import (
    Amount,
    Hold,
    Intent,
    Manifest,
    Observation,
    State,
    Work,
)
from prima_cell_kg.images import ContainerImage
from tools.batch_handoff import _CHECKPOINT, _RESULT

TEMPLATE = Path(__file__).resolve().parents[1] / "containers" / "slurm.toml"
WALL_SECONDS = 300
# Jobs have ended up to half a minute later than the scheduler settings allow.
MARGIN_SECONDS = 60
COMMAND_SECONDS = 60
Phase = Literal["write", "resume"]
OUTPUT: dict[str, bytes] = {"write": _CHECKPOINT, "resume": _RESULT}

_FIELDS = (
    "JobIDRaw",
    "JobName",
    "State",
    "ExitCode",
    "Account",
    "QOS",
    "ReqCPUS",
    "AllocCPUS",
    "ElapsedRaw",
    "CPUTimeRAW",
    "TimelimitRaw",
    "Restarts",
    "AllocTRES",
    "End",
)
_ACTIVE: dict[str, State] = {
    "PENDING": "pending",
    "CONFIGURING": "running",
    "RUNNING": "running",
    "SUSPENDED": "running",
    "COMPLETING": "running",
}
_FAILED = {
    "BOOT_FAIL",
    "CANCELLED",
    "DEADLINE",
    "FAILED",
    "NODE_FAIL",
    "OUT_OF_MEMORY",
    "PREEMPTED",
    "TIMEOUT",
}


# Queue state and accounting row by job ID.
Found = dict[str, tuple[str | None, dict[str, str] | None]]


def _require(ok: bool, reason: str) -> None:
    if not ok:
        raise Hold(reason)


class Runner(Protocol):
    def __call__(self, argv: Sequence[str], *, stdin: str, timeout: int) -> str: ...


def run(argv: Sequence[str], *, stdin: str, timeout: int) -> str:
    """Run one command without a shell or any inherited setting."""
    try:
        return subprocess.run(
            argv,
            input=stdin,
            env={"PATH": "/usr/bin:/bin", "LC_ALL": "C", "TZ": "UTC"},
            timeout=timeout,
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    except (OSError, ValueError, subprocess.SubprocessError):
        raise Hold("unconfirmed scheduler command") from None


@dataclass(frozen=True)
class Site:
    """Private cluster settings, verified by the infrastructure owner."""

    bin: str
    account: str
    qos: str
    # CPUs the scheduler allocates to a one-CPU request, for example 2 where it
    # hands out whole cores.
    allocation_cpus: int
    # At least MARGIN_SECONDS over KillWait plus OverTimeLimit
    kill_grace_seconds: int
    attempts: str
    squashfs: str

    def __post_init__(self) -> None:
        paths = (self.bin, self.attempts, self.squashfs)
        _require(
            all(re.fullmatch(r"(/[A-Za-z0-9_-][A-Za-z0-9._-]*)+", p) for p in paths)
            and all(
                re.fullmatch("[A-Za-z0-9_][A-Za-z0-9_.-]*", name)
                for name in (self.account, self.qos)
            )
            and self.allocation_cpus >= 1
            and self.kill_grace_seconds >= 0,
            "invalid Slurm site settings",
        )

    @property
    def bound(self) -> Amount:
        """Charge allocated rather than requested CPUs, through the kill grace."""
        return Amount(
            *slurm_bound(
                cpus=self.allocation_cpus,
                gpus=0,
                seconds=WALL_SECONDS + self.kill_grace_seconds,
            )
        )


def check_grace(site: Site, run: Runner = run) -> None:
    """Compare the approved kill grace with the scheduler's own setting."""
    argv = [f"{site.bin}/scontrol", "show", "config"]
    output = run(argv, stdin="", timeout=COMMAND_SECONDS)
    kill = re.findall(r"^KillWait\s*= (\d+) sec$", output, re.MULTILINE)
    over = re.findall(r"^OverTimeLimit\s*= (\d+) min$", output, re.MULTILINE)
    _require(len(kill) == len(over) == 1, "unknown scheduler kill delay")
    _require(
        site.kill_grace_seconds >= int(kill[0]) + 60 * int(over[0]) + MARGIN_SECONDS,
        "kill grace is too close to the scheduler's kill delay",
    )


def _template() -> dict[str, list[str]]:
    return tomllib.loads(TEMPLATE.read_text())


def _bind(options: Iterable[str], values: Mapping[str, str]) -> list[str]:
    return [
        re.sub("<([a-z-]+)>", lambda match: values[match[1]], option)
        for option in options
    ]


def work(site: Site, container: ContainerImage, phase: Phase) -> Work:
    """Bind approval to the site, image, exact arguments and expected result."""
    request = {
        "schema": "slurm-probe-v1",
        "phase": phase,
        "site": asdict(site),
        "container": asdict(container),
        "arguments": _template(),
        "result_sha256": sha256(OUTPUT[phase]).hexdigest(),
    }
    encoded = json.dumps(request, sort_keys=True, separators=(",", ":"))
    return Work(phase, "slurm", sha256(encoded.encode()).hexdigest())


def printed(lines: Iterable[str]) -> list[str]:
    """Extract every return value that the probe printed."""
    pattern = r"prima_cell_kg [0-9][0-9A-Za-z.]* (.+)"
    return [m[1] for line in lines if (m := re.fullmatch(pattern, line))]


def returned(lines: Iterable[str]) -> bytes | None:
    """Extract the probe's return value from its one line of output."""
    found = printed(lines)
    return found[0].encode() if len(found) == 1 else None


def _read(path: Path) -> bytes | None:
    """Read one small regular file. Never follow a link out of the directory."""
    try:
        with open(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
            data = stream.read(1 << 16)
    except FileNotFoundError:
        return None
    except OSError:
        raise Hold("unreadable attempt file") from None
    _require(len(data) < 1 << 16, "oversized attempt file")
    return data


@dataclass(frozen=True)
class Receipt:
    """Final usage from Slurm accounting. Only the accountant settles it."""

    job_id: str
    cpu_seconds: int
    gpu_seconds: int
    cancelled: bool


@dataclass(frozen=True)
class SlurmProbe:
    """One submitter and inspector for both phases of a single run."""

    site: Site
    container: ContainerImage
    max_seconds: int  # From acceptance, including the queue and the kill grace.
    clock: Callable[[], int]
    run: Runner = run

    def __post_init__(self) -> None:
        _require(self.container.converted, "Slurm needs a converted image")
        _require(
            self.max_seconds > WALL_SECONDS + self.site.kill_grace_seconds,
            "no time to queue",
        )

    def _phase(self, intent: Intent) -> Phase:
        for phase in ("write", "resume"):
            if intent.work == work(self.site, self.container, phase):
                return phase
        raise Hold("request outside the approved probe")

    def directory(self, attempt_id: UUID) -> Path:
        return Path(self.site.attempts) / attempt_id.hex

    def _checkpoint(self, manifest: Manifest) -> bytes:
        done = [
            a
            for a in manifest.attempts
            if a.intent.work.name == "write" and a.state == "succeeded"
        ]
        _require(len(done) == 1, "no verified first phase")
        data = _read(self.directory(done[0].intent.attempt_id) / "probe/checkpoint")
        if data is None or sha256(data).hexdigest() != done[0].output_digest:
            raise Hold("first phase checkpoint changed")
        return data

    def ready(self, manifest: Manifest, phase: Phase) -> None:
        """Check inputs before a reservation makes a refusal expensive."""
        check_grace(self.site, self.run)
        if phase == "resume":
            self._checkpoint(manifest)
        _require(
            digest(Path(self.site.squashfs)) == self.container.squashfs,
            "SquashFS mismatch",
        )

    def submit(self, manifest: Manifest, intent: Intent, now: int, until: int) -> str:
        phase = self._phase(intent)
        squashfs = self.container.squashfs
        if squashfs is None:
            raise Hold("Slurm needs a converted image")
        checkpoint = self._checkpoint(manifest) if phase == "resume" else None
        directory = self.directory(intent.attempt_id)
        # With an absolute deadline the scheduler never starts a request that a
        # stalled client delivers late, and ends the job within its reservation.
        deadline = now + self.max_seconds - self.site.kill_grace_seconds
        values = {
            "account": self.site.account,
            "qos": self.site.qos,
            "attempt-name": _name(intent),
            "attempt-dir": str(directory),
            "squashfs-path": self.site.squashfs,
            "deadline-utc": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(deadline)),
        }
        template = _template()
        sbatch = f"{self.site.bin}/sbatch"
        argv = [sbatch, "--parsable", *_bind(template["sbatch"], values)]
        step = [f"{self.site.bin}/srun", *_bind(template["srun"], values)]
        script = (
            "#!/bin/sh\nset -eu\nPATH=/usr/bin:/bin\n"
            "sha256sum --check --quiet <<'EOF'\n"
            f"{squashfs.removeprefix('sha256:')}  {self.site.squashfs}\n"
            f"EOF\nexec {shlex.join(step)}\n"
        )
        try:
            directory.mkdir(mode=0o700)
            (directory / "probe").mkdir(mode=0o700)
            if checkpoint is not None:
                (directory / "probe/checkpoint").write_bytes(checkpoint)
            record = {"deadline": deadline, "sbatch": argv, "script": script}
            (directory / "request.json").write_text(json.dumps(record))
        except OSError:
            raise Hold("could not prepare the attempt directory") from None
        output = self.run(argv, stdin=script, timeout=min(COMMAND_SECONDS, until - now))
        match = re.fullmatch(r"([1-9][0-9]*)(;[\w.-]+)?\n?", output)
        if match is None:
            raise Hold("unconfirmed Slurm submission")
        return match[1]

    def _query(self, command: str, *options: str) -> list[list[str]]:
        argv = [f"{self.site.bin}/{command}", "--noheader", *options]
        output = self.run(argv, stdin="", timeout=COMMAND_SECONDS)
        return [line.split("|") for line in output.splitlines()]

    def _history(self, option: str) -> list[dict[str, str]]:
        rows = self._query(
            "sacct",
            "--allocations",
            "--duplicates",
            "--parsable2",
            "--starttime=now-30days",
            "--format=" + ",".join(_FIELDS),
            option,
        )
        _require(all(len(row) == len(_FIELDS) for row in rows), "unreadable accounting")
        return [dict(zip(_FIELDS, row, strict=True)) for row in rows]

    def _search(self, intent: Intent, job_id: str | None) -> Found:
        """Union name matches in the queue and accounting with a saved ID."""
        name = _name(intent)
        options = ("--states=all", f"--name={name}", "--format=%A|%j|%T")
        queue = self._query("squeue", *options)
        _require(all(len(q) == 3 and q[1] == name for q in queue), "unreadable queue")
        queued = {q[0]: q[2] for q in queue}
        rows = self._history(f"--name={name}")
        if job_id is not None and job_id not in {r["JobIDRaw"] for r in rows}:
            rows += self._history(f"--jobs={job_id}")
        final = {r["JobIDRaw"]: r for r in rows}
        _require(
            len(final) == len(rows) and all(r["JobName"] == name for r in rows),
            "requeued or conflicting job",
        )
        return {k: (queued.get(k), final.get(k)) for k in queued | final}

    def _state(self, queued: str | None, row: dict[str, str] | None) -> State:
        if row is None:
            # The queue can forget a job before accounting has its final record.
            state = _ACTIVE.get(queued or "")
            if state is None:
                raise Hold("accounting record not available yet")
            return state
        label = row["State"].split(" ")[0]
        if label in _ACTIVE:
            return _ACTIVE.get(queued or "", _ACTIVE[label])
        if label == "COMPLETED":
            return "succeeded" if row["ExitCode"] == "0:0" else "unknown"
        if label in ("CANCELLED", "DEADLINE") and row["AllocCPUS"] == "0":
            return "cancelled"
        return "failed" if label in _FAILED else "unknown"

    def _within_request(self, row: dict[str, str]) -> bool:
        return (
            row["Account"].lower() == self.site.account.lower()
            and row["QOS"] == self.site.qos
            and row["ReqCPUS"] == "1"
            and _number(row["AllocCPUS"]) <= self.site.allocation_cpus
            and row["TimelimitRaw"] == str(WALL_SECONDS // 60)
            and row["Restarts"] == "0"
            and "gres/" not in row["AllocTRES"]
        )

    def output(self, intent: Intent, job_id: str) -> bytes | None:
        """Read the phase result if it is complete."""
        directory = self.directory(intent.attempt_id)
        log = _read(directory / f"job-{job_id}.out")
        result = returned((log or b"").decode(errors="replace").splitlines())
        if self._phase(intent) == "resume":
            return result
        if result != b"checkpoint written":
            return None
        return _read(directory / "probe/checkpoint")

    def lookup(self, intent: Intent, job_id: str | None) -> tuple[Observation, ...]:
        expected = OUTPUT[self._phase(intent)]
        found = self._search(intent, job_id)
        if not found:
            self._absent(intent)
        observations = []
        for key, (queued, row) in found.items():
            state = self._state(queued, row)
            staged = None
            if state in ("succeeded", "failed"):
                staged = self.output(intent, key)
            observations.append(
                Observation(
                    intent,
                    key,
                    state,
                    sha256(expected).hexdigest() if state == "succeeded" else None,
                    staged,
                    row is None or self._within_request(row),
                )
            )
        return tuple(observations)

    def _absent(self, intent: Intent) -> None:
        """Treat an empty search as unknown while the job could still appear.

        Afterwards it still proves nothing on its own. The checkpoint also
        requires the accountant's verified cancellation.
        """
        record = _read(self.directory(intent.attempt_id) / "request.json")
        if record is None:
            return  # Written before the only submission call.
        try:
            deadline = json.loads(record)["deadline"] + self.site.kill_grace_seconds
        except (ValueError, KeyError, TypeError):
            raise Hold("unreadable submission record") from None
        _require(self.clock() > deadline, "submission not visible yet")

    def receipt(self, intent: Intent, job_id: str | None) -> Receipt:
        """Read final usage for exactly one finished job."""
        found = self._search(intent, job_id)
        _require(len(found) == 1, "missing or ambiguous job")
        ((key, (queued, row)),) = found.items()
        state = self._state(queued, row)
        if row is None or state not in ("succeeded", "failed", "cancelled"):
            raise Hold("no final accounting record")
        elapsed = _number(row["ElapsedRaw"])
        cpu_seconds = _number(row["CPUTimeRAW"])
        _require(
            row["End"] not in ("", "None", "Unknown")
            and cpu_seconds == _number(row["AllocCPUS"]) * elapsed,
            "inconsistent accounting record",
        )
        gpus = re.search(r"\bgres/gpu=([0-9]+)", row["AllocTRES"])
        return Receipt(
            key,
            cpu_seconds,
            int(gpus[1]) * elapsed if gpus else 0,
            state == "cancelled",
        )


def _name(intent: Intent) -> str:
    return f"probe-{intent.attempt_id.hex}"


def _number(value: str) -> int:
    _require(re.fullmatch("[0-9]+", value) is not None, "unreadable accounting")
    return int(value)
