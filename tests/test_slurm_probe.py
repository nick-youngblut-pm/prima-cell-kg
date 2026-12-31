"""Slurm argument vectors, recovery by name and receipts on a fake cluster."""

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import pytest

from containers.probe import probe as run_probe
from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Hold,
    Intent,
    Manifest,
    Observation,
    Work,
)
from prima_cell_kg.images import ContainerImage
from tests.test_checkpoint import NOTES, RUN
from tools import slurm_probe
from tools.slurm_probe import OUTPUT, Receipt, Site, SlurmProbe, work

SQUASHFS = b"synthetic image"
IMAGE = ContainerImage(
    "region-docker.pkg.dev/example/registry/probe@sha256:" + "b" * 64,
    "sha256:" + "c" * 64,
    "sha256:" + sha256(SQUASHFS).hexdigest(),
)
Row = dict[str, str]


@dataclass
class Cluster:
    """Answer the five commands and run the probe as the scheduler would."""

    rows: dict[str, Row] = field(default_factory=dict)
    queue: dict[str, str] = field(default_factory=dict)
    calls: list[tuple[list[str], str]] = field(default_factory=list)
    lose_ack: bool = False
    accounting: bool = True
    config: str = "KillWait                = 120 sec\nOverTimeLimit           = 0 min\n"

    def __call__(self, argv: Sequence[str], *, stdin: str, timeout: int) -> str:
        assert 0 < timeout <= 60
        self.calls.append((list(argv), stdin))
        options = dict(o.lstrip("-").partition("=")[::2] for o in argv[1:])
        command = argv[0].removeprefix("/usr/bin/")
        if command == "scontrol":
            assert argv[1:] == ["show", "config"]
            return self.config
        if command == "sbatch":
            job_id = str(100 + len(self.rows))
            self.rows[job_id] = {
                "JobIDRaw": job_id,
                "JobName": options["job-name"],
                "State": "PENDING",
                "ExitCode": "0:0",
                "Account": options["account"],
                "QOS": options["qos"],
                "ReqCPUS": "1",
                "AllocCPUS": "0",
                "ElapsedRaw": "0",
                "CPUTimeRAW": "0",
                "TimelimitRaw": "5",
                "Restarts": "0",
                "AllocTRES": "",
                "End": "Unknown",
            }
            self.queue[job_id] = "PENDING"
            if self.lose_ack:
                raise Hold("unconfirmed scheduler command")
            return f"{job_id}\n"
        if command == "squeue":
            return "".join(
                f"{key}|{self.rows[key]['JobName']}|{state}\n"
                for key, state in self.queue.items()
                if self.rows[key]["JobName"] == options["name"]
            )
        assert command == "sacct" and "duplicates" in options
        assert options["starttime"].startswith("now-")
        return "".join(
            "|".join(row[name] for name in options["format"].split(",")) + "\n"
            for row in self.rows.values()
            if self.accounting
            and (
                row["JobName"] == options.get("name")
                or row["JobIDRaw"] == options.get("jobs")
            )
        )

    def finish(self, attempts: Path, job_id: str, state: str = "COMPLETED") -> None:
        """Complete the job and forget it, as the controller soon does."""
        row = self.rows[job_id]
        row |= {
            "State": state,
            "AllocCPUS": "2",
            "ElapsedRaw": "20",
            "CPUTimeRAW": "40",
            "AllocTRES": "billing=2,cpu=2,mem=512M,node=1",
            "End": "2020-01-01T00:00:20",
        }
        self.queue.pop(job_id, None)
        if state == "COMPLETED":
            directory = attempts / row["JobName"].removeprefix("probe-")
            result = run_probe(directory / "probe")
            log = directory / f"job-{job_id}.out"
            log.write_text(f"prima_cell_kg 3.2.1 {result}\n")


@dataclass
class Env:
    cluster: Cluster
    probe: SlurmProbe
    attempts: Path
    now: list[int]

    def submit(self, phase: slurm_probe.Phase, *done: Attempt) -> Attempt:
        intent = Intent(work(self.probe.site, IMAGE, phase), uuid4())
        job_id = self.probe.submit(
            Manifest(RUN, NOTES, done), intent, self.now[0], self.now[0] + 100
        )
        return Attempt(intent, job_id, "pending")

    def verified(self, attempt: Attempt) -> Attempt:
        assert attempt.job_id
        self.cluster.finish(self.attempts, attempt.job_id)
        digest = sha256(OUTPUT[attempt.intent.work.name]).hexdigest()
        return replace(attempt, state="succeeded", output_digest=digest)


@pytest.fixture
def env(tmp_path: Path) -> Env:
    attempts = tmp_path / "attempts"
    attempts.mkdir()
    squashfs = tmp_path / "image.sqsh"
    squashfs.write_bytes(SQUASHFS)
    site = Site(
        "/usr/bin", "test-account", "test-qos", 2, 150, str(attempts), str(squashfs)
    )
    now = [1_600_000_000]
    cluster = Cluster()
    probe = SlurmProbe(site, IMAGE, 1000, lambda: now[0], cluster)
    return Env(cluster, probe, attempts, now)


def test_bound_uses_allocated_cpus_and_kill_grace(env: Env) -> None:
    assert env.probe.site.bound == Amount(2 * (300 + 150))
    assert replace(env.probe.site, allocation_cpus=1).bound == Amount(450)
    with pytest.raises(Hold, match="queue"):
        replace(env.probe, max_seconds=450)


@pytest.mark.parametrize(
    ("config", "reason"),
    [
        ("KillWait = 150 sec\nOverTimeLimit = 0 min\n", "does not exceed"),
        ("KillWait = 120 sec\nOverTimeLimit = 1 min\n", "does not exceed"),
        ("KillWait = 120 sec\nOverTimeLimit = UNLIMITED\n", "unknown"),
        ("", "unknown"),
    ],
)
def test_grace_must_cover_the_scheduler_delay(
    env: Env, config: str, reason: str
) -> None:
    env.probe.ready(Manifest(RUN, NOTES), "write")
    env.cluster.config = config
    with pytest.raises(Hold, match=reason):
        env.probe.ready(Manifest(RUN, NOTES), "write")


def test_submission_is_one_exact_vector(env: Env) -> None:
    attempt = env.submit("write")
    ((argv, script),) = env.cluster.calls
    name = f"probe-{attempt.intent.attempt_id.hex}"
    directory = env.attempts / attempt.intent.attempt_id.hex
    assert argv[:2] == ["/usr/bin/sbatch", "--parsable"]
    assert f"--job-name={name}" in argv
    assert not any(a.startswith(("--comment", "--partition", "--gres")) for a in argv)
    # The job must end one kill grace before its reservation window closes.
    assert "--deadline=2020-09-13T12:40:50" in argv
    assert "<" not in " ".join(argv)
    assert script.startswith("#!/bin/sh\nset -eu\n")
    assert f"{sha256(SQUASHFS).hexdigest()}  {env.probe.site.squashfs}\n" in script
    assert f"--container-mounts={directory}/probe:/work:rw" in script
    assert script.endswith("/opt/app/.venv/bin/python -I -B /opt/probe.py\n")
    assert directory.stat().st_mode & 0o777 == 0o700
    saved = json.loads((directory / "request.json").read_text())
    assert saved["sbatch"] == argv and saved["script"] == script


def test_two_phases_and_receipts(env: Env) -> None:
    first = env.submit("write")
    (seen,) = env.probe.lookup(first.intent, first.job_id)
    assert seen == Observation(first.intent, "100", "pending")
    with pytest.raises(Hold, match="first phase"):
        env.submit("resume", first)
    with pytest.raises(Hold, match="no final"):
        env.probe.receipt(first.intent, first.job_id)
    done = env.verified(first)
    # The queue has forgotten the job. Accounting still finds it by name.
    (seen,) = env.probe.lookup(first.intent, None)
    assert (seen.job_id, seen.state, seen.staged) == ("100", "succeeded", b"v1 10\n")
    second = env.submit("resume", done)
    env.verified(second)
    (seen,) = env.probe.lookup(second.intent, second.job_id)
    assert seen.staged == b"sum=55" and seen.evidence_complete
    assert env.probe.receipt(second.intent, second.job_id) == Receipt(
        "101", 40, 0, False
    )


def test_changed_inputs_stop_before_submission(env: Env) -> None:
    done = env.verified(env.submit("write"))
    manifest = Manifest(RUN, NOTES, (done,))
    env.probe.ready(manifest, "resume")
    saved = env.attempts / done.intent.attempt_id.hex / "probe/checkpoint"
    saved.write_bytes(b"v1 11\n")
    with pytest.raises(Hold, match="changed"):
        env.probe.ready(manifest, "resume")
    with pytest.raises(Hold, match="changed"):
        env.submit("resume", done)
    Path(env.probe.site.squashfs).write_bytes(b"other")
    with pytest.raises(Hold, match="SquashFS"):
        env.probe.ready(manifest, "write")
    assert len(env.cluster.rows) == 1


@pytest.mark.parametrize("output", ["", "error\n", "12 34\n", "0\n", "12\n13\n"])
def test_unclear_acknowledgement_is_a_hold(env: Env, output: str) -> None:
    probe = replace(env.probe, run=lambda argv, *, stdin, timeout: output)
    intent = Intent(work(probe.site, IMAGE, "write"), uuid4())
    with pytest.raises(Hold, match="unconfirmed"):
        probe.submit(Manifest(RUN, NOTES), intent, 1, 10)


def test_empty_search_is_unknown_until_the_deadline(env: Env) -> None:
    env.cluster.lose_ack = True
    intent = Intent(work(env.probe.site, IMAGE, "write"), uuid4())
    assert env.probe.lookup(intent, None) == ()  # Submission never began.
    start = env.now[0]
    with pytest.raises(Hold, match="unconfirmed"):
        env.probe.submit(Manifest(RUN, NOTES), intent, start, start + 100)
    rows, queue = dict(env.cluster.rows), dict(env.cluster.queue)
    env.cluster.rows.clear()
    env.cluster.queue.clear()
    for elapsed in (0, 600, 1000):
        env.now[0] = start + elapsed
        with pytest.raises(Hold, match="not visible"):
            env.probe.lookup(intent, None)
    env.now[0] = start + 1001
    assert env.probe.lookup(intent, None) == ()
    env.cluster.rows, env.cluster.queue = rows, queue
    env.cluster.accounting = False
    assert env.probe.lookup(intent, None)[0].job_id == "100"
    env.cluster.queue["100"] = "COMPLETED"
    with pytest.raises(Hold, match="not available yet"):
        env.probe.lookup(intent, None)


def test_never_started_job_reports_cancellation(env: Env) -> None:
    attempt = env.submit("write")
    env.cluster.queue.clear()
    row = env.cluster.rows["100"]
    row |= {"State": "DEADLINE", "End": "2020-01-01T00:00:00"}
    (seen,) = env.probe.lookup(attempt.intent, "100")
    assert seen.state == "cancelled"
    assert env.probe.receipt(attempt.intent, "100") == Receipt("100", 0, 0, True)
    env.cluster.finish(env.attempts, "100", "CANCELLED by 1000")
    assert env.probe.lookup(attempt.intent, "100")[0].state == "failed"
    assert env.probe.receipt(attempt.intent, "100").cpu_seconds == 40


@pytest.mark.parametrize(
    "change",
    [
        {"QOS": "other"},
        {"Account": "other"},
        {"AllocCPUS": "3", "CPUTimeRAW": "60"},
        {"TimelimitRaw": "6"},
        {"Restarts": "1"},
        {"AllocTRES": "cpu=2,gres/gpu=1"},
    ],
)
def test_allocation_must_match_the_request(env: Env, change: Row) -> None:
    attempt = env.submit("write")
    env.verified(attempt)
    env.cluster.rows["100"] |= change
    (seen,) = env.probe.lookup(attempt.intent, "100")
    assert not seen.evidence_complete
    # Usage outside the request is still charged in full.
    receipt = env.probe.receipt(attempt.intent, "100")
    assert receipt.gpu_seconds == (20 if "AllocTRES" in change else 0)


def test_conflicting_records(env: Env) -> None:
    first = env.submit("write")
    env.verified(first)
    row = env.cluster.rows["100"]
    env.cluster.rows["200"] = row | {"JobIDRaw": "200"}
    assert len(env.probe.lookup(first.intent, "100")) == 2
    with pytest.raises(Hold, match="ambiguous"):
        env.probe.receipt(first.intent, "100")
    # A requeue produces a second record under the same ID.
    env.cluster.rows["200"] = dict(row)
    with pytest.raises(Hold, match="requeued"):
        env.probe.lookup(first.intent, "100")
    env.cluster.rows["200"] = row | {"JobIDRaw": "200", "JobName": "other"}
    with pytest.raises(Hold, match="conflicting"):
        env.probe.lookup(first.intent, "200")


def test_untrusted_attempt_files(env: Env, tmp_path: Path) -> None:
    attempt = env.submit("write")
    env.verified(attempt)
    checkpoint = env.attempts / attempt.intent.attempt_id.hex / "probe/checkpoint"
    checkpoint.unlink()
    assert env.probe.lookup(attempt.intent, "100")[0].staged is None
    target = tmp_path / "target"
    target.write_bytes(b"v1 10\n")
    checkpoint.symlink_to(target)
    with pytest.raises(Hold, match="unreadable"):
        env.probe.lookup(attempt.intent, "100")


def test_other_requests_and_settings_are_refused(env: Env) -> None:
    with pytest.raises(Hold, match="outside"):
        env.probe.lookup(Intent(Work("write", "slurm", "0" * 64), uuid4()), None)
    site = env.probe.site
    assert work(site, IMAGE, "write") != work(site, IMAGE, "resume")
    changes: list[Callable[[], Site]] = [
        lambda: replace(site, squashfs="/images/a:b"),
        lambda: replace(site, attempts="/work/../other"),
        lambda: replace(site, attempts="/work/%j"),
        lambda: replace(site, account="--uid=0"),
        lambda: replace(site, qos=""),
        lambda: replace(site, allocation_cpus=0),
    ]
    for change in changes:
        with pytest.raises(Hold, match="site settings"):
            change()


def test_commands_inherit_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SBATCH_PARTITION", "other")
    output = slurm_probe.run(["/usr/bin/env"], stdin="", timeout=5)
    assert sorted(output.split()) == ["LC_ALL=C", "PATH=/usr/bin:/bin", "TZ=UTC"]
    with pytest.raises(Hold, match="unconfirmed"):
        slurm_probe.run(["/usr/bin/false"], stdin="", timeout=5)
    with pytest.raises(Hold, match="unconfirmed"):
        slurm_probe.run(["/usr/bin/sleep", "5"], stdin="", timeout=1)
