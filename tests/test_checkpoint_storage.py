"""Private object storage contract exercised with synthetic bytes only."""

import subprocess
import sys
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Balance,
    Hold,
    Intent,
    Lease,
    Manifest,
    MemoryAccounting,
    MemoryBackend,
)
from prima_cell_kg.checkpoint_storage import MAX_BYTES, Journal, Stored
from tests import test_checkpoint as fixture


@dataclass
class Bucket:
    content: bytes = b""
    version: int = 0
    lose_ack: bool = False
    race: bool = False

    def get_blob(self, blob_name: str) -> "Handle | None":
        if self.version == 0:
            return None
        pinned = Handle(self, self.version, len(self.content))
        if self.race:
            self.version += 7
        return pinned

    def blob(self, blob_name: str) -> "Handle":
        assert (
            blob_name.startswith("checkpoints/") and fixture.RUN.run_id not in blob_name
        )
        return Handle(self)


@dataclass
class Handle:
    bucket: Bucket
    generation: int | None = None
    size: int | None = None

    def download_as_bytes(
        self, *, if_generation_match: int, raw_download: bool
    ) -> bytes:
        assert raw_download
        if if_generation_match != (self.generation or self.bucket.version):
            raise ValueError("object changed")
        return self.bucket.content

    def upload_from_string(
        self, data: bytes, *, if_generation_match: int, content_type: str
    ) -> None:
        assert content_type == "application/json"
        if if_generation_match != self.bucket.version:
            raise ValueError("stale writer")
        self.bucket.content = data
        self.bucket.version += 7
        if self.bucket.lose_ack:
            raise TimeoutError("diagnostic with private metadata")
        self.generation = self.bucket.version


LEASE = Lease(fixture.RUN.run_id, "manual", UUID(int=1), 10)
BATCH = Intent(fixture.BATCH, UUID(int=2))
MANIFEST = Manifest(
    fixture.RUN,
    fixture.NOTES,
    (
        Attempt(
            Intent(fixture.SLURM, UUID(int=3)), "42", "failed", terminal_conflict=True
        ),
        Attempt(
            BATCH,
            BATCH.intended_id,
            "succeeded",
            expected_digest="a" * 64,
            staged_digest="b" * 64,
        ),
    ),
    (Balance("model", Amount(100), Amount(5), 1),),
    preparing=Intent(fixture.MAIN, UUID(int=4)),
    inspecting=True,
)


def test_fresh_process_keeps_conflicts_and_inspection_hold() -> None:
    bucket = Bucket()
    saved = Journal(bucket, fixture.RUN).write(LEASE, MANIFEST, if_generation_match=0)
    assert saved == Stored(7, LEASE, MANIFEST)
    reader = """
import sys
from tests.test_checkpoint_storage import Bucket, Journal, LEASE, MANIFEST, Stored, fixture
restored = Journal(Bucket(sys.stdin.buffer.read(), 7), fixture.RUN).read()
if restored != Stored(7, LEASE, MANIFEST):
    raise ValueError("checkpoint changed")
"""
    subprocess.run(
        [sys.executable, "-c", reader],
        cwd=Path(__file__).resolve().parents[1],
        input=bucket.content,
        capture_output=True,
        check=True,
    )


def test_stale_writer_and_racing_read() -> None:
    bucket = Bucket()
    journal = Journal(bucket, fixture.RUN)
    with pytest.raises(Hold):
        journal.read()
    first = journal.write(LEASE, MANIFEST, if_generation_match=0)
    second = journal.write(
        replace(LEASE, holder="scheduled", fence=uuid4(), expires_at=20),
        first.manifest,
        if_generation_match=first.generation,
    )
    for old in (0, first.generation, -1, True):
        with pytest.raises(Hold):
            journal.write(LEASE, MANIFEST, if_generation_match=old)
    assert journal.read() == second
    bucket.race = True
    with pytest.raises(Hold):
        journal.read()


def test_lost_ack_retains_one_reservation() -> None:
    env = fixture.Fixture(
        MemoryAccounting(fixture.RUN, 100, fixture.CAPS, fixture.GRANTS),
        MemoryBackend(),
    )
    broker = env.store()
    worker = fixture.acquire(broker)
    env.backend.lose_ack = True
    with pytest.raises(Hold, match="lost acknowledgement"):
        broker.dispatch(worker, fixture.SLURM)
    unbound = broker.read(worker.lease)
    assert unbound.manifest.attempts[0].job_id is None
    bucket = Bucket(lose_ack=True)
    journal = Journal(bucket, fixture.RUN)
    with pytest.raises(Hold, match="unconfirmed") as error:
        journal.write(unbound.lease, unbound.manifest, if_generation_match=0)
    assert "private metadata" not in str(error.value)
    # The independent broker still owns the lease and the accounting authority.
    stored = journal.read()
    assert stored.manifest == unbound.manifest
    env.now = stored.lease.expires_at
    fresh = env.store(stored.manifest)
    recovered = fresh.recover(fixture.acquire(fresh, "scheduled"))
    assert recovered.manifest.attempts[0].job_id == env.backend.jobs[0].job_id
    with pytest.raises(Hold):
        fresh.dispatch(recovered, fixture.SLURM)
    assert len(env.backend.jobs) == len(env.ledger.reserved) == 1


@pytest.mark.parametrize(
    "old,new",
    [
        (b"checkpoint-v1", b"checkpoint-v2"),
        (b'"terminal_conflict":true', b'"terminal_conflict":1'),
        (b'"inspecting":true', b'"inspecting":false,"inspecting":true'),
        (b'"inspecting":true', b'"other":true'),
        (b'"succeeded"', b'"invalid"'),
        (b'"example"', b'"other"'),
    ],
)
def test_bad_bytes_fail_closed(old: bytes, new: bytes) -> None:
    bucket = Bucket()
    journal = Journal(bucket, fixture.RUN)
    journal.write(LEASE, MANIFEST, if_generation_match=0)
    assert old in bucket.content
    bucket.content = bucket.content.replace(old, new)
    with pytest.raises(Hold):
        journal.read()


def test_run_binding_and_limits() -> None:
    bucket = Bucket()
    journal = Journal(bucket, fixture.RUN)
    journal.write(LEASE, MANIFEST, if_generation_match=0)
    with pytest.raises(Hold):
        Journal(bucket, replace(fixture.RUN, revision="new")).read()
    for changed in (
        replace(MANIFEST, run=replace(fixture.RUN, objective="other")),
        replace(MANIFEST, preparing=BATCH),
        replace(MANIFEST, attempts=(Attempt(BATCH, "wrong"),)),
        replace(MANIFEST, notes=replace(fixture.NOTES, approvals=("x" * MAX_BYTES,))),
    ):
        with pytest.raises(Hold):
            journal.write(LEASE, changed, if_generation_match=7)
    assert journal.read() == Stored(7, LEASE, MANIFEST)
    bucket.content = b"x" * (MAX_BYTES + 1)
    with pytest.raises(Hold):
        journal.read()
