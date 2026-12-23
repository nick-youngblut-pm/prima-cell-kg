"""Private object storage contract exercised with synthetic bytes only."""

import subprocess
import sys
from dataclasses import dataclass, field, replace
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from prima_cell_kg.checkpoint import (
    Amount,
    Attempt,
    Balance,
    BatchTarget,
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
    objects: dict[str, tuple[int, bytes]] = field(default_factory=dict)
    successor: bytes | None = None
    lose_ack: bool = False
    race: bool = False

    def get_blob(self, blob_name: str) -> "Handle | None":
        if blob_name not in self.objects:
            return None
        generation, content = self.objects[blob_name]
        pinned = Handle(self, blob_name, generation, len(content))
        if self.race:
            self.objects[blob_name] = generation + 7, content
        return pinned

    def blob(self, blob_name: str) -> "Handle":
        assert (
            blob_name.startswith("checkpoints/") and fixture.RUN.run_id not in blob_name
        )
        return Handle(self, blob_name)


@dataclass
class Handle:
    bucket: Bucket
    name: str
    generation: int | None = None
    size: int | None = None

    def download_as_bytes(
        self, *, if_generation_match: int, raw_download: bool
    ) -> bytes:
        assert raw_download
        version, content = self.bucket.objects[self.name]
        if if_generation_match != (self.generation or version):
            raise ValueError("object changed")
        return content

    def upload_from_string(
        self, data: bytes, *, if_generation_match: int, content_type: str
    ) -> None:
        assert content_type == "application/json"
        version, _ = self.bucket.objects.get(self.name, (0, b""))
        if if_generation_match != version:
            raise ValueError("stale writer")
        self.bucket.objects[self.name] = version + 7, data
        if self.bucket.lose_ack:
            raise TimeoutError("diagnostic with private metadata")
        self.generation = version + 7
        if self.bucket.successor is not None:
            self.bucket.objects[self.name] = version + 14, self.bucket.successor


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
    journal = Journal(bucket, fixture.RUN)
    saved = journal.write(LEASE, MANIFEST, if_generation_match=0)
    assert saved == Stored(7, LEASE, MANIFEST)
    reader = """
import sys
from tests.test_checkpoint_storage import Bucket, Journal, LEASE, MANIFEST, Stored, fixture
bucket = Bucket()
journal = Journal(bucket, fixture.RUN)
bucket.objects[journal.name] = 7, sys.stdin.buffer.read()
restored = journal.read()
if restored != Stored(7, LEASE, MANIFEST):
    raise ValueError("checkpoint changed")
"""
    subprocess.run(
        [sys.executable, "-c", reader],
        cwd=Path(__file__).resolve().parents[1],
        input=bucket.objects[journal.name][1],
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
    generation, content = bucket.objects[journal.name]
    assert old in content
    bucket.objects[journal.name] = generation, content.replace(old, new)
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
    bucket.objects[journal.name] = 7, b"x" * (MAX_BYTES + 1)
    with pytest.raises(Hold):
        journal.read()


def test_run_key_and_lease_identity() -> None:
    bucket = Bucket()
    first = Journal(bucket, fixture.RUN)
    run = replace(fixture.RUN, run_id="another")
    second = Journal(bucket, run)
    lease = replace(LEASE, run_id=run.run_id)
    with pytest.raises(Hold):
        first.write(lease, MANIFEST, if_generation_match=0)
    assert not bucket.objects
    a = first.write(LEASE, MANIFEST, if_generation_match=0)
    b = second.write(lease, replace(MANIFEST, run=run), if_generation_match=0)
    assert first.read() == a and second.read() == b


def test_generation_is_from_the_upload() -> None:
    other = Bucket()
    later = Journal(other, fixture.RUN)
    next_lease = replace(LEASE, holder="scheduled", fence=uuid4(), expires_at=20)
    later.write(next_lease, MANIFEST, if_generation_match=0)
    bucket = Bucket(successor=other.objects[later.name][1])
    journal = Journal(bucket, fixture.RUN)
    first = journal.write(LEASE, MANIFEST, if_generation_match=0)
    assert first == Stored(7, LEASE, MANIFEST)
    assert journal.read() == Stored(14, next_lease, MANIFEST)
    with pytest.raises(Hold):
        journal.write(LEASE, MANIFEST, if_generation_match=first.generation)


def test_batch_project_is_one_registry_segment() -> None:
    bucket = Bucket()
    journal = Journal(bucket, fixture.RUN)
    intent = replace(
        BATCH,
        work=replace(fixture.BATCH, batch=BatchTarget("example/registry", "region")),
    )
    invalid = replace(MANIFEST, attempts=(Attempt(intent, intent.intended_id),))
    with pytest.raises(Hold):
        journal.write(LEASE, invalid, if_generation_match=0)
    journal.write(LEASE, MANIFEST, if_generation_match=0)
    generation, content = bucket.objects[journal.name]
    before = b'"project":"example"'
    assert before in content
    bucket.objects[journal.name] = (
        generation,
        content.replace(before, b'"project":"example/registry"'),
    )
    with pytest.raises(Hold):
        journal.read()
