"""Broker-side storage only. A recovered object never authorizes dispatch.

Supply a dedicated private Cloud Storage bucket and an independently trusted
run. The broker owns authentication, lease enforcement and serialization of
acceptance with takeover. No identity discovery or job submission lives here.
"""

from dataclasses import dataclass
from hashlib import sha256
from typing import Literal, Protocol

import msgspec

from prima_cell_kg.checkpoint import Hold, Lease, Manifest, Run

MAX_BYTES = 1 << 20


class Blob(Protocol):
    """The subset of the storage client's blob interface used by the broker."""

    @property
    def generation(self) -> int | None: ...

    @property
    def size(self) -> int | None: ...

    def download_as_bytes(
        self, *, if_generation_match: int, raw_download: bool
    ) -> bytes: ...

    def upload_from_string(
        self, data: bytes, *, if_generation_match: int, content_type: str
    ) -> None: ...


class Bucket(Protocol):
    def get_blob(self, blob_name: str) -> Blob | None: ...
    def blob(self, blob_name: str) -> Blob: ...


@dataclass(frozen=True)
class Stored:
    """The generation always comes from the store, never from the payload."""

    generation: int
    lease: Lease
    manifest: Manifest


class _Record(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    version: Literal["checkpoint-v1"]
    lease: Lease
    manifest: Manifest


def _check(ok: bool) -> None:
    if not ok:
        raise Hold("Invalid checkpoint object")


def _decode(data: bytes, expected: Run) -> _Record:
    _check(0 < len(data) <= MAX_BYTES)
    record = msgspec.json.decode(data, type=_Record)
    # Reject duplicate keys, omitted defaults and unknown nested fields.
    _check(msgspec.json.encode(record) == data)
    lease, manifest = record.lease, record.manifest
    _check(
        manifest.run == expected
        and bool(expected.run_id.strip())
        and lease.run_id == expected.run_id
        and bool(lease.holder.strip())
        and lease.expires_at > 0
    )
    if expected.container is not None:
        expected.require_container()
    intents = [item.intent for item in manifest.attempts]
    if manifest.preparing is not None:
        intents.append(manifest.preparing)
    _check(len(intents) == len({intent.attempt_id for intent in intents}))
    for intent in intents:
        work = intent.work
        _check((work.route == "batch") == (work.batch is not None))
        if work.route != "model":
            expected.require_container(work.batch)
    for item in manifest.attempts:
        if item.intent.intended_id is not None:
            _check(item.job_id == item.intent.intended_id)
    return record


def _generation(blob: Blob) -> int:
    result = blob.generation
    if type(result) is not int or result <= 0:
        raise Hold("Missing object generation")
    return result


@dataclass(frozen=True)
class Journal:
    """One broker-controlled object per run, with no unconditional writes."""

    bucket: Bucket
    expected: Run

    @property
    def name(self) -> str:
        return "checkpoints/" + sha256(self.expected.run_id.encode()).hexdigest()

    def read(self) -> Stored:
        try:
            head = self.bucket.get_blob(self.name)
            if head is None:
                raise Hold("Missing checkpoint")
            generation = _generation(head)
            size = head.size
            _check(type(size) is int and 0 < size <= MAX_BYTES)
            # A metadata handle can refer to an older retained generation.
            # Use a new unversioned handle to condition the live object read.
            data = self.bucket.blob(self.name).download_as_bytes(
                if_generation_match=generation, raw_download=True
            )
            _check(len(data) == size)
            record = _decode(data, self.expected)
            return Stored(generation, record.lease, record.manifest)
        except Exception:  # noqa: BLE001 - suppress provider diagnostics at this boundary
            raise Hold("Checkpoint unavailable or invalid") from None

    def write(
        self, lease: Lease, manifest: Manifest, *, if_generation_match: int
    ) -> Stored:
        """Zero creates only. On any failure, reconcile before further action."""
        try:
            _check(type(if_generation_match) is int and if_generation_match >= 0)
            data = msgspec.json.encode(_Record("checkpoint-v1", lease, manifest))
            record = _decode(data, self.expected)
            blob = self.bucket.blob(self.name)
            blob.upload_from_string(
                data,
                if_generation_match=if_generation_match,
                content_type="application/json",
            )
            # Never reload the head to guess which writer just committed.
            committed = _generation(blob)
            _check(committed != if_generation_match)
            return Stored(committed, record.lease, record.manifest)
        except Exception:  # noqa: BLE001 - suppress provider diagnostics at this boundary
            raise Hold(
                "Checkpoint write unconfirmed. Reconcile before continuing"
            ) from None
