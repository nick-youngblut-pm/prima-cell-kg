"""Create and verify one sealed synthetic export with restricted storage handles."""

import json
import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import msgspec

from prima_cell_kg import export
from prima_cell_kg.checkpoint_storage import Bucket
from prima_cell_kg.cloudsql import refuse_overrides
from prima_cell_kg.export import VerifiedRelease

_LAYOUTS = {
    revision: (*map(export._file, tables), "release.json", "manifest.json")
    for revision, (tables, _) in export.FORMATS.items()
}


class NamedBucket(Bucket, Protocol):
    @property
    def name(self) -> str: ...


@dataclass(frozen=True)
class ObjectPin:
    bucket: str
    name: str
    generation: int
    size: int
    sha256: str


@dataclass(frozen=True)
class ReleasePin:
    release_id: str
    objects: tuple[ObjectPin, ...]


def open_bucket(credentials: Any, *, project: str, name: str) -> Any:
    """Bind one storage client to an explicit project, identity and bucket."""
    refuse_overrides()
    from google.cloud.storage import Client

    return Client(project=project, credentials=credentials).bucket(name)


def sealed(directory: Path, manifest_sha256: str) -> VerifiedRelease:
    """Decode a complete export again from its independently pinned manifest."""
    manifest = export._checked(directory / "manifest.json", manifest_sha256)
    return export._decode(directory, manifest)[1]


def read_pins(data: bytes) -> ReleasePin:
    pin = msgspec.json.decode(data, type=ReleasePin)
    if msgspec.json.encode(pin) != data:
        raise ValueError("Unexpected release pin fields")
    return pin


def read_denied(reader: NamedBucket, pin: ObjectPin) -> str:
    """Only the provider's 403 proves a denial. Absence proves nothing."""
    try:
        reader.blob(pin.name).download_as_bytes(
            if_generation_match=pin.generation, raw_download=True
        )
    except Exception as error:  # noqa: BLE001 - classify provider failures
        return "denied" if getattr(error, "code", None) == 403 else "inconclusive"
    return "allowed"


def check_unused(
    reader: NamedBucket, *, bucket: str, prefix: str, release_id: str
) -> None:
    """Show before any upload that the builder works and the release is absent."""
    name = _prefix(reader, bucket, prefix, release_id) + "manifest.json"
    try:
        found = reader.get_blob(name)
    except Exception as error:  # noqa: BLE001 - suppress provider diagnostics
        # A reader that may not list gets a 403 for an absent object. Accept it
        # only if the provider names the list permission as the missing one.
        text = str(error)
        if (
            getattr(error, "code", None) == 403
            and "storage.objects.list" in text
            and "storage.objects.get" not in text
        ):
            return
        raise ValueError("The builder cannot read the release prefix") from None
    if found is not None:
        raise ValueError("Release already archived")


def _prefix(
    bucket: NamedBucket, expected_bucket: str, prefix: str, release_id: str
) -> str:
    if (
        bucket.name != expected_bucket
        or not re.fullmatch(r"[a-z][a-z0-9-]{0,61}[a-z0-9]/", prefix)
        or not release_id.strip()
    ):
        raise ValueError("Invalid release destination")
    return prefix + export._digest(release_id.encode()) + "/"


def _read(reader: NamedBucket, pin: ObjectPin) -> bytes:
    if (
        reader.name != pin.bucket
        or type(pin.generation) is not int
        or pin.generation <= 0
    ):
        raise ValueError("Invalid object pin")
    try:
        head = reader.get_blob(pin.name)
        if head is None or head.generation != pin.generation or head.size != pin.size:
            raise ValueError
        data = reader.blob(pin.name).download_as_bytes(
            if_generation_match=pin.generation, raw_download=True
        )
        if len(data) != pin.size or export._digest(data) != pin.sha256:
            raise ValueError
        return data
    except Exception:  # noqa: BLE001 - suppress provider diagnostics
        raise ValueError("Missing or changed release object") from None


def archive(
    writer: NamedBucket,
    release: VerifiedRelease,
    *,
    bucket: str,
    prefix: str,
    verify: Callable[[ObjectPin], str],
) -> ReleasePin:
    """Upload a restored export once. Require independent readback of each generation."""
    base = _prefix(writer, bucket, prefix, release.release_id)
    root = release.directory
    manifest = export._checked(root / "manifest.json", release.manifest_sha256)
    if export._decode(root, manifest)[1] != release:
        raise ValueError("Changed release")
    parent = export._checked(
        root / "release.json", json.loads(manifest)["parent_sha256"]
    )
    inventory = json.loads(parent)["files"]
    digests = [item["sha256"] for item in inventory] + [
        export._digest(parent),
        release.manifest_sha256,
    ]
    pins = []
    for filename, digest in zip(
        _LAYOUTS[release.serving_revision], digests, strict=True
    ):
        name = base + filename
        try:
            data = export._checked(root / filename, digest)
            blob = writer.blob(name)
            blob.upload_from_string(
                data, if_generation_match=0, content_type="application/octet-stream"
            )
            generation = blob.generation
            if type(generation) is not int or generation <= 0:
                raise ValueError
            pin = ObjectPin(bucket, name, generation, len(data), digest)
            if verify(pin) != digest:
                raise ValueError
            pins.append(pin)
        except Exception:  # noqa: BLE001 - a lost acknowledgement can follow a committed create
            raise ValueError(
                "Unconfirmed archive. Preserve objects for reconciliation"
            ) from None
    return ReleasePin(release.release_id, tuple(pins))


def verify_object(
    reader: NamedBucket, pin: ObjectPin, *, bucket: str, prefix: str, release_id: str
) -> str:
    """Builder-side check. Supply independently trusted scope and object metadata."""
    base = _prefix(reader, bucket, prefix, release_id)
    if pin.name not in {
        base + filename for files in _LAYOUTS.values() for filename in files
    }:
        raise ValueError("Unexpected release object")
    return export._digest(_read(reader, pin))


def fetch(
    reader: NamedBucket,
    pin: ReleasePin,
    root: Path,
    *,
    bucket: str,
    prefix: str,
    manifest_sha256: str,
) -> Path:
    """Recover a pinned set into a fresh private directory for restore_release."""
    base = _prefix(reader, bucket, prefix, pin.release_id)
    names = tuple(obj.name for obj in pin.objects)
    layouts = {
        tuple(base + name for name in files): files for files in _LAYOUTS.values()
    }
    files = layouts.get(names)
    if files is None or pin.objects[-1].sha256 != manifest_sha256:
        raise ValueError("Inconsistent release pins")
    directory = root / export._digest(pin.release_id.encode())
    directory.mkdir(mode=0o700)
    for filename, obj in zip(files, pin.objects, strict=True):
        data = _read(reader, obj)
        if filename == "manifest.json":
            verified = export._decode(directory, data)[1]
            if (
                verified.release_id != pin.release_id
                or _LAYOUTS[verified.serving_revision] != files
            ):
                raise ValueError("Inconsistent release identity")
        export._write(directory / filename, data)
    export._sync_directory(directory)
    export._sync_directory(root)
    return directory
