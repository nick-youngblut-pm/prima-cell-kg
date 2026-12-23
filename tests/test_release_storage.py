"""One disposable export. No Cloud Storage client or credentials."""

from dataclasses import dataclass, field, replace
from pathlib import Path

import pytest

from prima_cell_kg.consensus import build_consensus
from prima_cell_kg.export import export_release, restore_release
from prima_cell_kg.release_storage import ObjectPin, archive, fetch, verify_object
from prima_cell_kg.schema import Database
from tests import test_export, test_snapshot

empty_db = test_export.empty_db
graph = test_snapshot.graph


@dataclass
class Store:
    name: str = "example-archive"
    lost_ack: str | None = None
    objects: dict[str, tuple[int, bytes]] = field(default_factory=dict)

    def blob(self, blob_name: str) -> "Handle":
        return Handle(self, blob_name)

    def get_blob(self, blob_name: str) -> "Handle | None":
        if blob_name not in self.objects:
            return None
        generation, data = self.objects[blob_name]
        return Handle(self, blob_name, generation, len(data))


@dataclass
class Handle:
    store: Store
    name: str
    generation: int | None = None
    size: int | None = None

    def upload_from_string(
        self, data: bytes, *, if_generation_match: int, content_type: str
    ) -> None:
        assert if_generation_match == 0
        if self.name in self.store.objects:
            raise ValueError("occupied")
        self.generation = len(self.store.objects) + 10
        self.store.objects[self.name] = self.generation, data
        if self.store.lost_ack == self.name.rsplit("/", 1)[-1]:
            raise TimeoutError("unconfirmed write")

    def download_as_bytes(
        self, *, if_generation_match: int, raw_download: bool
    ) -> bytes:
        generation, data = self.store.objects[self.name]
        assert raw_download and if_generation_match == generation
        return data


@pytest.mark.postgres
def test_archived_restore(graph: Database, tmp_path: Path) -> None:
    test_export._freeze(graph)
    build_consensus(graph, "example")
    with test_export._closed_database() as first:
        result = export_release(graph, first, tmp_path, "example")
        expected = test_export._queries(first)
    graph.close()
    store = Store()
    reader = Store(objects=store.objects)
    checked = []

    def verify(pin: ObjectPin) -> str:
        checked.append(pin)
        return verify_object(
            reader,
            pin,
            bucket=store.name,
            prefix="closed/",
            release_id=result.release_id,
        )

    with pytest.raises(ValueError, match="destination"):
        archive(store, result, bucket="other", prefix="closed/", verify=verify)
    assert not store.objects
    with pytest.raises(ValueError, match="Unconfirmed"):
        archive(
            store,
            result,
            bucket=store.name,
            prefix="partial/",
            verify=lambda pin: "wrong",
        )
    assert len(store.objects) == 1 and not next(iter(store.objects)).endswith(".json")
    receipt = archive(store, result, bucket=store.name, prefix="closed/", verify=verify)
    assert receipt.objects == tuple(checked)
    assert [obj.name.rsplit("/", 1)[1] for obj in checked[-2:]] == [
        "release.json",
        "manifest.json",
    ]
    with pytest.raises(ValueError, match="Unconfirmed"):
        archive(store, result, bucket=store.name, prefix="closed/", verify=verify)
    with pytest.raises(ValueError, match="Unexpected"):
        verify(replace(checked[0], name="outside/file"))
    target = tmp_path / "retrieved"
    target.mkdir()
    directory = fetch(
        reader,
        receipt,
        target,
        bucket=store.name,
        prefix="closed/",
        manifest_sha256=result.manifest_sha256,
    )
    with test_export._closed_database() as restored:
        assert restore_release(restored, directory, result.manifest_sha256) == replace(
            result, directory=directory
        )
        assert test_export._queries(restored) == expected
    for changed in (receipt.objects[:-1], tuple(reversed(receipt.objects))):
        with pytest.raises(ValueError, match="Inconsistent"):
            fetch(
                reader,
                replace(receipt, objects=changed),
                target,
                bucket=store.name,
                prefix="closed/",
                manifest_sha256=result.manifest_sha256,
            )

    parent = receipt.objects[-2]
    assert parent.name.endswith("/release.json")
    generation, data = store.objects.pop(parent.name)
    with pytest.raises(ValueError, match="Missing"):
        verify(parent)
    for index, value in enumerate(
        ((generation + 1, data), (generation, b"x" * len(data)))
    ):
        store.objects[parent.name] = value
        damaged = tmp_path / str(index)
        damaged.mkdir()
        with pytest.raises(ValueError, match="changed"):
            fetch(
                reader,
                receipt,
                damaged,
                bucket=store.name,
                prefix="closed/",
                manifest_sha256=result.manifest_sha256,
            )
        assert not list(damaged.rglob("manifest.json"))

    for filename in ("release.json", "manifest.json"):
        interrupted = Store(lost_ack=filename)
        reader = Store(objects=interrupted.objects)
        with pytest.raises(ValueError, match="Unconfirmed"):
            archive(
                interrupted, result, bucket=store.name, prefix="closed/", verify=verify
            )
        committed = interrupted.objects.copy()
        assert next(reversed(committed)).endswith("/" + filename)
        with pytest.raises(ValueError, match="Unconfirmed"):
            archive(
                interrupted, result, bucket=store.name, prefix="closed/", verify=verify
            )
        assert interrupted.objects == committed

    changed_store = Store()
    reader = Store(objects=changed_store.objects)

    def lose_parent(pin: ObjectPin) -> str:
        (result.directory / "release.json").unlink(missing_ok=True)
        return verify(pin)

    with pytest.raises(ValueError, match="Unconfirmed"):
        archive(
            changed_store,
            result,
            bucket=store.name,
            prefix="closed/",
            verify=lose_parent,
        )
    assert changed_store.objects
    assert tuple(changed_store.objects) == tuple(
        obj.name for obj in receipt.objects[:-2]
    )
