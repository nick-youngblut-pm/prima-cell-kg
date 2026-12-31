"""In-memory bucket and object handles for synthetic release tests."""

from dataclasses import dataclass, field


@dataclass
class Store:
    name: str = "example-archive"
    lost_ack: str | None = None
    objects: dict[str, tuple[int, bytes]] = field(default_factory=dict)
    swap_after_head: str | None = None
    rejected: list[tuple[str, int, int]] = field(default_factory=list)

    def blob(self, blob_name: str) -> "Handle":
        return Handle(self, blob_name)

    def get_blob(self, blob_name: str) -> "Handle | None":
        if blob_name not in self.objects:
            return None
        generation, data = self.objects[blob_name]
        head = Handle(self, blob_name, generation, len(data))
        if blob_name == self.swap_after_head:
            self.objects[blob_name] = generation + 1, data
        return head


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
        assert raw_download and self.generation is None
        if if_generation_match != generation:
            self.store.rejected.append((self.name, if_generation_match, generation))
            raise ValueError("generation mismatch")
        return data
