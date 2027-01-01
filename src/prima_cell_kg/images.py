"""Private provenance for one development image and any Slurm conversion."""

import re
from dataclasses import dataclass

_NAME = r"[a-z][a-z0-9-]{0,61}[a-z0-9]"
_PROJECT = r"[a-z][a-z0-9-]{4,28}[a-z0-9]"
_SHA = r"sha256:[0-9a-f]{64}"
_REFERENCE = re.compile(rf"{_NAME}-docker\.pkg\.dev/{_PROJECT}/{_NAME}/{_NAME}@{_SHA}")


@dataclass(frozen=True)
class ContainerImage:
    """Full GAR platform reference. Slurm also needs both conversion digests."""

    reference: str
    recipe: str | None = None
    squashfs: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.reference, str) or not _REFERENCE.fullmatch(
            self.reference
        ):
            raise ValueError("Expected an immutable Google Artifact Registry reference")
        digests = (self.recipe, self.squashfs)
        if digests != (None, None) and not all(
            isinstance(d, str) and re.fullmatch(_SHA, d) for d in digests
        ):
            raise ValueError("Missing or invalid conversion digest")

    @property
    def converted(self) -> bool:
        return self.squashfs is not None

    @property
    def oci_manifest(self) -> str:
        return self.reference.split("@")[1]

    def matches_target(self, project: str, region: str) -> bool:
        host, owner, _ = self.reference.split("/", 2)
        return host == f"{region}-docker.pkg.dev" and owner == project
