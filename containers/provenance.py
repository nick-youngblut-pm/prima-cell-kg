"""Offline byte checks for a trusted private conversion record."""

import hashlib
from dataclasses import dataclass
from pathlib import Path

from prima_cell_kg.images import ContainerImage


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Conversion:
    """One conversion of a platform manifest, bound to its exact recipe and output."""

    image: ContainerImage

    def verify(
        self,
        *,
        approved_reference: str,
        manifest: Path,
        recipe: Path,
        squashfs: Path,
    ) -> ContainerImage:
        """Compare local bytes with independently retained digests, without converting."""
        if (
            self.image.reference != approved_reference
            or digest(manifest) != self.image.oci_manifest
        ):
            raise ValueError("OCI manifest mismatch")
        if digest(recipe) != self.image.recipe:
            raise ValueError("Conversion recipe mismatch")
        if digest(squashfs) != self.image.squashfs:
            raise ValueError("SquashFS mismatch")
        return self.image
