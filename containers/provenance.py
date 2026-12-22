"""Offline byte checks for a trusted private conversion record."""

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return "sha256:" + hashlib.file_digest(stream, "sha256").hexdigest()


@dataclass(frozen=True)
class Conversion:
    """One conversion of a platform manifest, bound to its exact recipe and output."""

    oci_manifest: str
    recipe: str
    squashfs: str

    def verify(
        self,
        *,
        approved_oci: str,
        manifest: Path,
        recipe: Path,
        squashfs: Path,
    ) -> None:
        """Compare local bytes with independently retained digests, without converting."""
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", approved_oci):
            raise ValueError("Expected a pinned platform manifest digest")
        if self.oci_manifest != approved_oci or digest(manifest) != approved_oci:
            raise ValueError("OCI manifest mismatch")
        if digest(recipe) != self.recipe:
            raise ValueError("Conversion recipe mismatch")
        if digest(squashfs) != self.squashfs:
            raise ValueError("SquashFS mismatch")
