import hashlib
import json
import re
import shutil
import subprocess
import sys
import tomllib
from dataclasses import replace
from pathlib import Path

import pytest

from containers.probe import probe
from containers.provenance import Conversion
from prima_cell_kg.images import ContainerImage

ROOT = Path(__file__).resolve().parents[1]


def test_cpu_request_and_image_command() -> None:
    request = tomllib.loads((ROOT / "containers/slurm.toml").read_text())
    assert request.keys() == {"sbatch", "srun"}
    # Exact option sets exclude extra mounts, inherited exports, partition and GPUs.
    assert sorted(request["sbatch"]) == sorted(
        [
            "--account=<verified-account>",
            "--qos=<verified-nonpreemptible-qos>",
            "--nodes=1",
            "--ntasks=1",
            "--cpus-per-task=1",
            "--time=00:05:00",
            "--mem=512M",
            "--no-requeue",
            "--export=NIL",
            "--comment=<persisted-attempt-id>",
            "--chdir=<restricted-attempt-dir>",
            "--output=<restricted-attempt-dir>/job-%j.out",
            "--error=<restricted-attempt-dir>/job-%j.err",
        ]
    )
    dockerfile = (ROOT / "Dockerfile").read_text()
    assert re.findall(r"^FROM (.*)", dockerfile, re.MULTILINE) == [
        "python@sha256:139b4d7d7a59d354cc889099e972f4b3e1652b71ee03209024e74c76660d8ac7 AS runtime",
        "runtime AS build",
        "runtime",
    ]
    assert "uv sync --locked --no-dev --no-editable" in dockerfile
    command = ["/opt/app/.venv/bin/python", "-I", "-B", "/opt/probe.py"]
    assert dockerfile.splitlines()[-1] == "CMD " + json.dumps(command)
    assert request["srun"] == [
        "--export=NONE",
        "--container-image=<verified-absolute-squashfs-path>",
        "--container-readonly",
        "--no-container-mount-home",
        "--no-container-remap-root",
        "--no-container-entrypoint",
        "--container-mounts=<restricted-attempt-dir>/probe:/work:rw",
        "--container-workdir=/work",
        *command,
    ]


def test_checkpoint_and_resume(tmp_path: Path) -> None:
    assert probe(tmp_path) == "checkpoint written"
    checkpoint = tmp_path / "checkpoint"
    assert checkpoint.read_bytes() == b"v1 10\n"
    fresh = tmp_path / "next-attempt"
    fresh.mkdir()
    staged = shutil.copyfile(checkpoint, fresh / "checkpoint")
    assert sha(staged.read_bytes()) == sha(checkpoint.read_bytes())
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "from pathlib import Path; import sys; from containers.probe import probe; "
                "print(probe(Path(sys.argv[1])))"
            ),
            str(fresh),
        ],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.strip() == "sum=55"
    checkpoint.write_bytes(b"v1 1")
    with pytest.raises(ValueError, match="Invalid checkpoint"):
        probe(tmp_path)
    assert checkpoint.read_bytes() == b"v1 1"


def sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def test_conversion_requires_exact_artifacts(tmp_path: Path) -> None:
    manifest = tmp_path / "manifest"
    recipe = tmp_path / "recipe"
    squashfs = tmp_path / "image"
    manifest.write_bytes(b"platform")
    recipe.write_bytes(b"tool and settings")
    squashfs.write_bytes(b"converted")
    reference = "region-docker.pkg.dev/example/registry/probe@" + sha(b"platform")
    image = ContainerImage(reference, sha(b"tool and settings"), sha(b"converted"))
    record = Conversion(image)

    def verify(approved: str) -> None:
        assert (
            record.verify(
                approved_reference=approved,
                manifest=manifest,
                recipe=recipe,
                squashfs=squashfs,
            )
            == image
        )

    verify(reference)
    unrelated = Conversion(
        replace(image, reference=reference.replace("probe@", "other@"))
    )
    with pytest.raises(ValueError, match="OCI manifest mismatch"):
        unrelated.verify(
            approved_reference=reference,
            manifest=manifest,
            recipe=recipe,
            squashfs=squashfs,
        )
    for wrong in ("latest", sha(b"index")):
        with pytest.raises(ValueError):
            verify(wrong)
    for path in (manifest, recipe, squashfs):
        original = path.read_bytes()
        path.write_bytes(original + b"!")
        with pytest.raises(ValueError):
            verify(reference)
        path.write_bytes(original)
    squashfs.unlink()
    with pytest.raises(FileNotFoundError):
        verify(reference)
