"""Synthetic import and checkpoint probe. Only run in a dedicated writable volume."""

import os
from pathlib import Path

import psycopg

import prima_cell_kg


def probe(directory: Path, *, first: bool = False) -> str:
    """Verify a known partial sum before completing it in a fresh process.

    The first phase refuses a used volume, so it can only write.
    """
    checkpoint = directory / "checkpoint"
    if first and any(directory.iterdir()):
        raise ValueError("The volume is not empty")
    expected = f"v1 {sum(range(1, 5))}\n".encode()
    if not checkpoint.exists():
        with checkpoint.open("xb") as stream:
            stream.write(expected)
        return "checkpoint written"

    saved = checkpoint.read_bytes()
    if saved != expected:
        raise ValueError("Invalid checkpoint")
    partial = int(saved.split()[1])
    return f"sum={partial + sum(range(5, 11))}"


def report(result: str, outputs: Path) -> None:
    """Hand the final result to the job service, where it collects outputs."""
    if result.startswith("sum=") and outputs.is_dir():
        with (outputs / "result").open("x") as stream:
            stream.write(result)


if __name__ == "__main__":
    final = probe(Path("/work"), first="PROBE_FIRST" in os.environ)
    report(final, Path("/var/outputs"))
    print(prima_cell_kg.__name__, psycopg.__version__, final)
