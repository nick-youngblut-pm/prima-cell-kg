"""Synthetic import and checkpoint probe. Only run in a dedicated writable volume."""

from pathlib import Path

import psycopg

import prima_cell_kg


def probe(directory: Path) -> str:
    """Verify a known partial sum before completing it in a fresh process."""
    checkpoint = directory / "checkpoint"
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


if __name__ == "__main__":
    print(prima_cell_kg.__name__, psycopg.__version__, probe(Path("/work")))
