"""Pin the package reader to the two-context regression snapshot."""

from prima_cell_kg import reader
from prima_cell_kg.reader import Origin, Result, Snapshot
from prima_cell_kg.schema import Database

RELEASE = "two-context-release"
SNAPSHOT = "two-context-default"
PIN = Snapshot(SNAPSHOT, RELEASE, "team")

__all__ = ["PIN", "RELEASE", "SNAPSHOT", "Origin", "Result", "lineage", "lookup"]


def lookup(db: Database, source: str, scope: str) -> tuple[Result, ...]:
    return reader.lookup(db, PIN, source, scope)


def lineage(db: Database, claim: Result) -> tuple[Origin, ...]:
    return reader.lineage(db, PIN, claim)
