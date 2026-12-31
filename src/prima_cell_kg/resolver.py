"""Resolve a published release or snapshot ID to its serving copy.

The working builder cannot publish, and a ready copy is only technically usable.
A name resolves only if the protected publication history holds that exact
release, snapshot and manifest and the catalog lists a ready generation. The
result grants no access. The caller still checks purpose, audience and rights.
"""

from dataclasses import dataclass
from datetime import datetime

from psycopg.pq import TransactionStatus
from psycopg.rows import class_row

from prima_cell_kg.schema import Database, verify_revision


@dataclass(frozen=True)
class Location:
    release_id: str
    snapshot_id: str
    manifest_sha256: str
    policy_sha256: str
    audience: str
    purpose: str
    access_tier: str
    generation: int
    instance_name: str
    database_name: str
    schema_name: str | None
    isolation: str
    workload_identity: str
    reader_role: str
    serving_revision: str
    verified_at: datetime


def resolve(
    db: Database, *, release_id: str | None = None, snapshot_id: str | None = None
) -> Location:
    """Look up exactly one ID. Every refusal reads the same to hide drafts."""
    if (release_id is None) == (snapshot_id is None):
        raise ValueError("Expected one release or snapshot ID")
    # An older transaction snapshot could still list a retired copy as ready.
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("Resolve needs an idle connection")
    with db.transaction(), db.cursor(row_factory=class_row(Location)) as cursor:
        db.execute("SET LOCAL row_security = off")
        verify_revision(db, "working")
        verify_revision(db, "protected")
        cursor.execute(
            """
            SELECT g.release_id, g.snapshot_id, g.manifest_sha256, g.policy_sha256,
                   g.audience, g.purpose, g.access_tier, g.generation, g.instance_name,
                   g.database_name, g.schema_name, g.isolation, g.workload_identity,
                   g.reader_role, g.serving_revision, g.verified_at
            FROM snapshot_catalog.ready_generation g
            WHERE (g.release_id = %s OR g.snapshot_id = %s) AND EXISTS (
                SELECT FROM rehearsal.history h
                WHERE h.release_id = g.release_id AND h.snapshot_id = g.snapshot_id
                  AND h.manifest = g.manifest_sha256
            )
            """,
            (release_id, snapshot_id),
        )
        location = cursor.fetchone()
    if location is None:
        raise LookupError("No available release or snapshot")
    return location
