"""Internal artifact traversal for trusted working-graph writers and auditors.

The caller supplies a trusted search path, statement timeout and full visibility.
Never use these whole-graph queries to serve a snapshot or authorize use.
"""

from psycopg import sql
from psycopg.rows import class_row

from prima_cell_kg.rights import MAX_ARTIFACTS, Artifact
from prima_cell_kg.schema import Database, upgrade, verify_ledger


def install_lineage(connection: Database) -> None:
    """Upgrade an existing working database through lineage and verify it."""
    upgrade(connection, "working", "w005_lineage")


def trace_artifacts(
    connection: Database,
    stable_id: str,
    *,
    descendants: bool = False,
    descendant_limit: int = 1000,
) -> tuple[Artifact, ...]:
    """Return exact rights pins, including the seed, once per reachable artifact.

    Follow inputs by default. Reverse traversal locates affected outputs for
    exclusion and reassessment. Never return a truncated closure.
    """
    # The ledger check rejects unknown revisions, including future versions.
    revision = verify_ledger(connection)
    if revision in {"w002_rights", "w003_identity", "w004_context"}:
        raise RuntimeError("The working database needs the lineage revision")
    if type(descendant_limit) is not int or not 1 <= descendant_limit < 2**63 - 1:
        raise ValueError("Invalid descendant limit")
    limit = descendant_limit if descendants else MAX_ARTIFACTS
    source, target = ("child_id", "parent_id")
    if descendants:
        source, target = target, source
    # UNION visits a shared input once. Bound the work before sorting.
    query = sql.SQL(
        """
        WITH RECURSIVE reach(id) AS (
            SELECT id FROM kg.artifact WHERE stable_id = %s
            UNION
            SELECT d.{target} FROM reach r JOIN kg.derivation d ON d.{source} = r.id
        )
        SELECT s.artifact_id, s.release_version, s.file_sha256
        FROM (SELECT id FROM reach LIMIT %s) r
        JOIN kg.artifact a USING (id)
        JOIN public.source_release s ON s.artifact_id = a.stable_id
        WHERE NOT row_security_active('kg.artifact')
          AND NOT row_security_active('kg.derivation')
          AND NOT row_security_active('public.source_release')
          AND NOT row_security_active('public.alembic_working')
          AND (SELECT version_num FROM public.alembic_working) = %s
        ORDER BY s.artifact_id COLLATE "C"
        """
    ).format(source=sql.Identifier(source), target=sql.Identifier(target))
    with connection.cursor(row_factory=class_row(Artifact)) as cursor:
        cursor.execute(query, (stable_id, limit + 1, revision))
        pins = tuple(cursor)
    if not pins:
        raise LookupError("Unknown artifact, incomplete visibility or changed revision")
    if len(pins) > MAX_ARTIFACTS:
        raise ValueError("Artifact traversal exceeds the limit")
    return pins
