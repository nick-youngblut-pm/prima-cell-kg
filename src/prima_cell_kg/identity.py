"""Install the baseline graph vocabulary and identity constraints."""

from prima_cell_kg.schema import Database, ensure_working


def install_identity(connection: Database) -> None:
    """Ensure at least the identity revision, preserving later packaged revisions."""
    ensure_working(connection, "w003_identity")
