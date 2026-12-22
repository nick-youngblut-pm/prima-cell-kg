"""Install the baseline graph vocabulary and identity constraints."""

from prima_cell_kg.schema import Database, ensure_working


def install_identity(connection: Database) -> None:
    """Upgrade an empty or rights-only working target to the identity revision."""
    ensure_working(connection, "w003_identity")
