"""Install the baseline graph vocabulary and identity constraints."""

from prima_cell_kg.schema import Database, upgrade, verify_revision


def install_identity(connection: Database) -> None:
    """Upgrade an empty or rights-only working target to the identity revision."""
    upgrade(connection, "working", "w003_identity")
    verify_revision(connection, "working", "w003_identity")
