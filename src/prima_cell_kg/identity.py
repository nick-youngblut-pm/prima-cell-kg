"""Install the baseline graph vocabulary and identity constraints."""

from importlib.resources import files

import psycopg


def install_identity(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    """Apply once on PostgreSQL 16 as the graph schema owner."""
    script = files("prima_cell_kg").joinpath("migrations", "003_identity.sql")
    with connection.transaction():
        connection.execute(script.read_text(encoding="utf-8"))
