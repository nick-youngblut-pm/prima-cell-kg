"""Bind assertion scopes to normalized biological contexts.

Before upgrading, check SELECT DISTINCT scope_id FROM kg.assertion. Any
rows require a separately reviewed migration that reconciles each scope
against its source records before enabling this foreign key. Keep the
database at the identity revision until that migration is available.
"""

from prima_cell_kg.schema import apply_sql

revision = "w004_context"
down_revision = "w003_identity"


def upgrade() -> None:
    apply_sql("004_context.sql")


def downgrade() -> None:
    raise NotImplementedError("Context identities cannot be discarded")
