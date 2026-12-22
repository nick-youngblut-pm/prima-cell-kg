"""Bind assertion scopes to normalized biological contexts.

Before upgrading, check SELECT DISTINCT scope_id FROM kg.assertion. Any
rows block this revision. Preserve that database and its immutable claims.
In a separately reviewed migration, reconcile each scope with its source,
upgrade a fresh target before loading assertions, then load the contexts
and replay the assertions. Compare stable IDs, scope bindings and counts
against the original before switching targets.
"""

from prima_cell_kg.schema import apply_sql

revision = "w004_context"
down_revision = "w003_identity"


def upgrade() -> None:
    apply_sql("004_context.sql")


def downgrade() -> None:
    raise NotImplementedError("Context identities cannot be discarded")
