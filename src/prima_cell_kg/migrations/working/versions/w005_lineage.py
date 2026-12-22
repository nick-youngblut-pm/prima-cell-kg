"""Track observations and immutable artifact dependencies."""

from prima_cell_kg.schema import apply_sql

revision = "w005_lineage"
down_revision = "w004_context"
branch_labels = None
depends_on = None


def upgrade() -> None:
    apply_sql("005_lineage.sql")


def downgrade() -> None:
    raise NotImplementedError("Restore a previous database to revert lineage history")
