"""Preserve source stances and original observation units."""

from prima_cell_kg.schema import apply_sql

revision = "w006_evidence"
down_revision = "w005_lineage"


def upgrade() -> None:
    apply_sql("006_evidence.sql")


def downgrade() -> None:
    raise NotImplementedError
