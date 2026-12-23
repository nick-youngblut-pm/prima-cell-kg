"""Descriptive consensus over a frozen selection."""

from prima_cell_kg.schema import apply_sql

revision = "w009_consensus"
down_revision = "w008_snapshot"


def upgrade() -> None:
    apply_sql("009_consensus.sql")


def downgrade() -> None:
    raise NotImplementedError
