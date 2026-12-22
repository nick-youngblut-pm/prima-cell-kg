"""Baseline for the working history."""

from prima_cell_kg.schema import apply_sql

revision = "w001_base"
down_revision = None


def upgrade() -> None:
    apply_sql("002_rights.sql")


def downgrade() -> None:
    raise NotImplementedError
