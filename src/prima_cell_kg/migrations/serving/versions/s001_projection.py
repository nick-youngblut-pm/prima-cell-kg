"""Private, single-snapshot serving projection."""

from prima_cell_kg.schema import apply_sql

revision = "s001_projection"
down_revision = "s000_base"


def upgrade() -> None:
    apply_sql("001_projection.sql")


def downgrade() -> None:
    raise NotImplementedError
