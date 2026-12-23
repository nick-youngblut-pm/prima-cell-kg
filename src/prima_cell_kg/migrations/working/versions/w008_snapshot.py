"""Private release reservations, frozen membership and serving inventory."""

from prima_cell_kg.schema import apply_sql

revision = "w008_snapshot"
down_revision = "w007_admission"


def upgrade() -> None:
    apply_sql("008_snapshot.sql")


def downgrade() -> None:
    raise NotImplementedError("Frozen snapshot history must be preserved")
