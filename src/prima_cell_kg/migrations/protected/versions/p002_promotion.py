"""Install the restricted offline publication rehearsal."""

from prima_cell_kg.schema import apply_sql

revision = "p002_promotion"
down_revision = "p001_authority"


def upgrade() -> None:
    apply_sql("002_promotion.sql")


def downgrade() -> None:
    raise NotImplementedError("Preserve the publication history")
