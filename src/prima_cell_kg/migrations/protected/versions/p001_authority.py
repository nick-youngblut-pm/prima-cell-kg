"""Install protected approvals, reviews and accounting."""

from prima_cell_kg.schema import apply_sql

revision = "p001_authority"
down_revision = "p000_base"


def upgrade() -> None:
    apply_sql("001_authority.sql")


def downgrade() -> None:
    raise NotImplementedError("Protected accounting history must be preserved")
