"""Keep admission locks under their respective schema owners."""

from prima_cell_kg.schema import apply_sql

revision = "p003_control_lock"
down_revision = "p002_promotion"


def upgrade() -> None:
    apply_sql("003_control_lock.sql")


def downgrade() -> None:
    raise NotImplementedError("Preserve independent ownership")
