"""Keep admission locks under their respective schema owners."""

from prima_cell_kg.schema import apply_sql

revision = "w010_admission_lock"
down_revision = "w009_consensus"


def upgrade() -> None:
    apply_sql("010_admission_lock.sql")


def downgrade() -> None:
    raise NotImplementedError("Preserve independent ownership")
