"""Record calibration custody and outcome. Only the latest pass is usable."""

from prima_cell_kg.schema import apply_sql

revision = "p004_calibration"
down_revision = "p003_control_lock"


def upgrade() -> None:
    apply_sql("004_calibration.sql")


def downgrade() -> None:
    raise NotImplementedError("Preserve failed and invalidated calibrations")
