"""Bind reports to technical records inside their claim scope."""

from prima_cell_kg.schema import apply_sql

revision = "w011_report_coverage"
down_revision = "w010_admission_lock"


def upgrade() -> None:
    apply_sql("011_report_coverage.sql")


def downgrade() -> None:
    raise NotImplementedError("Preserve recorded evidence")
