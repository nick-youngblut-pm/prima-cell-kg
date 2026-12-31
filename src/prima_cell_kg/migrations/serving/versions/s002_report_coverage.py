"""Show readers the technical record and confounding state of each report."""

from prima_cell_kg.schema import apply_sql

revision = "s002_report_coverage"
down_revision = "s001_projection"


def upgrade() -> None:
    apply_sql("002_report_coverage.sql")


def downgrade() -> None:
    raise NotImplementedError
