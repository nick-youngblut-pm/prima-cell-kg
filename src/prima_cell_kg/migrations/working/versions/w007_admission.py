"""Append accepted evidence versions and separate rejection receipts."""

from prima_cell_kg.schema import apply_sql

revision = "w007_admission"
down_revision = "w006_evidence"


def upgrade() -> None:
    apply_sql("007_admission.sql")


def downgrade() -> None:
    raise NotImplementedError("Admission history is append-only")
