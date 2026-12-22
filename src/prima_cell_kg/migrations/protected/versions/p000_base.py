"""Baseline for the protected history."""

revision = "p000_base"
down_revision = None


def upgrade() -> None:
    """Establish the revision table before the first schema addition."""


def downgrade() -> None:
    raise NotImplementedError
