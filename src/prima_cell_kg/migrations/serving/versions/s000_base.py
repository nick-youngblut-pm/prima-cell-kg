"""Baseline for the serving history."""

revision = "s000_base"
down_revision = None


def upgrade() -> None:
    """Establish the revision table before the first schema addition."""


def downgrade() -> None:
    raise NotImplementedError
