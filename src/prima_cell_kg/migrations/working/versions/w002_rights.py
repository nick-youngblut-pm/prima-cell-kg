"""Index the immutable rights ledger for upstream lookup."""

from alembic import op

revision = "w002_rights"
down_revision = "w001_base"


def upgrade() -> None:
    op.create_index(
        "source_release_upstream",
        "source_release",
        ["upstream_ids"],
        postgresql_using="gin",
    )


def downgrade() -> None:
    raise NotImplementedError
