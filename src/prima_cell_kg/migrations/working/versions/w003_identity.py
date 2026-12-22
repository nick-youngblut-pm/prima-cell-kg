"""Install typed entities, versioned mappings and canonical assertions."""

from prima_cell_kg.schema import apply_sql

revision = "w003_identity"
down_revision = "w002_rights"


def upgrade() -> None:
    apply_sql("003_identity.sql")


def downgrade() -> None:
    raise NotImplementedError
