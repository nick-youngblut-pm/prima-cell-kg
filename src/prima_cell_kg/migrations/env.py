"""Generate transactional PostgreSQL SQL for an existing psycopg connection."""

from alembic import context

settings = context.config.attributes
context.configure(
    dialect_name="postgresql",
    dialect_opts={"paramstyle": "named"},
    literal_binds=True,
    version_table=settings["table"],
    version_table_schema=settings["namespace"],
    transactional_ddl=False,
)
context.run_migrations()
