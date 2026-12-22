import os
from collections.abc import Iterator

import psycopg
import pytest


@pytest.fixture
def db() -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    """Use only the explicitly supplied disposable test database."""
    dsn = os.environ.get("TEST_DATABASE_URL")
    if not dsn:
        pytest.fail("Set TEST_DATABASE_URL or select -m 'not postgres'")
    with (
        psycopg.connect(dsn) as connection,
        connection.transaction(force_rollback=True),
    ):
        yield connection
