import os
import subprocess
from collections.abc import Iterator
from time import monotonic, sleep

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


@pytest.fixture(scope="session")
def creator_dsn() -> Iterator[str]:
    """The normal CI cluster names its superuser postgres. Leave it untouched."""
    if os.getenv("GITHUB_ACTIONS") != "true":
        pytest.skip("CI cluster only")
    image = "postgres@sha256:13549a9e842d6c688c77087e518976f54fa998fb961eeb642e9f86ff0af27caa"
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "-d",
            "--pull=never",
            "--log-driver=none",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_HOST_AUTH_METHOD=trust",
            "-e",
            "POSTGRES_USER=ci_bootstrap",
            "-e",
            "POSTGRES_DB=postgres",
            image,
        ],
        text=True,
    ).strip()
    try:
        addr = subprocess.check_output(
            ["docker", "port", container, "5432/tcp"], text=True
        ).strip()
        assert addr.startswith("127.0.0.1:")
        dsn = f"postgresql://ci_bootstrap@{addr}/postgres"
        deadline = monotonic() + 60
        while True:
            try:
                with psycopg.connect(dsn, connect_timeout=2):
                    break
            except psycopg.OperationalError:
                if monotonic() >= deadline:
                    raise
                sleep(0.5)
        yield dsn
    finally:
        subprocess.run(
            ["docker", "stop", container], check=True, stdout=subprocess.DEVNULL
        )
