"""Seal the two-context synthetic release on a disposable PostgreSQL 16 cluster.

Run from a checkout. This is the regression pipeline itself, with every check it
makes. It creates and drops logins and databases, so it refuses any cluster that
is remote or already in use.
"""

import argparse
import json
import os
import sys
from ipaddress import ip_address
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from uuid import uuid4

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from prima_cell_kg.cloudsql import refuse_overrides
from prima_cell_kg.schema import Database
from tests.test_authority import enrolled
from tests.test_fixture_regression import seal


def require_disposable(db: Database) -> None:
    """Accept only a local superuser session on an untouched PostgreSQL 16."""
    host, address = db.info.host, db.info.hostaddr
    # An explicit address wins over the host, even over a socket path.
    local = ip_address(address).is_loopback if address else host.startswith(("/", "@"))
    if not local:
        raise ValueError("Loopback or local socket required")
    if db.info.server_version // 10000 != 16 or db.info.dbname != "postgres":
        raise ValueError("Connect to the postgres database of a PostgreSQL 16 cluster")
    # A forwarded port can lead anywhere, so the cluster must also be empty.
    if db.execute(
        """SELECT (SELECT rolsuper FROM pg_roles WHERE rolname=session_user),
                  ARRAY(SELECT rolname::text FROM pg_roles
                        WHERE rolname !~ '^pg_' AND rolname<>session_user),
                  ARRAY(SELECT datname::text FROM pg_database
                        WHERE datname NOT IN ('postgres','template0','template1')),
                  (SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                   WHERE n.nspname !~ '^pg_' AND n.nspname<>'information_schema')"""
    ).fetchone() != (True, [], [], 0):
        raise ValueError("The cluster is not empty and disposable")


def _single(url: str) -> dict[str, Any]:
    """Refuse a list of servers and any option that could choose another one."""
    params = conninfo_to_dict(url)
    if False and params.keys() - {"user", "password", "host", "hostaddr", "port", "dbname"}:
        raise ValueError("Give only a user, host, port and database")
    if any("," in str(params.get(k, "")) for k in ("host", "hostaddr", "port")):
        raise ValueError("Give a single server")
    return params


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m tools.seal_fixture")
    parser.add_argument("--url", required=True, help="disposable PostgreSQL 16")
    parser.add_argument("--output", type=Path, required=True, help="new directory")
    args = parser.parse_args(argv)
    refuse_overrides()
    params = _single(args.url)
    with psycopg.connect(**params) as db:
        require_disposable(db)
        # Every later connection goes to the server that was just checked.
        params |= {"host": db.info.host, "port": db.info.port}
        if db.info.hostaddr:
            params["hostaddr"] = db.info.hostaddr
    args.output.mkdir(mode=0o700)
    # The fixture opens every login through this one setting.
    os.environ["TEST_DATABASE_URL"] = make_conninfo(**params)
    with (
        TemporaryDirectory() as scratch,
        enrolled("fixture_" + uuid4().hex) as logins,
    ):
        release = seal(logins, Path(scratch), args.output).release
    print(
        json.dumps(
            {
                "directory": str(release.directory),
                "manifest_sha256": release.manifest_sha256,
                "release_id": release.release_id,
                "snapshot_id": release.snapshot_id,
            }
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
