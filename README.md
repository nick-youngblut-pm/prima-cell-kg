# prima-cell-kg

A standalone Python package for context-specific associations and evidence.

## Clean setup

Install Git and uv 0.13.15. From a fresh checkout, run the commands below.
uv selects Python 3.12 and downloads it if needed.

```sh
uv sync --locked
uv build --no-sources
uv run --locked ruff check
uv run --locked ruff format --check
uv run --locked mypy
uv run --locked pytest -m 'not postgres'
```

## PostgreSQL checks

The [protected accounting](docs/authority.md) checks create separate logins
and a database. They run only in GitHub Actions. A local pass skips those
checks and does not validate the ledger.

Use a disposable local database only. Tests may change schema and roles.
On an isolated development machine with Docker, start PostgreSQL 16 and
wait for it to accept connections. This example trusts local connections
and binds only to loopback. Remove the container after testing.

```sh
(
set -e
docker run -d --rm --name test-db -p 127.0.0.1:5432:5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust \
  postgres@sha256:13549a9e842d6c688c77087e518976f54fa998fb961eeb642e9f86ff0af27caa
trap 'docker stop test-db' EXIT
timeout 60 bash -c 'until docker exec test-db pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done'
TEST_DATABASE_URL=postgresql://postgres@127.0.0.1:5432/postgres uv run --locked pytest -m postgres
)
```

## Public contributions

Use synthetic examples only. Keep credentials, private paths, real datasets,
manifests, reports and run output outside the checkout. Before committing,
inspect the staged diff and run `uv run --locked python tools/public_check.py`. It checks
the Git index for unexpected file types and common sensitive patterns.
This heuristic cannot identify all private content. Review each change
before pushing. CI runs without private inputs, scans captured build and
test output and prints only status. Reproduce failures locally where supported.
Use the disposable CI cluster for protected accounting checks.

The check covers the current index, excluding commit history. Inspect every
commit before sharing a branch. If a credential is exposed, revoke or rotate
it immediately. Removing the line in a later commit leaves the original
value in history.
