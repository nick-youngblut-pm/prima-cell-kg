# prima-cell-kg

A standalone Python package for context-specific associations and evidence.

See [offline operational reports](docs/operations.md) for telemetry, cost
and release comparison inputs and their limits.

The [offline schedule rehearsal](docs/unattended.md) can request manual
review of a synthetic release. Only the [restricted publisher](docs/promotion.md)
can change the rehearsal pointer. PostgreSQL tests run only in GitHub Actions.

See the [two-context regression](docs/fixture-regression.md) for the synthetic
release, restore and restricted Python reader checks.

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

The [protected accounting](docs/authority.md), private database, development
provisioning and restore grant tests run only in GitHub Actions. A local
pass skips ledger, role selection, maintenance access and reader grant
checks. The [development bootstrap](development/README.md#restricted-database-script)
requires independent Cloud SQL verification even if both synthetic
bootstrap modes pass.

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

See [restricted checkpoint storage](docs/checkpoint-storage.md) for conditional
writes, recovery holds and synthetic readback tests.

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

## Development infrastructure

[Adopt existing dedicated resources with Terraform](infrastructure/README.md)
using a private inventory and a reviewed import-only plan.

## PostgreSQL schema revisions

[Plan development access and provision an empty database](development/README.md)
separately from schema migration. Live use remains on hold. The migration API
requires a psycopg connection at `READ COMMITTED` isolation. It runs packaged, forward-only
Alembic revisions using SQLAlchemy 2.x and the PostgreSQL dialect. It
generates SQL from the current revision to the requested revision, then
applies it and verifies the result in one transaction. An outer transaction
remains the caller's responsibility. No credentials enter Alembic.

```python
from prima_cell_kg.schema import upgrade, verify_revision

# Run as the working schema owner on an existing, approved database.
revision = upgrade(connection, "working")
verify_revision(connection, "working", revision)
```

- Select `working`, `protected` or `serving` explicitly. Each has a separate
  revision table in `public` by default. A custom rights ledger tracks its own
  working revision in its selected namespace. For [development](development/README.md),
  co-locate working and [protected](docs/authority.md) histories in one fresh
  private database under separate NOLOGIN owners. One development
  administrator can select all four roles.
  Live accounting still requires independent authorization and verification.
  Use an empty, separate database for serving. Its reader only
  checks compatibility. Never run migrations from a reader.
- Only a designated administrator runs the protected history. Outside the
  restricted development script, supply
  `protected_admin` from independent configuration. The helper requires
  matching session and current roles. Restrict PostgreSQL creation rights,
  table ownership and migration access separately. Keep the search path and
  schema owners trusted. The supplied name alone cannot authorize an actor.
- Keep the revision files and their SQL resources immutable. Add a revision
  under `src/prima_cell_kg/migrations/<target>/versions/` for each change.
  Include a seeded upgrade check and run the complete PostgreSQL suite.
  Record each returned revision separately from file format and reader
  versions. Never stamp an unmanaged database as migrated. Rebuild disposable
  targets from scratch and hold any existing data for reviewed reconciliation.

CI uses a disposable cluster. Its setup login creates and drops isolated
test databases. The tests build each history, verify the revision, replay
upgrades and reject incompatible versions. The initial working upgrade
starts with a seeded rights ledger and checks preserved records, constraints
and the new index. Until a release exists, the other histories start at
their empty baselines. When shipping a release, pin its revisions for the
next upgrade test.

## Independent evidence review

[Trace artifacts](docs/lineage.md) and [count independent reports](docs/grouping.md)
before comparing support for a claim.

[Reproduce a synthetic review](docs/evidence_review.md) and verify batch and
individual decisions against protected verdicts. For new code, also
[verify the adapter and its known answer](docs/adapter-validation.md).
These offline checks grant no admission.

[Freeze a private default snapshot](docs/snapshots.md), then
[compute consensus](docs/consensus.md) and
[rehearse export and restore offline](docs/export.md). These synthetic
steps grant no reader access.

## Synthetic review calibration

See [synthetic review calibration](docs/calibration.md) to rehearse sampling
and measure errors on deliberately incorrect examples. These results never
authorize promotion.
