# Two-context release regression

The [synthetic source](../tests/fixtures/evidence.toml) and the
[hand-counted answers](../tests/fixtures/expected.toml) are independent
inputs. Keep the answer key out of source interpretation and ingestion.
A single experiment may appear in several reports. A single paper may
describe several experiments.

## Reproduce the checks

Use a clean checkout and the [locked setup](../README.md#clean-setup).
The ordinary unit suite checks the source, grouping, review and image
contracts. The [database regression](../tests/test_fixture_regression.py)
runs in GitHub Actions on disposable PostgreSQL 16 because it creates
databases and test logins. The workflow installs the built package, checks
empty targets and seeded upgrades, and runs all PostgreSQL tests. A local
unit pass leaves this integration check pending.

1. [Prepare](../tests/fixture_ingest.py) one synthetic file per report,
   preserve its reporting release and pin its observation or derivation
   separately. Each traceable experiment has one sample in this fixture.
   Record the selected experiments and sample count for each result. Keep
   the sample count unknown for paper-only mentions and verify that no
   experiments are selected even when the paper has several known inputs.
   Apply the working and protected Alembic histories. The
   disposable test database holds both schemas so the admission transaction
   can check both. A deployment needs separately administered controls.
2. Verify a synthetic registry manifest, conversion recipe and SquashFS
   digest against the Slurm and Batch probe records. Pin that same image
   on every reviewed run and reject a changed manifest digest.
   Stage the signed claims. Reject an ambiguous endpoint and a missing
   sign. Use the accountant login to reserve separate synthetic units
   for code and evidence review. Replay each reservation and check the
   pending balance. Both reservations must precede the verdicts and the
   simulated receipts must follow them. Verify the settled balance.
   Reconstruct the one row selected in every batch from the pinned
   source. Invert its sign and require the inspection to catch the change.
   Simulated comparisons alone cannot admit data. Check the code and
   evidence verdicts through separate producer, approver and reviewer
   logins and replay the accepted batch.
3. Allow synthetic processing of the restricted input but withhold export.
   Freeze default membership and recompute consensus. Check that the direct
   report and the derivative with mixed parents are absent. A reporting
   release cannot confer rights on an observation, or the reverse.
   Reconstruct the required review scopes from the frozen membership.
   Require a retained review for every included batch and reject extra
   reviews for excluded batches. This comparison grants no approval.
4. Export the sealed projection. Recheck both source histories and
   the required reviews before restoring it again from the manifest and
   Parquet files into a second empty database using the serving migration
   and PostgreSQL `COPY`. Verify the files and private tables before
   granting reader access. Compare the immutable release descriptors and
   read both databases as restricted readers. Compare each restored
   confidence interval and equivalence margin to the synthetic source.
   Check that confounded, unconfounded and unassessed technical records
   reach the reader as distinct values.
   Check that the readers cannot query private tables, write the revision
   or connect to the working database.

## Seal the release

`archive` and `restore` need a sealed copy of this release. From a clean
checkout with the locked setup, start a throwaway PostgreSQL 16 that trusts
local connections, such as the pinned container in the
[workflow](../.github/workflows/checks.yml), and run:

```bash
uv run --locked python -m tools.seal_fixture \
    --url postgresql://postgres@127.0.0.1:5432/postgres --output "$SEALED"
```

[The command](../tools/seal_fixture.py) runs the regression pipeline itself,
with all its checks, and prints the release directory and manifest digest.
It creates and drops logins and databases. It accepts only a user, password,
database and one server, and keeps using the address it checked. It refuses a
remote address, another server version and any cluster with other roles, databases or objects. Never
forward a managed instance to a local port for it. `SEALED` must be a new
directory outside the checkout. Record the digest separately for the owner pin.

## Check exact contexts

The [package reader](../src/prima_cell_kg/reader.py) exposes only
`lookup(connection, snapshot, source, scope)` and
`lineage(connection, snapshot, result)`. The caller pins the snapshot,
release and audience. Results are signed and sorted.
The fixture maps its toy proteins to synthetic taxon 1. Both restored
endpoints retain their type and taxon. A changed taxon cannot match the
original lineage.
Lineage distinguishes the version of the observation from the version
of the reporting file. The papers linked to an experiment are separate
from the citation on a report. A paper alone cannot identify a vote.
The default snapshot contains twelve reports and five propositions.

| Source | Target | Context | Sign | Support | Opposition | Qualified null | Unresolved |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| alpha | beta | rest | + | 2 | 1 | 1 | 0 |
| alpha | beta | rest | − | 1 | 2 | 0 | 0 |
| alpha | beta | pulse | + | 0 | 1 | 0 | 1 |
| alpha | beta | pulse | − | 1 | 0 | 0 | 1 |
| beta | gamma | rest | + | 1 | 0 | 0 | 0 |

Counts describe this snapshot. Source coverage for opposition and qualified
nulls is unknown. A single informative experiment leaves replication
unassessed. The mirror and its original contribute one group. The weak interval and
publication-only reports contribute coverage. Conflicting pulse signs
from the same experiment yield one unresolved group. Both reports appear
on each pulse query, with their relative stances reversed. For the negative
rest query the two interval estimates inform grouping only. Neither has a
relative stance or voting group on that query.

## Limits

Keep synthetic logins, fixture verdicts and recovery records confined to
tests. The [image check](../tests/test_batch_handoff.py) compares independent
records for the full registry reference, recipe and SquashFS file. It
cannot demonstrate real worker recovery. Require separate evidence of the
actual conversion and jobs, independent billing, storage denials and a
restricted managed-database reader before reporting deployed success.
No test grants publication or production access.
