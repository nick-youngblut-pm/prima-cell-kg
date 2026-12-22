# Trace an artifact to its observations

The working graph records where a report came from. A mirror, reanalysis
or pooled fit retains its inputs. Reading a trace grants no permission to
use the artifact. Keep these records and queries restricted to trusted
writers and auditors with full visibility, including read access to
`public.alembic_working`.

## Load a complete graph

Use an existing PostgreSQL database and the working migration role.
`prima_cell_kg.lineage.install_lineage(connection)` runs Alembic through
`w005_lineage` and verifies that revision. It follows `w004_context` and
uses the [rights ledger](rights.md) in `public`. Restore a previous database
if you need to revert. The migration has no destructive downgrade.

1. Supply namespaced study and sample accessions and publication identifiers.
   For each experiment, declare the number of samples and publications.
   Insert both link sets in the same transaction. Use `unpublished` or
   `unknown` when no paper is linked. A publication may describe several
   experiments and an experiment may appear in several publications.
2. Pin each original and result in `source_release`, including all direct
   inputs exactly once. Insert parents first in both the ledger and the
   graph. Use the ledger artifact ID as `kg.artifact.stable_id`. Each
   primary artifact references a dataset version and declares its experiment
   count. Insert those `kg.artifact_experiment` links in the same transaction.
   Keep the dataset manifest digest separate from each file digest.
3. For each output, record an analysis run with the workflow run ID, method
   version, code revision, configuration and container digests and applicable
   seed. Outputs from the same workflow can share a workflow run ID. Set
   `run_id` on the artifact and declare zero direct experiments. PostgreSQL
   derives its edges from the immutable ledger. Each parent must have a
   smaller local ID than its child. This invariant also holds during concurrent
   inserts. Preserve this order on restore.
4. Link a report locator to its assertion and artifact in
   `kg.assertion_artifact`. A proposition by itself carries no evidence.
   Keep unresolved inputs in staging. Check deferred constraints before
   accepting the batch and recheck current rights before use.

## Audit changes

Set a statement timeout on the connection. Call
`trace_artifacts(connection, "mixed")` to return the exact version and SHA-256
of every input and the output itself. Shared ancestors occur once. Pass
`descendants=True` to follow dependencies from an excluded input to every
affected result. Unknown inputs, filtered visibility or an oversized
closure fail the query. Treat any error as a hold.

Record exclusions in `kg.artifact_exclusion` against the policy digest.
Recompute the affected closure for each candidate. For a corrected or
recomputed result, insert a new artifact and append an
`artifact_supersession` link from the old ID to the newer one. Neither
event changes the old trace. Snapshot builders must still resolve aliases,
overlaps and exclusions, freeze membership and recompute consensus.
