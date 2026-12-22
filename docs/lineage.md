# Trace an artifact to its observations

The working graph records where a report came from. A mirror, reanalysis
or pooled fit retains its inputs. Reading a trace grants no permission to
use the artifact. Keep these records and queries restricted to trusted
writers and auditors with full visibility, including read access to
`public.alembic_working`.

## Load a complete graph

Use an existing PostgreSQL database and the working migration role.
`prima_cell_kg.lineage.install_lineage(connection)` guarantees at least
`w005_lineage` and verifies the installed revision. It follows `w004_context` and
uses the [rights ledger](rights.md) in `public`. Restore a previous database
if you need to revert. The migration has no destructive downgrade.
The identity, context, lineage and [evidence](grouping.md) installers all
preserve newer packaged working revisions. Use `READ COMMITTED` for context writes. They share the migration
lock through the end of the transaction.

1. Supply namespaced study and sample accessions and publication identifiers.
   Seal the sample set by declaring its size and inserting all sample links
   in the same transaction as the experiment. Record `unpublished` or
   `unknown` as the initial status before linking papers. Append publication
   links as they become known. A publication may describe several experiments
   and an experiment may appear in several publications.
   `kg.experiment_publication_status` reports `linked` once a link exists.
2. Pin each original and result in `source_release`, including all direct
   inputs exactly once. Set `lineage_complete` to true only after verifying
   the complete list. Stage unresolved manifests separately. Ledger rows
   are immutable and `kg.artifact` rejects incomplete ones. Insert parents
   first in both the ledger and the graph. Use the ledger artifact ID as
   `kg.artifact.stable_id`. Each primary artifact references a dataset
   version and declares its experiment
   count. Insert those `kg.artifact_experiment` links in the same transaction.
   Keep the dataset manifest digest separate from each file digest.
   For an original reference file, set `origin_kind` to `reference` and
   the experiment count to zero. A reference supplies no observation.
3. For each output, record an analysis run with the workflow run ID, method
   version, code revision, configuration and container digests and applicable
   seed. Outputs from the same workflow can share a workflow run ID. Set
   `origin_kind` to `derived` and `run_id` to that analysis run. Declare zero
   direct experiments. PostgreSQL derives its edges from the immutable
   ledger. Each parent must have a
   smaller local ID than its child. This invariant also holds during concurrent
   inserts. Preserve this order on restore. For a mirror, record the
   actual retrieval or verification run. Keep an external reanalysis in
   staging if its execution metadata is missing. Never invent digests.
4. In `kg.assertion_artifact`, pair the report locator with `reporting_id`,
   the exact ledger release containing the report. Link the assertion to
   the origin or result through `artifact_id`. Assess rights separately
   for the reporting release and the traced artifact. A proposition by
   itself carries no evidence. A link to a reference alone supplies no
   experimental support.
   Keep unresolved inputs in staging. Check deferred constraints before
   accepting the batch and recheck current rights before use.

## Audit changes

Set a statement timeout on the connection. Call
`trace_artifacts(connection, "mixed")` to return the exact version and SHA-256
of every input and the output itself. Shared ancestors occur once. Pass
`descendants=True` to find affected outputs registered in `kg.artifact`.
Both directions default to a maximum of 1,000 artifacts
including the seed. Unknown inputs, filtered visibility or an oversized
closure fail the query. Treat any error as a hold. For a widely reused
input, trusted auditors may retry with a larger `descendant_limit` within
the approved resources and query timeout. Upstream rights limits still apply.

Reporting releases may exist only in the ledger and may have incomplete
lineage. Audit them and any other ledger-only children separately. Follow
`public.source_release.upstream_ids` in reverse at each step and resolve
`kg.assertion_artifact.reporting_id`. Hold incomplete reports and their
dependents. A graph trace alone cannot clear an exclusion.

Record exclusions in `kg.artifact_exclusion` against the policy digest.
For new bytes or a new release version, insert a new artifact and append
an `artifact_supersession` link from the old ID to the newer one. For
incorrect experiments or inputs on unchanged bytes at the same version,
[record a suspended decision](rights.md#record-the-evidence), record the
exclusion and hold all descendants pending a reviewed migration.
Snapshot builders must resolve aliases, overlaps and exclusions, recompute
the affected closure for each candidate, freeze membership and recompute
consensus.
