# Descriptive consensus for a frozen snapshot

The consensus tables start at `w009_consensus`. For current snapshots,
explicitly apply and verify the working head `w011_report_coverage` under
the working migration owner before building. Use the trusted builder
and a private [frozen snapshot](snapshots.md) with scoring version
`descriptive-v1`. The builder needs full read access to the selected working
inputs and the working revision, plus `SELECT` and `INSERT` on
`kg.consensus` and `kg.consensus_input`. Keep both tables and the
`kg.consensus_fraction` view private. The exporter only reads these objects.

```python
from prima_cell_kg.consensus import build_consensus, verify_consensus
from prima_cell_kg.snapshot import verify_lineage

results = build_consensus(db, snapshot_id)

with db.transaction():
    db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    db.execute("SET LOCAL row_security = off")
    verify_lineage(db, snapshot_id)
    verify_consensus(db, snapshot_id)
    # Read the selected rows for export in this same transaction.
```

Use an idle connection for this example. The builder serializes writers per
snapshot. A replay compares the complete stored population, including group
assignments and input digests. Digests bind the resolved samples even for
reports without a group ID. Any mismatch fails without filling gaps.
Keep the original results and freeze a new snapshot when changing inputs.
The [evidence loader limits](grouping.md) apply. Scoring sets transaction-local
row security to fail on filtering and supplies a 30-second statement timeout
if disabled.

**A successful replay grants no access.** It checks frozen membership and
direct source pins. Export must also verify current rights and both complete
lineages with `verify_lineage`. Publication requires its own current checks.

## Synthetic scoring rule

Score observed `regulates` reports with an explicit pass under `assay-v1`,
an activity readout, known conditions and exact or explicitly independent
scope. A qualified null requires the evidence interval inside the assay's
predefined bounds of −0.1 and 0.1. Refuse the snapshot if eligible reports on
one assertion mix conditions. A report that fails the rule is counted as
excluded and cannot cause this refusal, whatever its readout or conditions.
Keep method-specific estimates and intervals on the evidence.
Inferred effects and hypotheses cannot establish observed effects.

Compare signs only for the exclusive direct binding assay with the same
ordered protein pair, molecular states, exact context, conditions and readout.
A traceable inconclusive report can identify the query but cannot cast a vote.
Without an eligible traceable report of its own, a claim receives no opposing
votes. Check the opposite claim for contrary evidence even when the fractions
are undefined.

Determine [independence](grouping.md) over matched signs together. This keeps
the same sample partition for both signs. For example, an inconclusive or
qualified null result for one sign on sample A withholds a pooled result
on A and B for the other sign. Neither result can establish opposition.

Transfer support as opposition. If reports on the same samples dispute that
support, count one unresolved group on its own claim. For the other claim,
the disputed support still conflicts with support or a qualified null on
the same samples. Count that group once as unresolved. Otherwise exclude
the disputed support from the other claim. Never reverse a null.

For example, suppose the same samples yield a qualified null for activation
and support for inhibition. Activation has one unresolved group. Inhibition
keeps its support and lists the null as `comparison_only`. Read both claims
to see the disagreement.

## Reading counts

- Eligible counts independent groups, including inconclusive groups.
  Informative counts support, opposition and qualified nulls. Voting adds
  unresolved groups, each counted once.
- Divide each voting count by voting. A zero denominator gives four undefined
  fractions. These descriptive fractions have no probability calibration.
  Source reporting capabilities are unknown for this synthetic version.
  Replication remains unassessed with fewer than two informative groups.
- Unknown independence, including publication-only coverage, and overlapping
  reports have separate report counts. `sensitivity_low` and
  `sensitivity_high` bound how many more independent estimates those
  reports could add to the claim, from none to one each. The bounds never
  enter eligible or voting. Unknown independence appears only
  under the report's own sign. Read both claims to check this coverage.
  Excluded counts authorized reports withheld by the scoring rule.
  Reports removed before the freeze are counted only in the owner's
  [audit table](snapshots.md#build-and-consume), never in a release.
- Traceable opposite reports considered for independence that do not report
  support appear as `comparison_only`. They enter the input count and digest
  only. These rows, unknown origins, overlaps and exclusions have no voting
  stance or group ID.
