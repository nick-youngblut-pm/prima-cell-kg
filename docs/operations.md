# Offline operational reports

The functions in [operations.py](../src/prima_cell_kg/operations.py) build
restricted reports. Only the output of `telemetry_json` is intended for routine
logs. Keep all other inputs, reports and diagnostics in restricted storage.

## Telemetry

`export_release`, `restore_release` and `promote` each log one record to
`prima_cell_kg.telemetry` at level `INFO`, whether they succeed or fail.
Attach a handler to collect them. None is attached by default. Wrap related
calls in `telemetry_run(run_id)` to tag them with the registered run UUID.
Otherwise each outer call gets a random run ID, which a restore inside a
promotion shares. Logging never changes a stage's result. A failing handler
loses the record, and a stalled one delays the stage by two seconds at most.

`revision_id(kind, digest)` derives the release, snapshot and policy IDs from
the manifest, membership and policy digests, and the software ID from the
installed package files. Use it to look up a known release in the log. The
payload contains the stage, deterministic SHA-256 tags of the
UUID bytes, the released record count, latency in milliseconds and a fixed error class
or null. On failure, pass an explicit `None` for an unresolved release,
snapshot, policy or result count. These appear as JSON null. The run ID remains
required. The software ID is null if the package files cannot be read. Tags support correlation but cannot anonymize
sensitive data. The log holds the `ErrorClass` of an exception and never its
message. Never forward prompts,
evidence, credentials, tracebacks, request dictionaries or exception messages.
Validate actual log routing, field access and retention before enabling a sink.

## Costs

Use one `ReleaseCosts` per published release. Supply non-overlapping amounts
in integer millionths of a US dollar. Attribute model tokens, worker runtime,
database compute, primary storage, backups, snapshot copies and transfers
separately. A confirmed zero is distinct from an unknown amount. Read
`release`, `components` and `total_micro_usd` together. The total stays
unknown until all seven amounts are known.

The independent accountant builds the report from final receipts.

```python
costs = release_costs(
    accountant, release, scopes, Rates(model_unit=..., cpu_second=..., gpu_second=...)
)
saved = costs.encode()
```

List every [accounting scope](authority.md) that produced the release and
pass approved exact rates. Slurm and Union charges form the worker amount.
An amount stays unknown with no receipt, a missing rate, an outstanding
reservation or a held scope. The ledger meters no database, storage,
backup, snapshot or transfer charges, so these stay null until measured
elsewhere. The encoded report names every component, including nulls.
`ReleaseCosts.decode` reads it back and rejects missing fields. Allocate a
scope shared between releases outside this function.

For SDK measurement, use the same component names and units for the costs
attributable to the call window. Record the release, window and call count
separately. Cost per thousand calls requires complete attributed costs and a
positive call count. Allocation of shared charges, billing reconciliation,
spending limits and workload measurements remain external.

## Release comparison

Build each `ReleaseProfile` with `promotion.derive_profile(db, snapshot_id,
release)`. It counts frozen rows only. Each accepted record belongs to one
bucket per distribution.

| Distribution | Bucket |
| --- | --- |
| `source`, `predicate`, `context` | Reporting release, predicate and scope ID |
| `support` | Reported stance |
| `missingness` | `complete` when the scope matches itself exactly, otherwise `missing` |
| `disagreement` | `unanimous`, `mixed` or `no_votes` in the assertion's consensus |
| `coverage` | Review coverage recorded at admission |

`rejected` counts records admitted by the cutoff but withheld from the
snapshot. `rights_by_source` lists every pinned terms and decision version
behind a reporting source, including upstream inputs.

`compare_releases(previous, candidate, checks, removed=reasons)` reports signed candidate
minus previous counts, treating absent buckets as zero. Rights changes
retain both revisions, with null for absence. For the first release only,
pass `previous=None` to report changes from zero with no prior ID. The
same integrity checks apply. Reports contain restricted labels.
Distribution changes require review and do not by themselves prove
an integrity failure.

There is no percentage threshold for losses. A record in the previous
release can disappear only for a recorded reason. `promotion.removals`
looks one up for each missing record: a correction or withdrawal admitted
before the candidate's cutoff, an exclusion or supersession of any source,
or rights that no longer permit the release. Any other loss sets the
`unexplained_loss` blocker, as does a net fall in accepted records beyond
the supplied reasons. Freeze a fresh candidate or record the missing
decision. An approved rollback reports later additions as `rollback`.

An independent validator must verify each `IntegrityChecks` result
against the exact candidate digest and current policy before the
[restricted publisher](promotion.md) uses it. Pass the results
for that release to the comparison and call `require_integrity()` on its
return value before promotion. Hold on any exception or blocker. Only
explicit passes clear checks. Require both a successful independent restore
into an empty database and a separate match of representative SDK results.
There is no override for an explained failure.

This module checks aggregate consistency and matching release IDs. It cannot
authenticate evidence, enforce immutability or update the active release.
Protected records, digest and freshness checks, publication integration,
authorization, spending controls, recovery drills and deployed verification
remain separate gates. Synthetic results confer no release authority.
