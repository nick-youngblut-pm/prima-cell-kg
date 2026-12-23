# Offline operational reports

The functions in [operations.py](../src/prima_cell_kg/operations.py) perform
no I/O. Only the return value of `telemetry_json` is intended for routine
logs. Keep all other inputs, reports and diagnostics in restricted storage.

## Telemetry

Assign opaque random UUIDs to runs, releases, snapshots, policy versions and
software revisions in a protected registry. Reuse an ID only for the same
object or revision. The payload contains deterministic SHA-256 tags of the
UUID bytes, a result count, latency in milliseconds and a fixed error class
or null. On failure, pass an explicit `None` for an unresolved release,
snapshot, policy or result count. These appear as JSON null. Run and
software IDs remain required. Tags support correlation but cannot anonymize
sensitive data. Map exceptions to `ErrorClass` at the caller. Never forward prompts,
evidence, credentials, tracebacks, request dictionaries or exception messages.
Validate actual log routing, field access and retention before enabling a sink.

## Costs

Use one `ReleaseCosts` per published release. Supply non-overlapping amounts
in integer millionths of a US dollar. Attribute model tokens, worker runtime,
database compute, primary storage, backups, snapshot copies and transfers
separately. A confirmed zero is distinct from an unknown amount. Read
`release`, `components` and `total_micro_usd` together. The total stays
unknown until all seven amounts are known.

For SDK measurement, use the same component names and units for the costs
attributable to the call window. Record the release, window and call count
separately. Cost per thousand calls requires complete attributed costs and a
positive call count. Allocation of shared charges, billing reconciliation,
spending limits and workload measurements remain external.

## Release comparison

Build a `ReleaseProfile` for each frozen release using the same counting
unit, stable keys and versioned buckets. Each accepted record belongs to
one bucket per distribution. Include explicit unknown buckets where needed.
Count rejected records separately. Supply a rights revision per source that
changes whenever the applicable license or obligations change.

`compare_releases(previous, candidate, checks)` reports signed candidate
minus previous counts, treating absent buckets as zero. Rights changes
retain both revisions, with null for absence. For the first release only,
pass `previous=None` to report changes from zero with no prior ID. The
same integrity checks apply. Reports contain restricted labels.
Distribution changes require review and do not by themselves prove
an integrity failure.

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
