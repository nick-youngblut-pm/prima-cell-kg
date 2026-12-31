# Independent review of a synthetic batch

Use `prima_cell_kg.evidence_review` to reproduce a sample, compare blind
reconstructions and check an external review against protected PostgreSQL
verdicts. A successful check establishes review coverage only. No model is
called, no resources are reserved and no graph records are admitted.

## Prepare trusted inputs

Use Alembic to upgrade the working schema with [rights tables](rights.md)
and identity rules. Have an independent administrator upgrade the protected
[authority ledger](authority.md) separately to its head. The checks require
the installed head revision of each target. Supply
`Readers(working, protected)` with trusted search paths and full visibility
of rights and predicates on the working side, and principals, scopes, routes
and verdicts on the protected side. Give each reader SELECT on its revision
table (`alembic_working` or `alembic_protected`) with no row filtering.
Keep producer and reviewer credentials separate.
The reviewer gets only the privileges granted by the authority enrollment.

1. Pin one synthetic source artifact. Call `review_rights(working, source,
   audience, provider)` to fingerprint the current decisions for commercial
   use, model use and transfer, including upstream artifacts. The initial
   interface supports only public inputs with no required notices or controls.
   The result is a pair of fingerprint and assessment. Retain the assessment
   that accompanies the fingerprint. Qualify any other use separately.
2. Build an `Access` with that fingerprint, a unique scope, data class
   `synthetic`, exact audience and provider, and enrolled producer and reviewer
   logins, canonical models, versions and prompt digests. The independent
   approver fixes the seed on `Access` before staging, checks the full request,
   uses `access.policy_version` as the scope policy and allows the synthetic
   model route. The policy binds the sampling rule and seed. Changing only a
   prompt or model version cannot establish independence.
3. Independently derive a `Batch` from frozen staging. Hash the exact staged
   bytes, adapter, mapping rules and release diff with SHA-256. Include
   versions and prior review digests in retry order. For new code, follow
   [same-run adapter validation](adapter-validation.md) to compute
   `adapter_sha256` and check corrections against the executable.
   Provide every row once in ascending stable ID order. Use the source
   locator, canonical endpoint and context IDs, predicate and registered
   sign rule, explicit caveats and strength. Use 1 for activation, -1 for
   inhibition and `None` only when permitted. Provide mechanism and each
   endpoint state explicitly, with `None` for absent optional values.
   Modifications also require a sequence, residue, positive site, mechanism
   and distinct starting and final target states.
4. Derive mapping changes, context gaps, exceptions and interpretations
   from the trusted import process. A missing context dimension can still
   have a canonical scope. Check every row for eligibility, schema,
   identity, context and lineage independently. A matching interpretation
   cannot resolve an ambiguous identifier by itself.

## Reproduce the review

On the first attempt `batch.sample()` selects one row from the full population and one from each
nonempty risk stratum. These strata cover new mappings, changed mappings,
missing context and each singleton predicate. Rank by ascending SHA-256
of the compact JSON array of rule version, seed, stratum and row ID. Break
ties by row ID. Deduplicate and sort the selected IDs. Independently list
**all** exception, ambiguous and interpreted IDs, including overlaps with
the sample. On every retry inspect **all rows** against the pinned source,
including previously unsampled rows. Preserve the separate list of claims
requiring blind reconstruction. The batch digest includes both lists, the
rule and membership.

For a synthetic rehearsal, use this sequence in a trusted harness.

```python
from prima_cell_kg.evidence_review import (
    Review,
    check_access,
    record_review,
    simulate_review,
    verify_review,
)

check_access(readers, batch)
record = simulate_review(batch, reconstruct, inspect)
retain_immutable(record.digest, record.encode())
record_review(reviewer_connection, readers, record)
loaded = Review.decode(load_immutable(record.digest), record.digest)
coverage = verify_review(readers, independently_rebuilt_batch, loaded)
```

The harness supplies the callbacks and restricted content store.
`reconstruct(source, locator)` receives only the pinned artifact and locator
and returns a `Claim` or `Unavailable(locator, reason)` for quarantine.
All reconstructions finish before `inspect(batch,
sample)` sees any proposals. It returns an `Inspection` naming the checked
adapter, mapping and diff digests and exact selected IDs. Check each sample
against the source. Link each problem code and reason to a sampled row or,
for a component defect, name the pinned `adapter`, `mapping` or `release_diff`.
For a `systematic` issue always name the responsible component, even when
linking to a sample row. Use a null row ID for a component-only finding.
Any problem rejects the batch. Differences on any claim field, including
an omitted required sign on both sides, quarantine that claim. The record
retains both interpretations, differing fields and source locators.

`record_review` rechecks access through the reader. The reviewer writes
one batch verdict and a distinct subject for each individual comparison
through `authority.record_verdict` in one transaction. Each individual
subject binds the batch digest and row ID. All decisions pin the same
complete record. Commit any outer transaction before verification.
Preserve rejections separately from evidence. **Quarantine is the only
supported outcome of a disagreement in M1.** There is no adjudication
override. Correct the claim or remove it, then submit a new review.

Dedicate one scope to one batch and its retries. Keep the approved access
and seed fixed. Supply all prior digests in `Batch.previous_records` and
the corresponding decoded records in order as `previous=` to both
`record_review` and `verify_review`. A disputed component needs a new digest.
A disputed claim needs a new staged digest and correction or removal of the
claim. The verifier checks the entire scope, including all earlier rejections.
Every attempt must use the same authorized source and registered predicate
rules. All protected verdicts for an attempt must precede those of the next
attempt. Overlapping or tied attempts stay on hold.
It checks corrections at each step of the retry history. The reviewer must still establish
that the changes correct the defects. Never open a new scope to erase a
rejection. Cross-scope tracking remains a responsibility of admission.

## Verification boundary

Rebuild the expected batch independently. Decode retained bytes with
the expected ledger digest. This checks exact canonical encoding, including
the rule, verdicts and version. Treat every exception as a hold.
`verify_review` checks the current authorization, rights and predicate
rules and requires exactly the expected protected acceptances. A missing,
extra, stale or conflicting verdict blocks coverage. Use a fresh
read-committed connection. These are point-in-time checks. Future admission
must coordinate concurrent changes and revalidate all gates at merge.

The offline callbacks demonstrate ordering. They cannot prove session
isolation, model execution or source fidelity. Live use still needs
independently verified identities, provider and data permissions, bounded
spending, isolated reconstruction sessions, protected record storage and
recovery tests. Synthetic approvals grant no live clearance.

See the [fixture tests](../tests/test_evidence_review.py) and
[separate login checks](../tests/test_evidence_review_postgres.py).
