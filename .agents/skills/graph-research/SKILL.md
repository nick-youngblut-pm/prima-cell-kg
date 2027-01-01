---
name: graph-research
description: Use for graph research planning, source qualification, compute, evidence review, ingestion and release requests.
---

# Graph research

Apply the [shared instructions](../../../AGENTS.md). Use the relevant
sections as decisions arise. You may draft and test new code on synthetic
inputs within your authorization. Before accessing restricted data,
submitting jobs, writing research records or requesting a release, require
current authorization and a tested repository tool for the action.
If either is missing, stop at a proposal. The synthetic rehearsals below
grant no authority for live work.

## Qualification

Record the canonical source URL, version, modality, scope and provenance.
Check the original terms and every upstream obligation for the intended
commercial use, including retention, adaptation, attribution and transfer
to model providers. Record a machine-readable decision per operation with
terms locators, retrieval time, digest and open conditions. Only free,
explicitly eligible resources qualify. Hold unresolved uses and reassess
descendants when terms change. Use the [rights ledger](../../../docs/rights.md)
to check each proposed use.

## Compute and recovery

Specify input IDs, method, expected evidence, validation checks and maximum
cost. Pin dependencies and retain the [verified image record](../../../containers/README.md)
for container jobs. Keep the full private Google Artifact Registry reference,
and platform digest together, with the recipe and SquashFS digests of any Slurm
conversion. No Slurm cluster is approved. Verify Batch uses the same pinned reference on submission and recovery.
Rehearse the [Batch handoff](../batch-handoff/SKILL.md) offline with
synthetic records. Submit or resume the probe only through the
[authorized live path](../../../containers/README.md#run-the-authorized-probe)
after the owner approved its exact scope.

Before dispatch, have the trusted broker use
[protected accounting](../../../docs/authority.md) to check limits against
settled usage and outstanding reservations and reserve the maximum for
each attempt, including retries and model sessions with delegates. It has its
own login, which cannot settle. The independent accountant settles and cannot
reserve.
Bound resources and wall time.

- Acquire an expiring single-writer lease through the trusted broker.
  The broker must condition [checkpoint writes](../../../docs/checkpoint-storage.md)
  on storage generation and reject stale holders at dispatch.
- Persist a unique attempt token first. Use it as the Slurm job name and
  save the assigned ID on receipt. For a separate Google Cloud Batch recovery
  test, save the intended job ID before submission.
- After interruption or lost acknowledgement, reconcile tokens and IDs with
  backend records and staged artifacts. Reconnect to running jobs or reuse
  verified outputs. Never retry an unknown outcome.
- Inspect container results. Record backend, job ID, logs, artifacts,
  context, statistical support and actual usage in the run manifest.

For new analysis code or adapters, require independent code review, a
known-input test with expected output and all evidence checks before use
in a candidate. Retain exact source, test results, dependency versions and
image digest. Repeat affected checks after changes.

## Ingestion

Keep raw inputs in their authorized environment. Admit only schema-approved
derived associations, identifiers, association statistics and provenance.
Fail the whole batch for prohibited fields, including expression values or
matrices, cell-level data, differential gene lists, ranked signatures and
raw response vectors.

Stage mappings, resolve duplicates, flag overlap and unresolved identifiers,
and classify evidence. Validate every row for schema, identity, context,
lineage and eligibility. Require code to verify these checks and independent
review approvals for the exact staged digests before a transactional merge
into standard PostgreSQL. Mark changed propositions for the next snapshot.
See the [synthetic admission checks](../../../src/prima_cell_kg/admission.py)
and the [two-context regression](../../../docs/fixture-regression.md).

## Independent review

Request an authorized model different from the producer. For bulk imports
review the adapter, mappings, changes and a reproducible risk-based sample
against the pinned source. Record the selection rule, seed and IDs. Block
systematic errors until corrected and reviewed again.

Individually review every exception, ambiguity and agent interpretation,
even outside the sample. Reconstruct from source before seeing the proposal.
Require agreement on all required fields. Quarantine every
disagreement. M1 has no adjudication step. Hold if independent review is
unavailable.
Require a reviewer-issued verdict bound to scope and digest, with model and
prompt versions and source-linked reasons for rejection. Distinguish batch
coverage from individual verification.
See how to [reproduce a synthetic review](../../../docs/evidence_review.md)
and [validate a new adapter](../../../docs/adapter-validation.md).

## Release requests

Request a frozen candidate for a named audience and purpose. Include policy,
cutoff, pinned versions, eligible evidence and lineage, exclusions and their
descendants, recomputed consensus, a deterministic validation report and a
checksummed manifest. Require restoration and query checks from immutable
artifacts without upstream access. Readers use only authorized named
snapshots through the SDK. Keep working tables private.

For a synthetic request, [freeze a snapshot](../../../docs/snapshots.md)
and [compute consensus](../../../docs/consensus.md) before rehearsing
[offline export and restore](../../../docs/export.md) and
[restricted publication](../../../docs/promotion.md).

Only the restricted publisher may promote after rechecking current rights,
budget, reviews, integrity and independent authorization for that digest
and scope. Require explicit production approval unless a separately approved
automatic policy covers the scope and all calibration and recovery gates
pass. Never self-approve, change the active release or overwrite a release.
