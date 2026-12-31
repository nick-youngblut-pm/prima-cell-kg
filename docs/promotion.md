# Restricted publication rehearsal

Only the dedicated publisher can move the synthetic pointer. A producer can
request a change and cannot approve it. A human approval never clears a
failed integrity check. This exercise creates no live clearance, serving
binding, SDK access, spending authorization or production pointer.

## Install on a disposable database

The independent administrator applies the protected history using the
administrator login pinned in private configuration.

```python
from prima_cell_kg.authority import AUTHORITY_REVISION, install_authority
from prima_cell_kg.schema import verify_revision

install_authority(owner, protected_admin=configured_login)
owner.commit()
with fresh_owner.transaction():
    verify_revision(fresh_owner, "protected", AUTHORITY_REVISION)
```

The migration preserves the [authority ledger](authority.md) and installs an
empty `rehearsal` schema. The working history can be absent at installation.
To run the job, use working and protected histories together in one trusted
disposable database and a separate empty, closed restore database. Keep
administrative access, staging files, protected reports and all login
configuration private.

The [development plan](../development/README.md) keeps both histories
in a fresh private database. The protected administrator grants the
`publication` login permission to serialize and record a change. The
storage publisher and serving loader use separate identities. Service
logins cannot change the protected inputs or grant access to readers.
Existing split installations require separate reconciliation.

The [disposable rehearsal](../tests/test_promotion_postgres.py) also tests unattended controls.
The administrator registers a separate login by name and role OID in
`rehearsal.publisher`. Audit direct and inherited grants, default privileges
and role assumption. Only the publisher process holds this login. Give it
read access to the working inputs, both revision tables, snapshot manifest,
review and scope records, validation, requirements and history. Grant only
the required verification, locking and recording functions. The accountant
gets `rehearsal.confirm`. Development withholds `rehearsal.authorize` even
from the approver. That separate authorization is only exercised in the fixture.
The provisioned publication login therefore cannot read calibration or
unattended records, and every automatic request there is refused.
Never share these credentials, pool across identities or expose a general
SQL interface. The publisher code is trusted to verify external files,
the restore, the working graph and the retained reviews. The protected
SQL function cannot perform those external checks itself.

## Prepare a request

Only a typed request crosses the producer boundary. Convert the
[scheduled handoff](unattended.md) with `Request(**handoff)`. Use the SHA-256 of the
sealed default snapshot manifest and the last observed generation. Start
at zero. For rollback set `rollback=True` and select an exact previously
published release. A change to either mode or generation changes the digest.

```python
from prima_cell_kg.promotion import Request

request = Request(manifest_sha256, expected_generation, automatic=False)
```

An independent validator registers the immutable manifest reference,
manifest digest and logical digest against the private snapshot in
`snapshot_catalog.manifest`. Create a `Validation` for this request using
the [operational profiles and checks](operations.md). Derive both profiles
from their frozen snapshots and label them from the protected release UUID
registry. The publisher rebuilds them and refuses any difference. It also
refuses an unexplained loss of released evidence. Require
the previous profile except on first publication. Bind both profiles,
all checks and the request to `Validation.digest`. Require independent
verification of the exact inputs, including the representative SDK
comparison. The fixture simulates this SDK attestation. The publisher
also compares restored and working SQL results directly.

The independent administrator imports only successful, verified reports.
Record the request digest, release and snapshot IDs, manifest digest,
generation, modes, validation digest, previous and candidate profile
digests and expiry in `rehearsal.validation`. The previous profile must
match the active generation. A rollback must also match the original
candidate profile for the selected release.
For every contributing batch, retain the exact run manifest, code review
and evidence review with its prior attempts as `Reviews`. Include all
other scopes’ negative evidence verdicts and matching adapters as
`other_denials`. Link each related denial in the retained manifest notes,
including any that arrived later. Preserve the original records. The
publisher verifies the original mapping and observation rights pins,
then checks every related dispute against the batch. A later dispute
blocks an uncorrected claim or component even on rollback.
Require independent comparisons for every disputed record or locator.
A systematic problem requires individual comparisons across the batch,
including when the rejected batch had a different set of rows.
Compute `requirements` on the registered snapshot and store every returned
scope and coverage pair for this request with the corresponding
`code.adapter.rules_scope` in `rehearsal.requirement`. A missing or
extra entry blocks publication.

## Authorize and reconcile

Each contributing scope must have its own current permission. Reserve
model capacity before starting any work. The publisher requires a
noncancelled reservation predating both the code and evidence verdicts.
The accountant independently verifies actual dispatch times.

- For manual publication, the designated human approver calls
  `authority.approve_candidate(scope_id, request.digest)`.
- For an automatic simulation, the scope approver calls
  `rehearsal.authorize` with the request digest, retry and concurrency caps,
  digests of the retained recovery and denial `Drill` reports, and an expiry within the scope. Require both compute and
  model limits. For compute, the publisher counts retries by task digest
  and concurrent reservations from creation through receipt or cancellation.
  The administrator separately records every calibration outcome in
  `rehearsal.calibration_outcome`, with its retained report digest, custodian,
  producer login, result and expiry. The custodian cannot be a producer or
  reviewer. `calibration_scopes` lists the scopes to evaluate and
  `Scope.coverage` gives their keys.
  Before the challenge, the scope approver calls
  `rehearsal.approve_calibration(scope_id, coverage, maximum_false_acceptance, minimum_confidence)`
  once per key. The publisher refuses a report with a looser error limit or
  lower confidence. There is no default. An outcome recorded without an
  earlier limit never counts. The ledger can only order the approval against
  the recorded outcome, so the custodian must confirm when the challenge ran.
  Coverage binds source form, predicate, evidence class, both models and
  versions, both prompts, adapter rules and both review and snapshot
  policies. Only the latest outcome counts. A failure, expiry or
  `invalidated_at` blocks automatic publication until a new evaluation
  passes. Any gap requires a separate manually approved request. A
  [synthetic report](calibration.md) grants no live authority.
- After approval, an independent accountant reconciles the complete
  provider and scheduler records, including the main model session,
  delegates, retries and every outstanding attempt. Check all enabled
  routes, enforced limits and receipt sources. Hold the scope on missing
  coverage, conflicting evidence or an uncertain bound. On success call
  `rehearsal.confirm(scope_id, request.digest, revision, observed_at, enforced_until, report_digest)`
  with the inspected scope revision, actual observation time and earliest
  verified enforcement deadline across routes. A new
  reservation, settlement or verdict invalidates the confirmation. Its age
  must fit every route. A subsequent observation for another request in
  the same scope can shorten the bound. Only a fresh confirmation for
  this request can extend it. The earliest age or enforcement deadline across all
  scopes must still be in the future after the final check. A delayed final
  receipt leaves the full reservation
  charged and requires fresh confirmation that its bound is still enforced.

## Publish and recover

Call `promote` in the restricted job with idle connections, a trusted
immutable directory and independently resolved records. An automatic
request also needs `reports`, the encoded `Calibration` for every required
pair and the recovery and denial `Drill` for every scope. The job matches
each one to its protected digest, repeats the evaluation and refuses a
failed check or a different scope, policy, custodian or producer. Never take a path,
database handle, Python object or asserted balance from a producer.
Before reading the export, the job resolves the registered snapshot from
the protected request. It serializes changes, locks the protected records
and mutable eligibility inputs and checks the current rights, reviews,
authority and accounting. It runs `rehearsal.record` with `publish=false`
to verify the gates without changing the catalog. Only then may it load
the separate private database. The job holds the locks while it checks
the restored projection and repeats the checks before publishing.
The observation and reporting releases
have separate dependency trees. Both must still match their frozen pins,
rights and exclusions. Admission changes stay locked during verification.
An included record with a correction or withdrawal blocks the request.
The earliest expiry across both histories limits publication, including
rollback. Authorized coverage can include reports with unknown independence.
Count them in the profile and require their own calibration coverage. Only
the consensus rules determine which reports can vote. The final insert
and authority checks commit together. Use this coarse locking only on
small synthetic graphs.

A failure leaves the prior generation unchanged. Keep failed copies
inaccessible. Retry an interrupted change with the identical request and
a fresh restore database while all evidence remains current. Refresh
accounting independently after any scope changes. Expired validation or
unattended authorization ends the request. Preserve its records. For an
expired automatic request, obtain a separately validated and approved
manual request. For expired manual validation, freeze and validate a new
release. A completed retry returns the original generation
even after a later publication. A stale request cannot replace a newer
generation. A rollback must pass the same checks again.

### Rebuild after an older profile

Before revision `p004_calibration` the caller supplied the release profile.
If a disposable database published with a profile that differs from the
derived one, it refuses every later publication, because the active profile
can never match its snapshot. Rebuild it. Never edit `rehearsal.history`.

1. Keep the retained reviews, reports and exported files.
2. Create a fresh database and install both histories.
3. Admit the same reviewed records again under current approvals.
4. Freeze a new snapshot, derive its profile and publish it as generation 1.

### Clear a loss caused by a new experiment link

A report that only cites a paper is released while every experiment linked
to that paper is in its source. Linking another experiment later removes the
report from the next snapshot, and promotion stops with `unexplained_loss`.
The link has a time but no reviewer, so it is not an accepted reason. Check
the link first. If it is right, submit a reviewed withdrawal or correction of
the report and freeze again. The loss then counts as a correction.

`rehearsal.active` records the latest committed selection. It conveys no
right to read historical or active data. The [resolver](snapshots.md#resolve-a-published-name)
checks publication and the serving generation. The restricted job that
calls it must also check current rights, purpose and audience on every
access. Live calibration, deployed metering, enforcement of scheduler
limits, immutable storage and consumer access remain outside this rehearsal.
