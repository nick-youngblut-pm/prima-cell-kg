# Rehearse a scheduled release request

The synthetic schedule can reserve a budget in a disposable PostgreSQL
ledger, recover a simulated job and ask for manual review of one candidate.
It cannot submit a job, issue a verdict, approve a candidate or change a
release pointer. Every automatic request stops, including one backed by a
passing [synthetic calibration](calibration.md).

## What the rehearsal checks

[The fixture](../tests/test_unattended.py) takes route limits, the protected
revision, image target, concurrent job cap and attempts per work item
(including the first) from a verified [development plan](../development/README.md).
The independent operator pins the objective, inputs, software and
[image record](../containers/README.md),
each operation's data class, destination, exact request digest, maximum
charge, billable duration and attempts. The optional publication scope
identifies the export task, release, audience, purpose and expected catalog
generation. Omitting it disables requests.

1. Compute `Schedule.scope_id` from the configuration. The second version
   of this identifier covers the full image and any conversion digests.
   Only Slurm work needs the conversion. Model-only sessions can omit the image.
   Require fresh approval for an older schedule. Derive the policy
   version using that scope ID if needed. The independent approver records
   **both** in the [protected ledger](authority.md), with an expiry and
   explicit limits for each route. For a contributing admission use that
   same scope and policy. A different configuration requires a fresh
   decision. Carry forward outstanding liabilities across scopes. Never
   duplicate a budget by issuing another schedule.
2. Use a dedicated, idle autocommit connection whose login may reserve. In the
   development plan this is `broker`, which cannot settle. Supply fresh
   synthetic `Meter` observations covering the exact scope, units, limits,
   sources and enforcement window. Compute bounds independently using
   `slurm_bound`, `batch_bound` and `model_bound`. Include wall time and
   startup, queue delay, grace, billing increments and all charges through
   final billing. A fresh observation alone is insufficient. Verify the
   enforcement window covers the entire approved duration at reservation
   and again at acceptance. Use disjoint caps for the main
   session and every delegate. The fixture reserves one aggregate model
   allowance with `start_session` before work. The model reservation stays
   open throughout the rehearsal. Recovery assumes the same enforced
   allowance covers the resumed session. The deadline runs from the
   protected model reservation time. A refresh cannot restart that clock
   or reduce coverage. A new allowance needs independent approval and accounting.
3. Pass `ScheduledAccounting` to the checkpoint broker. Only that broker
   supplies reconciled attempt states. Every budget inspection locks the
   scope by replaying the exact model reservation. The ledger checks the
   current approver, policy, expiry and holds. An unexpected new reservation
   rolls back. The broker matches the entire attempt history, checks the
   meters and uses `authority.exposure` for charges. Notes and cached balances
   confer no authority. Only a fresh, committed attempt under the current
   lease can enter the simulated backend. The schedule caps the delay from
   reservation to acceptance. Preserve enforcement through that entire
   window plus the task duration. A running job keeps this fixed deadline
   across recovery. Refuse work that could outlast the model session or
   scope. If acceptance is too late, hold the reservation. At expiry,
   reconcile and settle outstanding charges independently outside this helper.
   The `batch` inspector checks the project and region of the image, the Union target, pinned private
   Artifact Registry image, any conversion digests, request digest, price and duration before
   reservation and again during reconciliation.
4. After interruption, reload by run ID and reconcile under a new lease.
   Stop on missing history, unknown outcomes or lapsed enforcement. Keep
   each maximum charged until independent settlement or verified cancellation.
   A late receipt replaces the reservation exactly once. Never add a
   [Union inspection](../.agents/skills/batch-handoff/SKILL.md) as another
   charge. Supply a trusted local inspector with precollected records.
   The fixture calls `tools.batch_handoff.inspect` on the saved identity,
   matches and job output. Recovery and subsequent work hold on
   conflicting identity or execution evidence, or a missing
   or failed probe phase. The probe allows one submission. Even after a
   zero-liability receipt, a Union
   cancellation requires independent evidence of nonexecution for the
   exact saved job and no conflicting observations. Only failed or cancelled Slurm
   work can retry within its cap.
5. Refresh the checkpoint. Supply the verified candidate metadata, digest,
   previous and candidate profiles and independent integrity results to
   `request_publication`. Use `previous=None` only at generation zero.
   Tasks are permitted options. The export task must succeed and every
   recorded attempt must be terminal. Review skipped, failed or cancelled
   tasks and retain the [release comparison](operations.md) for review of
   drift and rights changes. The helper checks integrity, budget and recovered
   export bytes before returning keyword arguments for the restricted
   publisher's `Request(**handoff)`. Refresh again after a hold. The publisher
   must independently validate the manifest, current catalog generation,
   all contributing scopes, rights, evidence, reviewer identities, restoration,
   current exposure and digest-specific approval. No manual approval can
   override a failed check.

## Verification and limits

Run `uv run --offline --locked pytest tests/test_unattended.py` for the
configuration checks. [Disposable PostgreSQL CI](../tests/test_unattended_postgres.py)
uses separate logins. Its lost-acknowledgement case checks that a Union
reservation of 630 USD millionths (300 seconds including the queue, at two
millionths per second plus 30 fixed) survives interruption. A new
accountant connection verifies the reservation and records a single
charge of 70, for 20 recorded seconds, after reconciliation, while all 10 model tokens remain
reserved. Other cases exercise competing requests, retries, expired and
revoked authority, denied writes, changed scope and overrun holds.
[A separate test](../tests/test_handoff_postgres.py) passes the returned request
to the restricted publisher, which refuses it until the scope approver signs.

The fixture operator supplies trusted synthetic observations. The in-memory
broker models one serialized writer. Neither authenticates real backend
events. Live use remains blocked pending independent administration and
role checks, actual route pricing and hard limits, fresh provider and
scheduler evidence, durable fenced recovery and a separately verified
publisher. Automatic promotion also requires independent held-out calibration
for every included source type, predicate and evidence class under the exact
models, prompts and policy, plus approved recovery and spending evidence.

## Inspect a persisted checkpoint

A trusted broker can call `ScheduledAccounting.recover_journal` with a
[checkpoint journal](../src/prima_cell_kg/checkpoint_storage.py), the lease
it already holds, independent job and artifact observations, and the expected
database and `broker` login. Supply the pins and lease independently of
the checkpoint. Authenticate the database endpoint, bucket, broker caller
and observation sources outside this method. Use an exclusive idle broker
connection and a broker-only bucket. Never expose them to the agent.

Recovery checks the database, login, lease, protected session and complete
reservation set. It writes an inspection marker before matching job IDs and
tokens, then rechecks recorded charges, outstanding reservations, enforcement
and outputs. The broker takes its normal scope lock by replaying the
model reservation. Object writes require the exact previous generation.
Treat the result as a point-in-time observation. Repeat authority and lease
checks at any later action.

On a hold, preserve the object and all receipts for independent reconciliation.
A write may have committed even if the response was lost. Never clear a marker
or retry a job automatically. Interrupted preparation and cancellation need
separate resolution. This method supplies no cloud credentials, provider
collection, lease or dispatch. The [broker](checkpoint-storage.md#broker) adds
those for the [authorized probe](../containers/README.md#run-the-authorized-probe).

**One backend per run.** The live tool accepts either a Union or a Slurm task in
a run, never both, and refuses Slurm while no cluster is approved. Recovery in a fresh session
works only while that run's original model reservation is open and unexpired.
