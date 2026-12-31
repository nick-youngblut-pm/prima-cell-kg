---
name: batch-handoff
description: Rehearse a synthetic Google Cloud Batch submission offline, or submit and inspect the one authorized probe job, including lost acknowledgement and delayed billing.
---

# Batch handoff

**Offline unless the owner approved the exact scope.** Follow the
[shared instructions](../../../AGENTS.md) and
[compute and recovery rules](../graph-research/SKILL.md#compute-and-recovery).
Keep normal development compute on Slurm. Start with the locked
environment or the required cache already available. From the repository
root, run `uv run --offline --locked pytest tests/test_batch_handoff.py`.
The [tool](../../../tools/batch_handoff.py) compares normalized records in
memory. One test reloads synthetic files after the writer exits.
That tool has no provider client, durable store, submission or settlement
capability. Without a current approval, stop at a proposal.

## Submit or resume the authorized probe

Require the approved scope in the protected ledger, private configuration
outside the checkout and a passing offline rehearsal. Then follow the
[ordered live steps](../../../containers/README.md#run-the-authorized-probe).

- **Who runs it.** An operator whom the owner allows to act as the plan's
  `broker` account. An agent may prepare the files and read the output, but
  never holds that permission. The broker reserves. It cannot settle.
- **Submit** with `tools.live ... submit probe`. The broker takes the lease,
  saves the UUID and intended job ID, reserves the maximum and only then sends
  one request without retries.
- **Resume in a fresh session** with `tools.live ... --run-id <run-id> inspect`.
  It needs only the run ID and private configuration. It never submits.
- **Settle** by giving the printed arguments to the independent accountant.
- On any `Hold`, stop, report it and follow the
  [hold table](../../../containers/README.md#when-a-run-is-on-hold). A disabled Batch service is the owner's
  decision. Never enable it. The rules below apply to both paths.

## Prepare one submission

1. Use synthetic inputs only. Keep configuration, manifests, receipts, logs
   and artifacts in restricted storage outside the checkout. Require current
   independent authorization, a verified development target and enforced
   limits before any future test, including a smoke test.
2. Pass the verified `development_plan` result to `plan_probe`. Use the
   owner's independent project pin. Verify the explicit client and resource
   projects, region, registry and private network on every operation. Only
   the plan's `batch_pull` identity can read the registry, so it is the only
   accepted worker. Limit it to that read, Batch agent reporting and log
   writing. Verify effective permissions, including denial of submission,
   account administration, graph and release access.
3. Require a verified Linux amd64 conversion. Pass the independently
   approved full Google Artifact Registry (GAR) platform reference as
   `approved_reference` and the [verified conversion](../../../containers/README.md)
   as `conversion`. The development plan must identify that same image by
   digest in a private Docker repository. Check the actual Batch job image against the exact GAR
   reference on submission and recovery. Pin the successful
   second-phase Slurm job ID. Use its verified input `v1 10\n` (one LF)
   as `/work/checkpoint` on a fresh isolated volume. Run the same image
   default command once. Keep the volume private and preserve the output.
4. Model one task, one CPU, 512 MiB, 300 seconds, no external IP, no retries.
   Have the broker, on its own login, verify and reserve the maximum in USD
   micros against current limits, including machine allocation, startup,
   storage, transfers, logging, billing increments and applicable rates.
   Check concurrency, outstanding commitments and separate model limits.
   Hold if any exposure is unbounded. Proposed limits confer no authority.
5. Bind `Probe.request_digest` to the approved Batch work and its target.
   Require a single attempt. The broker must persist the run, request,
   reservation reference, UUID, project, region and intended job ID before submission.
   Under an expiring lease with generation checks, fence acceptance against
   takeover. Recheck authority, lease and confirmed independent reservation
   at acceptance. Only the current holder may submit. Project the saved attempt
   into `Recorded` using the target, intent UUID, saved job ID, work digest,
   route, state, output digest and the saved run’s `ContainerImage`. `Recorded.bind(probe)` checks the expected
   identity. Never synthesize a missing saved ID from an observation.

## Inspect without submitting

- After interruption or a lost acknowledgement, start from the restricted
  run ID. Acquire a fresh lease, recheck authority and accounting, reconstruct
  the probe independently and reload the recorded attempt. Collect the union
  of active and historical matches by UUID or fully qualified job ID plus
  staging records. Require complete history and one submission. Confirm
  effective resources and request digest from actual configuration, worker
  identity, image, logs and exit status independently of request labels.
- If the checkpoint shows success without a verified output digest, reconcile
  it through the broker with fresh `ProbeEvidence` first. Use the refreshed,
  verified attempt for direct receipt inspection. Never fill in the digest
  by hand. Pass all matches to `inspect`. Each observation binds one job to its
  restricted log reference and staged result. Require verified origin and
  completeness before extracting the exact probe return bytes from a clean
  exit on each backend. Preserve full stdout including package and version
  separately. Supply the verified Slurm job, its independently saved
  `ContainerImage`, checkpoint and return bytes as `SlurmResult`. Require
  the full image and conversion record to match even when two conversions
  yield identical SquashFS bytes. Require both results to equal `sum=55`.
- For a Batch-only checkpoint, build one immutable `ProbeEvidence` from the
  trusted probe, saved container, independently bounded billable seconds
  (including startup and grace), complete matches and verified Slurm result.
  Use that same snapshot for checkpoint lookup and as the accountant's
  `inspect_batch` adapter. Supply new evidence on every refresh. The adapter
  cannot authenticate the records or settle billing. A cancellation requires
  a separate independent nonexecution record and accountant reconciliation.
  Use `verified_empty` only to clean up an unreserved preparation after an
  independently confirmed empty search for that exact job. In the live path
  the service itself must deny that the job exists. The same answer lets
  `inspect` accept a cancellation that the accountant already settled after
  finding no creation in the audit log. Missing evidence is never an empty search. An empty
  search cannot prove execution or cancellation or release a reservation.
- A duplicate refusal can leave a new UUID in `preparing`. Keep the original
  job and charge separate. Have the accountant check the new UUID for a
  reservation and the broker verify its complete job and staging search.
  If reserved, hold for independent resolution and retain the outstanding
  charge. The original observation cannot establish absence for the new UUID.
  Even after clearing an unreserved preparation, the in-memory pass can hold
  on the original job. Re-read the saved state and require fresh evidence.
- [Journal recovery](../../../docs/unattended.md#inspect-a-persisted-checkpoint)
  stops on `preparing` before job lookup or a journal write, even with an
  exact empty search. Preserve the checkpoint, both identities, observations
  and receipts for independent resolution. Never clear a hold or resubmit.
- On incomplete evidence, the in-memory rehearsal retains the matched
  scheduler transition and blocks acceptance. After any journal recovery
  hold or uncertain write, re-read the object. The error alone cannot tell
  which write committed. Preserve any inspection marker and prior attempt.
  Retain the observation snapshot independently and stop for resolution.
  Never remove the marker by hand. The live `inspect` replaces a lost
  inspection with a complete new one, unless an attempt then shows as failed
  or cancelled.
- Reconnect to active work, reuse verified success and record failures.
  Hold on any exception, uncertainty, missing or conflicting evidence.
  Preserve partial output. Never resubmit. Save the verified state and
  digest through fenced reconciliation. Keep the full reservation charged
  until independent settlement. Supply `Receipt` only for authenticated,
  fresh final evidence for this job from approved sources. Reconcile priced
  usage with billing once, within the tolerance in the owner pin. Charge the
  billed amount and hold a bill above the reservation. `Inspection` describes exposure for one attempt
  and must never be added as another ledger entry.

## Pending deployment proof

The provider adapter and durable broker are tested with fakes only. Under
separate approval, demonstrate one submission,
end the initiating session, then recover by run ID in a fresh invocation
without chat history or access to other repositories. Retain private audit
evidence of identity, one submission, output parity and final charges.
Share only sanitized conclusions. The offline rehearsal cannot pass this
gate or authorize production.
