---
name: batch-handoff
description: Rehearse a synthetic Union job submission offline, or submit and inspect the one authorized probe job, including lost acknowledgement and late results.
---

# Batch handoff

Container jobs run on [Union](https://www.union.ai/docs/v2/union/), never on
Google Cloud Batch. The ledger still calls this route `batch`.

**Offline unless the owner approved the exact scope.** Follow the
[shared instructions](../../../AGENTS.md) and
[compute and recovery rules](../graph-research/SKILL.md#compute-and-recovery).
No Slurm cluster is approved, so Union is the only container route. Start with the locked
environment or the required cache already available. From the repository
root, run `uv run --offline --locked pytest tests/test_batch_handoff.py tests/test_union_probe.py`.
The [tool](../../../tools/batch_handoff.py) compares normalized records in
memory. One test reloads synthetic files after the writer exits.
That tool has no provider client, durable store, submission or settlement
capability. Without a current approval, stop at a proposal.

## Submit or resume the authorized probe

Require the approved scope in the protected ledger, private configuration
outside the checkout and a passing offline rehearsal. Then follow the
[ordered live steps](../../../containers/README.md#run-the-authorized-probe).

- **Who runs it.** An operator whom the owner allows to act as the plan's
  `broker` account, with that person's own Union sign-in. An agent may prepare the files and read the output, but
  never holds that permission. The broker reserves. It cannot settle.
- **Submit** with `tools.live ... submit probe`. The broker takes the lease,
  saves the UUID and intended run name, reserves the maximum and only then asks
  for that one run. Union starts nothing new for a name that exists, so the
  tool reads the run back and compares it before it reports success.
- **Resume in a fresh session** with `tools.live ... --run-id <run-id> inspect`.
  It needs only the run ID and private configuration. It never submits.
- **Settle** by giving the printed arguments to the independent accountant.
- On any `Hold`, stop, report it and follow the
  [hold table](../../../containers/README.md#when-a-run-is-on-hold). Never create a Union key or
  choose another queue. The rules below apply to both paths.

## Prepare one submission

1. Use synthetic inputs only. Keep configuration, manifests, receipts, logs
   and artifacts in restricted storage outside the checkout. Require current
   independent authorization, a verified development target and enforced
   limits before any future test, including a smoke test.
2. Pass the verified `development_plan` result to `plan_probe`. Use the
   owner's independent project pin. Verify the organization, project, domain,
   queue and cluster from the plan's `union` table on every operation. The
   cluster's node account pulls the image, so it needs to read that one
   repository and nothing else here. The pod runs on a shared cluster, has
   network access and could use the cluster's shared identity. Use it only
   for synthetic work without credentials.
3. Require a verified Linux amd64 image. Pass the independently
   approved full Google Artifact Registry (GAR) platform reference as
   `approved_reference` and its [image record](../../../containers/README.md)
   without conversion digests as `container`. The development plan must identify that same image by
   digest in a private Docker repository. Check the image in the run record against the exact GAR
   reference on recovery. Mount one private volume
   at `/work` and stop unless it is empty. Run the image default command in two
   successive containers. The first writes `v1 10\n` (one LF) as the checkpoint.
   The second verifies and completes it, then stores its result as the
   run's output.
4. Model one pod, one CPU, 512 MiB, 300 seconds including the queue and
   every attempt. Only the platform may repeat an attempt, after a failure of its own.
   Have the broker, on its own login, verify and reserve the maximum in USD
   micros against current limits, at the owner's approved all-in rate for
   every second from submission to the end.
   Check concurrency, outstanding commitments and separate model limits.
   Hold if any exposure is unbounded. Proposed limits confer no authority.
5. Bind `Probe.request_digest` to the approved work and its target.
   Require a single submission. The broker must persist the run, request,
   reservation reference, UUID, project, region and intended run name before submission.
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
  effective resources and request digest from the recorded configuration,
  cluster, image, container times and phase. The same name alone proves
  nothing, because Union returns the first run and ignores a changed request.
- If the checkpoint shows success without a verified output digest, reconcile
  it through the broker with fresh `ProbeEvidence` first. Use the refreshed,
  verified attempt for direct receipt inspection. Never fill in the digest
  by hand. Pass all matches to `inspect`. Each observation binds one job to its
  full run name and stored result. Accept the result `sum=55` only from a run
  whose last attempt alone succeeded, on the approved cluster, and whose record
  shows that in this attempt the first container ended before the second began. Report no
  result otherwise. Pod logs are not evidence, because they can vanish with
  the pod.
- For a Union-only checkpoint, build one immutable `ProbeEvidence` from the
  trusted probe, saved container, independently bounded billable seconds
  (including queue time) and complete matches.
  Use that same snapshot for checkpoint lookup and as the accountant's
  `inspect_batch` adapter. Supply new evidence on every refresh. The adapter
  cannot authenticate the records or settle the charge. A cancellation requires
  a separate independent nonexecution record and accountant reconciliation.
  Use `verified_empty` only to clean up an unreserved preparation after an
  independently confirmed empty search for that exact job. In the live path
  the service itself must deny that the job exists. The same answer lets
  `inspect` accept a cancellation that the accountant already settled after
  finding no such run with a separate sign-in. It never applies to a job that
  was acknowledged or seen. Missing evidence is never an empty search. An empty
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
  fresh final evidence for this job. Charge the recorded seconds from start to
  end at the approved rate and hold a charge above the reservation. No bill
  exists for one job, so this is an upper estimate. `Inspection` describes exposure for one attempt
  and must never be added as another ledger entry.

## Pending deployment proof

The provider adapter and durable broker are tested with fakes only. Under
separate approval, demonstrate one submission,
end the initiating session, then recover by run ID in a fresh invocation
without chat history or access to other repositories. Retain private audit
evidence of identity, one submission, both probe phases and the final charge.
Share only sanitized conclusions. The offline rehearsal cannot pass this
gate or authorize production.
