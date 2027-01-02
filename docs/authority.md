# Protected approvals and accounting

This migration installs a ledger with no logins enrolled, no approved scopes
and no enabled routes. It cannot authorize live work on its own. CI exercises
only synthetic records in a disposable PostgreSQL 16 cluster.

For synthetic development only, follow the [restricted script](../development/README.md#restricted-database-script)
instead of the direct owner login steps below. One temporary development
administrator selects the protected NOLOGIN role for migration and enrollment.
It also controls the other owners and cannot provide independent review.

## Independent setup

1. An independent administrator controls the protected schemas and their
   dedicated non-superuser owner. In development, keep a separate working
   owner in the same private database. Keep serving isolated as described in
   [development setup](../development/README.md#owner-setup-after-authorization).
   Audit default grants, schema creation rights, login
   memberships (including indirect grants), authentication and connection
   pooling. Require distinct authenticated logins, no cross-role assumption,
   no shared service login, no owner rights for applications and no access
   from research projections. Never use trust authentication outside CI.
2. Apply the protected Alembic history to an existing empty database or
   upgrade an earlier protected revision. Connect as the dedicated non-superuser owner.
   The administrator pins that owner login as `protected_admin` in independent
   private configuration. The migration login owns the SECURITY DEFINER
   functions. Never use a superuser or personal administrator login.
   Never infer the expected login from the connection
   or accept a value supplied by a producer. The authenticated and effective
   roles must both match. The owner needs migration privileges on the
   target database. Applications need no database creation privileges.
   Use READ COMMITTED for the upgrade. Commit it before verifying from a
   fresh owner connection.

   ```python
   from prima_cell_kg.authority import AUTHORITY_REVISION, install_authority
   from prima_cell_kg.schema import verify_revision

   install_authority(owner_connection, protected_admin=configured_login)
   owner_connection.commit()
   verify_revision(fresh_connection, "protected", AUTHORITY_REVISION)
   ```

   `AUTHORITY_REVISION` is the protected head. Evidence review, adapter
   validation, admission, provisioning and the
   [publication rehearsal](promotion.md) all require it. Pin the same
   revision in scheduled controls before deriving a scope. Stop on any
   mismatch. Upgrading or reapplying preserves existing records.
   Never run the SQL file directly, stamp an unmanaged database or downgrade
   a protected ledger. Working and serving targets stay independent.

3. Create restricted logins separately. As owner call
   `authority.enroll(login, duty, model, model_version)` for each one.
   Supply canonical model identities and versions for producer and reviewer.
   Use a new login for a model change. Keep historical principals, disable
   them with `enabled = false` and revoke access when retired. Do not reuse
   names or update identity fields. Only enroll designated approvers,
   independent accountants, independent reviewers and the producers whose
   work they review. Enrolling a producer for attribution grants no
   privileges. Deny producers database connection rights outside the
   disposable role tests. Retain retired producer identities for attribution.
   Enrollment binds the authenticated login by name and role OID.
   Commit enrollment changes separately. Approvers, accountants and
   reviewers get read-only access to `public.alembic_protected`. Verify
   the expected revision on each connection before use. Keep the public
   schema readable to those roles and writable only by trusted owners.
4. Repeat the role denials and accounting checks in
   [the CI fixture](../tests/test_authority.py) using disposable records and
   the target access controls. Adapt the checks to the independent environment.
   Never point the fixture itself at an administered database. It creates and
   drops logins and a database in disposable CI only (`GITHUB_ACTIONS=true`).
   Verify independent metering, hard resource
   limits, active accounting and reconciliation against the actual backend
   before any live submission, including a smoke test. Keep dispatch disabled
   until the owner approves a cap and the administrator verifies all gates.

## Scope and spending

The designated approver calls `authority.approve_scope(scope_id, policy_version,
expires_at)` and `authority.allow_route(scope_id, route, ceiling,
gpu_seconds_ceiling, source_id, max_age_seconds)`. Use a unique scope for
one approved budget and policy. Do not duplicate budgets across scopes.
A route has one trusted final receipt source, one positive age limit in
seconds, and the following integer limits. Round rates and durations up.

| Route | Ceiling and per-attempt bound | Required independent source |
| --- | --- | --- |
| slurm | Total CPU-seconds and GPU-seconds, each from allocated count times enforced wall time including grace and overrun. Verify that requeue is disabled. One hour is 3,600 seconds. | Scheduler accounting |
| batch | USD millionths for all capped resources, billable duration, fixed charges and all tries | Recorded run time at the approved rate, for Union jobs |
| model | Enforced total tokens across the main session and delegates, including all billable token classes | Provider or independent administrator meter |

Set the GPU ceiling and request to zero outside Slurm. Disable routes with
missing, unenforceable or overlapping limits that this schema cannot express.
The independent accountant computes both amounts with `slurm_bound`,
`batch_bound` or `model_bound` from the verified request and enforced limits.
These helpers perform arithmetic only. Validate rates, resource totals,
retry caps, coverage and source authenticity independently of the producer.

Call `authority.reserve(scope_id, policy_version, attempt_uuid, route,
request_digest, units, gpu_seconds)` in a short transaction. The digest
pins the complete request including the bound inputs. Check the commit
before dispatch. Only true means a new reservation. False means an exact
replay in an active scope, even after settlement. An inactive scope raises
an error even on replay. Check `authority.reservation` by attempt ID in
that case. The error says nothing about whether a prior attempt committed.
Reconcile ambiguous outcomes by attempt and
backend ID before retrying. Use a fresh attempt for new work. Recheck
authority, expiry, holds and the external writer lease at submission.
On serialization failure or deadlock retry the whole transaction with
the same identifiers. A scope row update serializes balance checks even
under a fixed transaction snapshot.

Enrollment gives an accountant login both `reserve` and `settle`. The
[development script](../development/README.md) then splits them. The `broker`
login keeps only `reserve` and the `accountant` login only `settle`. A receipt
from `settle` is the only way to release a reservation, so the submitting
process cannot free its own budget.

In a READ COMMITTED transaction the accountant calls
`authority.settle(attempt_uuid, source_id, receipt_id,
observed_at, used_units, used_gpu_seconds, cancelled)` only with independent
final evidence. Cancellation requires verified zero liability. Use the
source observation time, never substitute ingestion time. A late observation
after scope expiry can settle if fresh. Missing or stale evidence leaves
the full bound charged. A stale overrun from the trusted source returns
`conflict` and holds the scope because the bound no longer suffices.
The ledger discards the stale usage and exposure still shows only the
original bound. Retain the report independently and carry forward at least
the greater of the bound and the reported amount for each dimension.
The disputed ID cannot settle later. Fresh confirmation requires a distinct
final receipt ID from the trusted source. The scope stays held.
Keep external limits in force until settlement. Hold the scope immediately
if a bound becomes uncertain. An administrator can set `scope.held = true`.

Persist the exact settlement arguments before calling. After an unknown
outcome, check `authority.receipt` by attempt ID. Retry only with the
original values, including the source observation timestamp. A new
observation time for a settled attempt is a conflict and holds the scope.

Commit the result even on `conflict` or `overrun`. These outcomes hold
affected scopes for independent investigation. An overrun records actual
usage. A conflicting receipt preserves the first settlement. Retain the
conflicting evidence separately. A disputed source and receipt ID remains
blocked, even when reported before its first valid use. A later claim
holds its scope without releasing the original reservation. The owner
inspects `authority.receipt_claim` for the disputed key and first attempt,
then reconciles all affected scopes against independent records. There
is no automated correction path. Leave disputed scopes held and unresolved
bounds charged. Never clear a hold to resume work. Require a newly approved
scope with those liabilities accounted for before accepting new work.
`settled` replaces a bound with actual usage
once and `replay` changes no usage. Inspect `authority.exposure` for charges
and outstanding counts. Expiry and crashes never release funds.

## Review and promotion

A reviewer calls `authority.record_verdict(scope_id, subject_digest, kind,
producer_login, decision, record_digest)`. Use lowercase SHA-256 hex.
Kinds are `batch`, `individual` and `adjudication`. Decisions are `accept`,
`reject` and `quarantine`. The immutable external record must pin the evidence,
sampling details, exceptions, prompt, reasons and retry history. The ledger
records one decision per scope, subject, kind and reviewer and checks distinct
enrolled models. M1 supports quarantine only. The ledger reserves
`adjudication` for later and requires a separate model for it, but no M1 tool
issues one. [Review verification](evidence_review.md) treats such a row
as conflicting and holds. Admission must independently match the
producer and subject to the artifact and validate the full record, coverage and disagreements.

Only the scope approver can record manual approval via
`authority.approve_candidate(scope_id, candidate_digest)`. It inherits the
scope policy and expiry. No automatic promotion or publishing rights are
granted. Before promotion a restricted publisher must recheck current
authority, candidate identity, rights, reviews, settled charges, commitments
and integrity. Hold on any missing, stale or conflicting evidence.
