# Development access and verification

**Hold all live work.** This directory produces an offline configuration for
owner review. The separate restricted script changes databases only when
called with administrator sessions. No deployment is authorized. Synthetic
success says nothing about cloud access, spend authority or production.
Production needs independent configuration and approval.

## Build the private plan

1. The infrastructure owner fills [the pin](owner.example.toml) from the
   approved development project record. Mount it read-only at a fixed path
   controlled by the owner. Protect the file, its parent directories and the
   launcher against replacement by workloads. Never derive it from a request,
   active account, environment variable or the proposed settings.
2. Copy [the settings](environment.example.toml) separately. Keep both files,
   the plan, credentials and evidence outside Git in restricted storage.
   Set every field explicitly. Use short lowercase names, digits and internal
   hyphens, with underscores instead of hyphens for databases. Account IDs
   and project IDs use 6–30 characters. Keep each database login within
   63 bytes. Each object prefix is a single 2–63 character segment. Choose
   one approved cloud region for SQL, buckets, registry and Batch. Record
   the external worker region separately.
3. In the trusted controller, pass the explicit effective target of the
   provisioner, command or client and the independently verified project of
   the resource (its parent for creation). Use an owner-approved inventory
   for offline planning. For existing globally named buckets check ownership
   by project number against trusted metadata, even on reads. Stop if target
   resolution is unavailable or ambiguous.

```python
from prima_cell_kg.development import development_plan

plan = development_plan(
    settings_path,
    owner_pin=owner_controlled_path,
    effective_project=resolved_client_project,
    resource_project=verified_resource_project,
)
```

The result describes desired state, including per-database SQL. It does
not validate provider availability, authenticate inputs or install grants.
No plan on error. Keep it in memory. Bind the reviewed revision, canonical
plan digest, owner pin and resource inventory to the change approval.

**Before every operation**, including provisioning, writes and submissions,
repeat the check with current metadata for every target. Pass the approved
project explicitly to all clients, resource parents and command invocations
(`project_flag` where supported), including IAM, Batch, managed credentials,
registry, logging and monitoring. Reject overrides and drift. Never fall back
to active settings. Require the exact approved plan and a separate spend
decision even on retries. In an isolated test with another active project,
omit the project, substitute that other project, then mismatch each effective
target. Require rejection before mutation and compare audit and inventory
before and after in both projects. A fixture only checks rejection in memory.

## Owner setup after authorization

Require a separate infrastructure allowance and change approval for setup.
Include backup, storage, transfer, restore, monitoring and idle costs. Pin the
private image by digest, record the worker conversion digest and bind each
workload to its own short-lived identity. Scope Secret Manager access to
a dedicated ingestion credential. Request only its pinned version through
the private API. Test access with a synthetic credential and verify denial
for all other identities. Never put credential
contents, service keys or static database passwords in configuration or logs.

- Use a private network with no public SQL endpoint. Require encrypted
  transport and Cloud SQL PostgreSQL 16 IAM authentication. Use the Python
  Connector with private IP and automatic IAM authentication for the SDK. Bind only
  necessary instance connection and login permissions. Confirm the
  [IAM login name](https://docs.cloud.google.com/sql/docs/postgres/iam-logins)
  for each account by removing the final `.gserviceaccount.com`.
- Start with fresh, isolated databases closed to all workload traffic.
  Use independent administrators and non-workload owners. Remove PUBLIC
  connect, temporary and create rights on every administrator-managed database,
  including maintenance and connectable template databases. Leave provider
  system objects untouched. Reserve `cloudsqladmin` and verify denial for
  every workload on any provider-managed database. Remove PUBLIC
  privileges on application schemas and functions. If the provider prevents
  isolation, hold activation and record the constraint.
  Inspect existing grants, inherited membership, role assumption, ownership,
  privileged attributes and default grants for **every** creator. Stop on
  any unexpected access, including via IAM groups or impersonation.
  Grant the provisioner explicit CONNECT on `postgres` only for the approved
  creation window and revoke it immediately afterward.
- Install reviewed object definitions while closed. The bootstrap SQL
  assumes a staging table, a guarded publication function and vetted SDK
  views with the names below. These are integration contracts. The test
  substitutes synthetic objects. Never deploy the test function or execute
  the plan SQL directly. The script cannot repair existing privileges. Keep network
  and login gates closed until all database and object checks pass.
- In the separate authority database, an independent administrator installs
  only approved protected Alembic revisions using the dedicated migration
  role. Check the target database and verify the applied revision before use.
  Create the producer IAM database user solely to bind a login name and
  role ID. Grant it neither instance connection nor IAM login permissions
  nor database CONNECT. Verify actual connection attempts fail.
  Use the owner-only enrollment interface for the producer, reviewer,
  approver and accountant. Record authenticated logins, role IDs, distinct
  producer and reviewer model identities and versions, the accountable
  approver and policy version. Never use run state as the authority store.

### Restricted database script

Use owner-approved GCP infrastructure tooling for the Cloud SQL instance.
[The script](../src/prima_cell_kg/provision.py) accepts existing psycopg
sessions only. It has no client factory or credential provider. Keep it
behind an independent administrator launcher with workload access denied.
Never expose these operations to the SDK, main agent or a job manifest.

For administrators, approve and verify a dedicated
[Cloud SQL Auth Proxy v2](https://docs.cloud.google.com/sql/docs/postgres/connect-auth-proxy)
per login with `--private-ip` and
[automatic IAM](https://docs.cloud.google.com/sql/docs/postgres/iam-logins)
(`--auto-iam-authn`). Bind the exact approved instance connection name and
use a local Unix socket directory accessible only to that administrator.
Connect psycopg through that socket with the pinned database and login.
Check the proxy identity, instance, encrypted upstream path, renewal and
local access denials. Stop if instance or session binding cannot be proven.
All transport setup and verification remain pending.

The owner pins distinct provisioner and migration account IDs and approved
Alembic revision IDs in the independent pin. Select the working history for
the working database, protected for authority, and serving only for both
snapshot databases. Use explicit packaged revision IDs. Verify they include
the required objects before approval. Baselines alone are test inputs.
Review the exact plan including grants, compute `plan_digest(plan)`, and
record that SHA-256 separately under change control. Never derive the
approved digest at execution. Approval must also bind code, expiry, tier,
instance and identities. Require an authenticated instance binding from the
connector and independently check the session belongs to that instance.
PostgreSQL database names alone cannot prove this.

For each authorized step, the launcher constructs a fresh
`prima_cell_kg.provision.Target` with settings and owner pin paths, the
independently approved digest, current effective and resource projects,
verified instance connection name and approved tier. Use fresh sessions
without role switching or ambient transactions. Stop on any error or drift.
Serialize changes per database and keep external login gates closed.

1. As the restricted provisioner with CREATEDB on the instance, call
   `create_empty(admin)` on an idle autocommit connection to `postgres`.
   It creates a database closed to connections, removes PUBLIC access and
   grants the selected migration administrator CREATE inside that database
   and CONNECT with grant option before enabling connections. Creation
   cannot roll back. After interruption inspect state independently and hold
   for reconciliation. Never retry by dropping or adopting an existing target.
2. Connect to the new database as provisioner and call `prepare(db)` to
   restrict the public schema and allow the selected migration administrator
   to manage objects. Remove provisioner access outside approved windows.
3. As the pinned migration administrator without CREATEDB, call
   `migrate(db)` on the existing database. It applies the selected Alembic
   history at READ COMMITTED through SQLAlchemy 2.x and verifies the exact revision. Record
   the committed result against the database, and for serving include it in
   the restricted generation catalog. Upgrade only under change approval
   with traffic drained. Never install raw SQL separately.
4. Keep consumers blocked during enrollment, loading and validation. Load
   eligible rows from verified Parquet through PostgreSQL `COPY FROM STDIN`
   for both initial serving builds and restores. Check keys, indexes and
   parity. Under separate approval call `grant(db)` as the same migration
   administrator. It rechecks the revision before issuing initial grants.
   Require a committed transaction, verify the revision again before use,
   and run the actual identity checks below before opening traffic. Reject
   unsupported or mismatched revisions. Withhold access on any failure.

### Expected application permissions

Grant only these operations. Test every other identity against each action,
including writes, deletes, grant changes and role assumption. Every login
with application CONNECT also receives public schema usage and read-only
access to that database's Alembic revision table for compatibility checks.
Verify the exact revision under that login and reject active row security
on revision metadata.

| Identity | Allowed after verification |
| --- | --- |
| Producer (main agent) | Submit bounded requests and edit separate run state only. No database or bucket access here. |
| External worker | Pull approved registry images and create unique staging objects. No database access. |
| Ingestion | Read the dedicated managed credential and approved staging objects. Insert into working `staging.candidate`. |
| Independent reviewer | Record verdicts through the authority interface using separately scoped review material. |
| Designated approver | Approve scope, routes and candidate digest through authority functions only. |
| Accountant | Read authority exposure, scope, route, reservation and receipt. Reserve and settle only through authority functions. |
| Publisher | Read approved staging objects, create release objects and invoke working `publication.promote(text)` after checks. |
| Builder | Read authorized frozen objects. Load only a closed generation via separately approved temporary access, then revoke. |
| Reader and sibling reader | Each connects only to its own database and selects its `sdk.projection`. |
| Provisioner | Approved creation, temporary maintenance CONNECT and initial database setup. No standing application data access. |

Batch limits are proposals only. The recovery workload needs a separately
approved submitter, runtime identity, job and account-use grants, logging,
registry pull and staging paths. Keep Batch closed until those bindings,
paths, denials and accounting have been verified under its recovery plan.

Release export and restoration checks also require separate approval.
Keep publication closed until an isolated exporter has verified access to
the frozen working view and a distinct export staging prefix. Assign and
verify a restore checker before accepting a final manifest. The worker
upload grants below cannot serve as export privileges.

Use separate restricted buckets per audience and rights partition, uniform
access and public access prevention. Restrict create and get to exact
approved prefixes. For each bucket both operations require a literal
object name starting with its full `object_prefix` including the trailing
slash. Verify the effective IAM condition on each binding and reject any
broader grant. Deny list, overwrite, delete and policy changes to
workloads. For releases require unique names and
[create-only preconditions](https://docs.cloud.google.com/storage/docs/request-preconditions).
Verify checksums, generation, counts and restoration before writing the final
manifest last. The proposed retention period must respect the
[storage limit](https://docs.cloud.google.com/storage/docs/bucket-lock)
and withdrawal policy. Require separate approval for an irreversible
retention lock. Hold publication until the lock and compatibility are
verified.
Never reuse a published name. Only the publisher can change the active pointer
after rechecking eligibility, scope, approvals, independent verdicts, receipts
and commitments. Hold on any missing or stale evidence. Promotion remains
blocked pending a reviewed read-only authority check in the publication
service. This plan grants the publisher no direct authority access.

## Verify before opening access

Keep a private dated record per check with operator, approver, revision,
policy, target, region, identity, expected and observed outcome, audit
reference and expiry. Mark each pending until observed. Stop on any failure,
isolate the target, revoke bindings and drain sessions before investigating.

1. **Accounting before dispatch.** Isolate destructive drills in separately
   approved disposable verification scopes with unique synthetic receipt
   namespaces and attempts. Never reuse operational receipts. Have the
   approver bind a finite scope, policy, expiry and each reviewed route to
   the independent ledger. Compare
   stored units, ceilings, receipt sources and maximum ages with the plan.
   Exercise denial of direct writes to scope, caps, approvals, verdicts,
   reservations and receipts, and cross-duty calls under real logins.
   Verify the agent cannot assume any privileged identity. Race reservations
   at the limit, replay an attempt and receipt, then check expiry, stale and
   conflicting receipts and interruption. Require atomic charging once,
   outstanding holds until independent settlement or verified cancellation,
   and a stop on conflict or unbounded spend. Record transaction outcomes.
   Only a newly committed true reservation can permit a new dispatch.
   On false or uncertain commit, reconcile without resubmitting. Settle at
   READ COMMITTED. Expect `settled` then `replay` for identical receipts.
   Commit `conflict` or `overrun` to preserve the hold and stop work.
   Confirm held scopes reject reservations. Independently verify a fresh
   operational scope and all bounds before any real dispatch.
2. **Every attempt, including smoke tests.** Enforce concurrency and attempt
   caps outside the agent. Count concurrent jobs across the run. Count the
   initial attempt and retries per work item across restarts. Apply all
   independent scope limits. Reserve the full maximum before dispatch under a
   unique attempt. For Slurm multiply requested CPUs and GPUs by wall seconds
   separately and reconcile against scheduler accounting. For Batch bound
   resources, duration, retries, transfer and rates in USD micros and verify
   against usage and billing. For models include the main session and all
   delegates under an enforced token cap with independent provider records.
   Never assume free usage. Require independently verified controls before
   the first submission on any route.
3. **Transfer.** Record owner approval for each direction, endpoint, region
   pair, data class, purpose, principal, permitted operations, retention and
   byte limit. Proposed paths are external Slurm worker to restricted staging
   over private HTTPS, approved registry to worker over private HTTPS and
   authorized in-network workload to private SQL via connector. External
   workers have no SQL path in this design. Before transfer, the owner must
   approve and verify the external cluster link to the VPC (VPN or private
   interconnect), DNS, firewall and private API routing for storage and
   registry. Require owner-approved workload identity federation with exact
   issuer, audience and subject binding to the worker account. Test private
   routing for token exchange and scoped impersonation, and denial for a
   different cluster principal. Hold if keyless authentication is unavailable.
   Within the VPC verify private SQL routing and DNS separately. Each SQL
   workload needs private HTTPS routes to the Cloud SQL Admin API and its
   credential source for [connector authentication](https://docs.cloud.google.com/sql/docs/postgres/connect-connectors).
   Require private API paths for staging reads by ingestion and publisher, release
   writes by publisher, release reads by builder and credential retrieval by
   ingestion. All paths remain pending. Deny other routes and
   model transfers by default. Verify rights including commercial use and
   provider transfer before admitting any source. Test a tiny synthetic
   worker upload and authorized reads by ingestion and publisher. Compare
   size and digest, verify wrong-prefix,
   wrong-identity, overwrite and delete denials, then arrange approved cleanup.
4. **Connection.** Test Admin API and credential access for approved SQL
   identities and denials for others. From each approved origin verify
   private routing, encrypted connector negotiation and
   `SELECT session_user, current_user, current_database()`.
   Force a new physical connection after the original token expires in the
   same process. Verify automatic renewal without manually supplied credentials
   and confirm a revoked login fails. Test every allow and denial above with
   actual workload identities. Require privilege errors on disallowed writes
   and failed reader connections to all other databases, including working,
   authority, sibling, maintenance (`postgres`) and templates. A timeout or
   missing object proves no denial.
5. **Serving.** Keep generation, audience, purpose, identity and status in a
   restricted catalog outside immutable manifests. Separate evaluation and
   inference. Activate only after membership, exclusion, digest, SDK parity
   and denial checks. On retirement block new opens, honor holds, drain and
   revoke, then verify the frozen manifest, all referenced objects, checksums
   and reconstruction dependencies. Block deletion if anything is missing or
   unverifiable. Remove only the verified exclusive copy. On withdrawal
   invalidate sessions and caches immediately. Restore only with current
   rights and exact parity from frozen artifacts. Test working backups and
   point-in-time recovery separately.

Run `uv run --locked pytest tests/test_development.py -m 'not postgres'` for
offline checks. Follow the [disposable PostgreSQL instructions](../README.md#postgresql-checks)
for grant tests. Each case creates and drops a unique test database and
removes its synthetic roles. Real cloud logins, network paths, token renewal,
provider policies, accounting administration and deployment remain pending.
