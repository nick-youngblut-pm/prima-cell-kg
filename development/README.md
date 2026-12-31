# Development access and verification

**Hold all live work.** This directory produces an offline configuration for
owner review. The separate restricted script changes databases only when
called with administrator sessions. No deployment is authorized. Synthetic
success says nothing about cloud access, spend authority or production.
Production needs independent configuration and approval.
**Cloud SQL bootstrap is unverified. Keep even empty setup on hold.**
See the [role requirements](#restricted-database-script) before planning setup.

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
   the external worker region separately. Supply the private Docker
   repository ID, a single image name and the approved SHA-256 digest
   of the Linux amd64 platform manifest from the [build record](../containers/README.md).
   Compare `gar.image` to the independently approved full image reference
   for conversion and Batch. The `registry` field is only the repository
   path. Hold on any mismatch. This plan assumes a pinned image.
   Initial repository creation and the first upload need a separate
   infrastructure change.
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

The plan binds the database names, enrolled identities and permitted restores. It does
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

- Provision or reuse the approved private Docker repository in Google
  Artifact Registry (GAR) as the sole development image source. Restrict
  the writer and readers below to that repository. Reject public, broad
  inherited or cross-project access. Build once with Cloud Build. Verify the pinned image
  digest on pull by both the converter and the Batch identity. Confirm
  each reader cannot push a fresh synthetic tag, change policy or delete an
  image. Verify denied pulls for unrelated accounts. Keep the conversion
  tool versions and private SquashFS digest with the GAR reference. Batch
  pulls the identical OCI digest directly. Compare synthetic results on
  both backends. All bindings, pushes, pulls and tests remain pending.
  Optional Flyte use requires separate approval, a compatible runtime
  and verified read-only pulls from the same repository by the selected
  workers. This plan grants no such access.
- Use a private network with no public SQL endpoint. Require encrypted
  transport and Cloud SQL PostgreSQL 16 IAM authentication. Use the Python
  Connector with private IP and automatic IAM authentication for the SDK. Bind only
  necessary instance connection and login permissions. Confirm the
  [IAM login name](https://docs.cloud.google.com/sql/docs/postgres/iam-logins)
  for each account by removing the final `.gserviceaccount.com`.
- Start with fresh, isolated databases closed to all workload traffic.
  Use dedicated non-workload owners. Remove PUBLIC
  connect, temporary and create rights on every administrator-managed database,
  including maintenance and connectable template databases. Leave provider
  system objects untouched. Reserve `cloudsqladmin` and verify denial for
  every workload on any provider-managed database. Remove PUBLIC
  privileges on application schemas and functions. If the provider prevents
  isolation, hold activation and record the constraint.
  Inspect existing grants, inherited membership, role assumption, ownership,
  privileged attributes and default grants for **every** creator. Stop on
  any unexpected access, including via IAM groups or impersonation.
- Keep login and network gates closed until all database and object checks
  pass. Use dedicated logins. A blank owner `iam_marker` forbids provider memberships. For direct service accounts, first confirm the actual
  [Cloud SQL system role](https://docs.cloud.google.com/sql/docs/postgres/users)
  and its privileges independently. Only `cloudsqliamserviceaccount` can
  be pinned. Each checked login must then belong to that NOLOGIN
  marker without ADMIN option. Only the administrator gets the four
  additional memberships below. Reject inverse grants, onward memberships,
  administrative attributes and object dependencies of the marker.
  The opt-in checks the administrator's marker grantor and all three
  flags before each role switch. For strict administration and for workloads
  under either policy, the script leaves marker grantor, SET and INHERIT
  verification to the operator. Record these checks separately.
  Keep deployment on hold if the provider requires incompatible access.
  Never modify a system role. Audit effective rights independently, including
  PUBLIC access on all databases. The script cannot repair existing grants.
- In the private database, the development administrator installs
  only approved protected Alembic revisions using the dedicated migration
  role. Check the target database and verify the applied revision before use.
  Create the producer IAM database user solely to bind a login name and
  role ID. Grant it neither instance connection nor IAM login permissions
  nor database CONNECT. Verify actual connection attempts fail.
  Use the owner-only enrollment interface for the producer, reviewer,
  approver, accountant and broker. Record authenticated logins, role IDs, distinct
  producer and reviewer model identities and versions, the accountable
  approver and policy version. Never use run state as the authority store.

### Restricted database script

Use owner-approved GCP infrastructure tooling for the Cloud SQL instance.
[The script](../src/prima_cell_kg/provision.py) accepts existing psycopg
sessions only. It has no client factory or credential provider. Keep it
behind an owner-controlled launcher with workload access denied.
Never expose these operations to the SDK, main agent or a job manifest.

**Development exception.** One keyless administrative service account can
assume all four roles. This separates object ownership and limits accidental
writes. Anyone controlling that login can switch between roles, change the
ledger and alter grants. Treat its compromise as compromise of every
development database. Keep impersonation, proxy access and change approval
outside workloads. The owner may act as temporary development DBA only.
This setup supplies no independent review, release approval, spending authority
or production access. Preserve independent administration for live controls.
Do not use the development login for any runtime duty.

Replace the old administrator table in the [pin](owner.example.toml) with
one top-level `administrator` service account ID and four distinct PostgreSQL
names in `[roles]`. Use lowercase identifiers matching
`[a-z][a-z0-9_]{0,62}`, avoiding system and provider names. The workload
settings stay unchanged. Check `service_accounts.administrator` against
the keyless identity, `sql.administrator` against its IAM database login
and `sql.roles` against the NOLOGIN inventory. Discard old plans and
obtain new approval before any change.

### Choose the development bootstrap policy

**Strict by default.** Omit the top-level `allow_postgres_creator` field
or leave it false. The plan includes `sql.allow_postgres_creator` in the
approved digest. Each owner role has just one member, the administrator,
with SET only. A bootstrap superuser grants these memberships in CI.
Any extra creator membership stops the operation.

**Development opt-in.** [PostgreSQL 16](https://www.postgresql.org/docs/16/role-attributes.html)
automatically grants ADMIN on a new role to its non-superuser creator.
The creator cannot remove that membership. The [grants it issues](https://www.postgresql.org/docs/16/sql-grant.html)
depend on keeping ADMIN. For a separately approved development instance
only, set `allow_postgres_creator = true` and
`iam_marker = "cloudsqliamserviceaccount"` in the owner pin and obtain
fresh plan approval. Never accept this setting from workload configuration.

The only permitted creator is the verified built-in [Cloud SQL `postgres`
login](https://docs.cloud.google.com/sql/docs/postgres/users). It must have
LOGIN, CREATEROLE and CREATEDB and lack SUPERUSER, REPLICATION and BYPASSRLS.
**This creator can regrant the roles, including to itself.** SET and INHERIT
are initially disabled on its owner memberships. Anyone controlling this
login can change that, so protect and audit it as a trusted DBA. Never give
its credentials or session to the launcher, workloads or SDK. The owner
may act as temporary development DBA only. No production, review, accounting
or release exception follows.

Verify every membership involving the creator, administrator or four
owners as role, member or grantor. The opt-in expects exactly ten rows.

| Role granted | Member | Grantor | ADMIN | SET | INHERIT |
| --- | --- | --- | --- | --- | --- |
| Each of four NOLOGIN owners | `postgres` | Bootstrap | Yes | No | No |
| Each of four NOLOGIN owners | Keyless administrator login | `postgres` | No | Yes | No |
| `cloudsqlsuperuser` | `postgres` | Bootstrap | No | Yes | Yes |
| `cloudsqliamserviceaccount` | Keyless administrator login | Bootstrap | No | Yes | Yes |

Bootstrap means the distinct superuser at [PostgreSQL 16 OID 10](https://github.com/postgres/postgres/blob/REL_16_STABLE/src/include/catalog/pg_authid.dat)
with its independently verified name. Assume both provider groups have
NOLOGIN, no elevated role attributes and no onward memberships. Check
the IAM marker restrictions above. [Google's documentation](https://docs.cloud.google.com/sql/docs/postgres/users)
associates LOGIN, CREATEDB and CREATEROLE with `cloudsqlsuperuser`
membership. Verify where these attributes reside before relying on this
policy. Elevated attributes on the group itself block setup.
These grantors, flags, provider roles
and catalog visibility are **unverified Cloud SQL assumptions**. Hold on
any discrepancy, missing record or inability to inspect. Never modify
provider roles or infer actual grants from the configuration.

**Before creating roles under the opt-in**, obtain separate approval and
authenticate the creator and instance independently. In that creator
session check the following read-only inventory, substituting the approved
login and role names. Record the results privately.

```sql
SHOW createrole_self_grant;
SELECT oid, rolname, rolcanlogin, rolsuper, rolcreatedb, rolcreaterole,
       rolreplication, rolbypassrls
FROM pg_catalog.pg_roles
WHERE oid = 10 OR rolname IN (
    'postgres', 'test-admin@example-test.iam', 'cloudsqlsuperuser',
    'cloudsqliamserviceaccount', 'app_provisioner', 'app_working',
    'app_protected', 'app_serving'
);
WITH actors AS (
    SELECT oid FROM pg_catalog.pg_roles
    WHERE rolname IN ('postgres', 'test-admin@example-test.iam')
)
SELECT g.rolname, r.rolname, m.grantor, m.admin_option, m.set_option, m.inherit_option
FROM pg_catalog.pg_auth_members m
JOIN pg_catalog.pg_roles g ON g.oid = m.roleid
JOIN pg_catalog.pg_roles r ON r.oid = m.member
WHERE m.roleid IN (SELECT oid FROM actors) OR m.member IN (SELECT oid FROM actors)
   OR m.grantor IN (SELECT oid FROM actors)
   OR r.rolname IN ('cloudsqlsuperuser', 'cloudsqliamserviceaccount');
```

Require exactly the five expected identities, no existing owner roles,
and only the last two rows of the table above. Verify the attributes
of each group separately from its login. Stop if
[`createrole_self_grant`](https://www.postgresql.org/docs/16/runtime-config-client.html#GUC-CREATEROLE-SELF-GRANT)
is unavailable or nonempty. It can add a self-grant alongside the automatic
ADMIN membership. Recheck in the same session immediately before creation.

**Synthetic illustration.** Only the provisioner has CREATEDB among
the four owners. The administrative login and the working, protected and
serving owners must all lack CREATEDB. Forbid SUPERUSER,
CREATEROLE, REPLICATION and BYPASSRLS for all five. The administrator
must own no application objects or databases. In CI a separate bootstrap
superuser supplies the strict grants. The opt-in test instead uses a
synthetic non-superuser named `postgres` to execute these statements.

```sql
CREATE ROLE app_provisioner NOLOGIN CREATEDB;
CREATE ROLE app_working NOLOGIN;
CREATE ROLE app_protected NOLOGIN;
CREATE ROLE app_serving NOLOGIN;
GRANT app_provisioner, app_working, app_protected, app_serving
    TO "test-admin@example-test.iam" WITH INHERIT FALSE, SET TRUE, ADMIN FALSE;
```

### Verify before database changes

The script does not create roles or repair memberships. Before any real
role creation, require separate authorization and verification of the
instance, built-in identities, initial grants and audit trail. After
creation, reconcile the creation events, role names, OIDs and grantors with
the approved change record. Confirm the grants came from that built-in
creator, with no role replacement or intervening regrant. Names and current
catalog rows alone cannot prove this history. Keep authenticated evidence
and independent signoffs outside the launcher and checkout.
The verifier compares all flags. In the disposable PostgreSQL 16 test,
revoking creator ADMIN with RESTRICT fails while its delegated grant
exists. CASCADE would remove that grant too. This tests the dependency
but cannot demonstrate a rejection with only the ADMIN flag changed.

For the opt-in only, the trusted launcher supplies a fresh
`verified_postgres` argument to `Target` on each call. Use
`prima_cell_kg.provision.VerifiedPostgres` with the verified
`connection_name`, `approved_digest`, `postgres_oid`, `bootstrap_name`,
`administrator_oid` and `role_oids`. The latter maps exactly
`provisioner`, `working`, `protected` and `serving` to integer OIDs in
any order. Never populate these records from the session being checked.
The object carries trusted inputs and cannot authenticate them. Omit
it in strict mode. Evidence for another instance, digest or identity
must never be reused.

Approve and verify a dedicated
[Cloud SQL Auth Proxy v2](https://docs.cloud.google.com/sql/docs/postgres/connect-auth-proxy)
with `--private-ip` and
[automatic IAM](https://docs.cloud.google.com/sql/docs/postgres/iam-logins)
(`--auto-iam-authn`). Bind the exact approved instance connection name and
use a local Unix socket directory accessible only to that administrator.
Connect psycopg through that socket with the pinned database and login.
Check the proxy identity, instance, encrypted upstream path, renewal and
local access denials. Stop if instance or session binding cannot be proven.
All transport setup and verification remain pending.

Pin approved Alembic revision IDs and use three distinct physical names.
The `working` and `authority` steps both target `databases.private`.
Only `snapshot` and `sibling` use the serving history, one fresh database
per reader. Split configurations are rejected. Do not copy records,
rename, combine, stamp or adopt existing installations. Reconcile them
under a separate approved plan. Use explicit packaged revision IDs. Verify they include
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
verified instance connection name and approved tier. Serialize changes to
roles, memberships and grants across the instance until the final commit.
The migration lock covers only its own database. Keep external login gates
closed throughout.

Use a fresh idle connection per call, with the same pinned login, no
pooling, startup role, prior role switch or ambient transaction. Close it
afterward even on failure. The script verifies the database, client login,
`session_user`, initial `current_user`, role attributes and memberships.
It selects and checks the effective owner using
[`SET LOCAL ROLE`](https://www.postgresql.org/docs/16/sql-set-role.html).
Creation and the restore loader span transactions, so they use session
selection and return to the login with `SET ROLE NONE`, closing the
connection if that reset cannot be verified. Record both identities,
step, target, time and result in restricted audit evidence.

1. For the private database use the `working` step once. For each reader
   use its own step once. Only during creation may the bootstrap DBA grant
   `GRANT CONNECT ON DATABASE postgres TO "test-admin@example-test.iam"`.
   From the keyless login on `postgres`, run the read-only
   `target.verify_bootstrap(admin, maintenance=True)`. Close the session.
   Call `create_empty(admin)` on a fresh idle autocommit connection to `postgres`.
   The provisioner owns the new database, removes PUBLIC access and gives
   the login plain CONNECT. Only the protected or serving owner can delegate
   CONNECT on its target. The creation itself cannot roll back. Close the
   connection and have the DBA immediately run
   `REVOKE CONNECT ON DATABASE postgres FROM "test-admin@example-test.iam"`
   even on failure. Verify effective CONNECT is false and test denial with
   a fresh session. Stop and reconcile any interruption. Never drop or
   adopt a target on retry.
2. On the new database run `target.verify_bootstrap(db, maintenance=False)`.
   This rechecks the role graph and maintenance revocation. Every operation
   repeats these checks before switching roles. Call `prepare(db)` on a
   fresh connection to restrict `public` and permit
   the corresponding owners to install their objects. This and subsequent
   operations reject lingering maintenance access. **For empty closed setup,
   stop here.** Keep workloads out and end the access window as described
   below. Later steps require separate approval.
3. For the private database call `migrate(db)` once per history.
   The working owner uses `working` through `w011_report_coverage` and owns
   `kg`, `snapshot_catalog` and the public rights ledger. The protected owner
   uses `authority` through the protected head and owns `authority` and
   `rehearsal`. Each owns only its own revision table. Use
   `working.seal_private(db)` to revoke both CREATE grants from both owners.
   Keep the provisioner outside application operations.
4. On `working` call `stage_working(db)` to grant the private services
   named working rights and the protected owner revision visibility.
   On `authority` call `enroll(db)` for the pinned [principals](../docs/authority.md)
   after independently reconciling model names and versions. Call `grant_authority(db)`
   under separate approval. This verifies both histories, enrollment and
   isolation, registers the publication login, checks object ownership and
   grants and opens CONNECT in one transaction. Withhold external login
   on any failure. Changes and rotation require a separately approved
   drain, audit, revocation and re-enrollment procedure.
5. For **snapshot or sibling**, leave the prepared database empty.
   Never call `migrate` on serving targets. Keep the independent
   [export rehearsal](../docs/export.md) on its own separately provisioned
   target and loader login. Do not pass this administrative session to it.
   For a separate reader copy the owner pins the approved final manifest SHA-256 in
   `manifest_sha256`. A blank entry disables that restore. Review the new
   plan digest and bind approval to the generation, reader, audience,
   purpose, policy, content, current rights and exact immutable files.
   Call `restore_and_grant(db, directory)` as the development administrator
   with an idle, exclusive connection and an independently staged directory.
   The script calls [`restore_release`](../docs/export.md) on this fresh,
   closed database. The loader applies the serving revision sealed in the
   release before copying verified Parquet through `COPY FROM STDIN`. Pin the
   same revision in the plan (`s002_report_coverage` for new exports). A
   mismatch leaves the copy closed.
   After the private load commits, the provisioner revokes serving CREATE
   on the database and public schema. The script rechecks the target and
   reader, read-only views, revision, sealed files and restored results
   under the migration lock before granting access in one transaction.
   Treat any failure as a hold. A loaded copy can remain closed. Reconcile
   uncertain commits independently and use a new generation for a rebuild.
   Use a fresh reader or drain and revoke its previous access first.
   Explicit database grants outside the plan also block the new grant.

**End every access window**, including after preparation alone, either
grant step or any failure. Close administrator sessions and the proxy.
For the opt-in, also close built-in `postgres` sessions and end temporary
creator access. Disable the access path or rotate the creator credential
under the approved procedure and verify the previous access fails.
Have the authorized operator withdraw temporary impersonation, instance
connection and IAM database login permissions. Verify that new connections
and impersonation fail. Have the authorized operator check
`pg_stat_activity` across the entire instance for the administrator and,
under the opt-in, the creator. Drain or terminate remaining sessions under
the approved procedure and record a verified zero count per login. Hold if
visibility or termination authority is insufficient. Preserve target
CONNECT and recheck all memberships against the approved record, including
the marker when pinned and all ten rows under the opt-in. Hold on any
drift. Maintenance CONNECT must already be revoked. For another approved
window, independently verify unchanged grants
and restore only the temporary external permissions for that window.

Record each committed revision and serving generation privately. Verify
revision, key and index integrity, SDK parity and real identity denials
before opening traffic or registering availability. The script supports
only the synthetic default exploration projection. A sibling exercises
database isolation. Formal evaluation, exclusions, live activation and
retirement require separate controls.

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
| Image publisher | Repository writer for approved builds only. No database access. Separate from the release publisher. |
| Converter | Repository reader for conversion to private SquashFS only. No database access. |
| Batch pull identity | Repository reader for direct pulls only. No database access. |
| External worker | Use the private converted image and create unique staging objects. No registry or database access. |
| Ingestion | Read the dedicated managed credential and approved staging objects. No database access. |
| Admission service | Read working inputs and review controls. Lock both histories and append batches, evidence, changes and rejections. |
| Publication service | Verify working inputs, validation and review controls. Serialize and record a synthetic generation through protected functions. |
| Independent reviewer | Record verdicts through the authority interface using separately scoped review material. |
| Designated approver | Approve scope, routes and candidate digest through authority functions only. |
| Accountant | Read authority exposure, scope, route, reservation and receipt. Settle through the authority function. Cannot reserve. Confirm rehearsal accounting separately. |
| Broker | Read the same ledger tables and reserve. Cannot settle, cancel or confirm. Holds the run checkpoints and submits jobs. |
| Publisher | Read approved staging objects and create release objects after checks. No database access. |
| Builder | Read authorized frozen objects. No database access. |
| Reader and sibling reader | Each connects only to its own database and reads the `serving` views for snapshot, relationship, evidence, reporting, lineage, dependency, context, term and component. No access to `projection` tables. |
| Development administrator | Temporary setup only. Can select any of the four owners. Deny workload access to the login and every owner role. |

**Transaction boundary.** Each trusted service owns a single READ COMMITTED
transaction in the private database. Restrict its credentials to the approved
process. Admission can insert directly and the publication function relies
on external verification by trusted code. Neither is a general SQL endpoint.
The working lock calls a protected owner function that takes only ledger
locks. Publication serializes history and locks controls before verification.
Disabling the enrolled reviewer in `authority.principal` first invalidates
the review. If the service holds the locks first, the update waits for commit.
These locks cover application records only. For a database login or IAM
revocation, also disable the protected principal or independently block new
traffic and drain in-flight sessions before relying on the change.
Restore to a separate closed database
can leave a private copy after failure and never grants availability.
[Disposable checks](../tests/test_private_database.py) verify both orders.
Keep deployment on hold for real identity, network, denial, accounting and
operator evidence. No unattended authorization is granted.

Batch limits are proposals only. The [handoff tool](../tools/batch_handoff.py)
accepts only `batch_pull` as the job's worker, because that identity can read
the registry. It rejects every other account. Grant it repository read, Batch
agent reporting and log writing, nothing else. The job has no external IP.
Its subnetwork needs private Google access, a default route to the internet
gateway and permitted egress to reach the registry and the Batch, logging and
storage APIs. It needs no address translation. Keep Batch closed until submitter,
job and account-use grants, denials and accounting are verified.

`checkpoint_bucket` holds only run checkpoints. Only the `broker` identity may
use it. The [permission list](../containers/README.md#permissions) names what
each identity needs. Give no other workload access. `development_project_number` in the owner pin proves who owns
that globally named bucket.

`batch_billing_tolerance_usd_micros` in the owner pin is the most a final Batch
bill may differ from priced usage, per job and in either direction. It is
required and the code refuses more than 50,000 millionths (0.05 USD), the limit
the owner approved for M1 development. Zero demands equality. The billed amount
is charged. The tolerance never raises a reservation. The workload settings and
run files cannot set it. Any change alters the Batch request and needs a new
scope approval.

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

Never reuse a published name. The storage `publisher` reads approved staging
objects and creates release objects. It has no database access. Only the
`publication` service login can record a synthetic generation after checking
eligibility, scope, approvals, independent verdicts, receipts and commitments.
Hold on missing or stale evidence. Deployment requires a separately approved
handoff of verified files from the storage reader and a closed restore session
from the isolated loader. Neither handoff is configured here. Keep service
credentials separate. Production pointer authority remains unassigned.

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
   over private HTTPS, private GAR to converter and Batch over private HTTPS and
   authorized in-network workload to private SQL via connector. External
   workers have no SQL path in this design. Before transfer, the owner must
   approve and verify the external cluster link to the VPC (VPN or private
   interconnect), DNS, firewall and private API routing for storage and
   registry. Require owner-approved workload identity federation with exact
   issuer, audience and subject bindings for worker and converter separately. Test private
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
   and failed reader connections to all other databases, including private,
   sibling, maintenance (`postgres`) and templates. A timeout or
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
offline checks. Run the grant tests only on the fresh, disposable PostgreSQL
16 CI cluster. A separate disposable container uses the same pinned image
with a different bootstrap name so a non-superuser can be named `postgres`.
The tests temporarily change the default maintenance database
ACL, create and drop test databases and remove the synthetic roles. Real cloud logins, network paths, token renewal,
provider policies, accounting administration and deployment remain pending.
