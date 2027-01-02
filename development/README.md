# Development access and verification

**Every live action needs its own owner approval.** The offline plan and
the [operator commands](../src/prima_cell_kg/live.py) grant none. They cover
synthetic development only. Synthetic success says nothing about spend
authority or production, which needs independent configuration and approval.
**The Cloud SQL role assumptions are unverified.** Run the
[inventory](#check-the-roles-first) before creating any role or database and
hold on every difference.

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
   one approved cloud region for SQL, buckets and registry, the same as the Union cluster's. Record
   the external worker region only for an approved Slurm cluster. Without one,
   delete `worker_region` and the `worker` and `converter` accounts together.
   Supply the private Docker
   repository ID, a single image name and the approved SHA-256 digest
   of the Linux amd64 platform manifest from the [build record](../containers/README.md).
   Compare `gar.image` to the independently approved full image reference
   for conversion and the Union job. The `registry` field is only the repository
   path. Hold on any mismatch. This plan assumes a pinned image.
   Initial repository creation and the first upload need a separate
   infrastructure change.
3. In the trusted controller, pass the explicit effective target of the
   provisioner, command or client and the independently verified project of
   the resource (its parent for creation). Use an owner-approved inventory
   for offline planning. For existing globally named buckets check ownership
   by project number against trusted metadata, even on reads. Stop if target
   resolution is unavailable or ambiguous.

```bash
uv sync --locked --no-dev --extra live
LIVE=(uv run --no-sync python -m prima_cell_kg.live
      --settings "$SETTINGS" --owner-pin "$OWNER_PIN" --project "$PROJECT")
"${LIVE[@]}" plan
```

This prints the plan and its SHA-256 without contacting a provider. Review
the plan, then have the owner record that digest under change control. Never
take the approved digest from the command that uses it.

The plan binds the database names, enrolled identities and permitted restores. It does
not validate provider availability, authenticate inputs or install grants.
No plan on error. Keep the output private. Bind the reviewed revision, canonical
plan digest, owner pin and resource inventory to the change approval.

**Before every operation**, including provisioning, writes and submissions,
repeat the check with current metadata for every target. Pass the approved
project explicitly to all clients, resource parents and command invocations
(`project_flag` where supported), including IAM, managed credentials,
registry, logging and monitoring. Name the planned Union organization, project,
domain and queue on every job. Reject overrides and drift. Never fall back
to active settings. Require the exact approved plan and a separate spend
decision even on retries. In an isolated test with another active project,
omit the project, substitute that other project, then mismatch each effective
target. Require rejection before mutation and compare audit and inventory
before and after in both projects. A fixture only checks rejection in memory.

## Owner setup after authorization

Require a separate infrastructure allowance and change approval for setup.
Include backup, storage, transfer, restore, monitoring and idle costs. Pin the
private image by digest and bind each
workload to its own short-lived identity. Scope Secret Manager access to
a dedicated ingestion credential. Request only its pinned version through
the private API. Test access with a synthetic credential and verify denial
for all other identities. Never put credential
contents, service keys or static database passwords in configuration or logs.

- Provision or reuse the approved private Docker repository in Google
  Artifact Registry (GAR) as the sole development image source. Restrict
  the writer and readers below to that repository. Reject public, broad
  inherited or cross-project access, except the one cluster account below. Build once with Cloud Build. Verify the pinned image
  digest on pull by every planned reader. Confirm
  each reader cannot push a fresh synthetic tag, change policy or delete an
  image. Verify denied pulls for unrelated accounts. The Union
  cluster pulls the pinned OCI digest directly with its node account, `gar.cluster_reader`
  in the plan. That account belongs to another cloud project, so the owner must approve
  its read access to this one repository. All bindings, pushes, pulls and tests remain pending.
- Use a private network with no public SQL endpoint. Require encrypted
  transport, connector enforcement and Cloud SQL PostgreSQL 16 IAM
  authentication. Run every command from a host inside that network. Bind only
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
  administrative attributes and object dependencies of the marker, except
  the [one approved object](#the-one-object-the-marker-may-own).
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
sessions. The [session factory](../src/prima_cell_kg/cloudsql.py) opens them
through the [Cloud SQL Python Connector](https://github.com/GoogleCloudPlatform/cloud-sql-python-connector#readme),
which supports psycopg 3, with private IP and automatic IAM authentication.
It takes the project and instance from the operator, never from the active
gcloud configuration. Before connecting it checks the approved digest and
compares the provider's instance record with the plan.

Each command impersonates only the service account for its duty. Grant an
operator permission to impersonate just the accounts for that person's own
duties, for one approved window. Anyone who can impersonate both the
approver and the accountant, or the broker and the accountant, defeats the
separation. A shared host identity must have none of these permissions.
Never expose these commands to the SDK, main agent or a job manifest.

**Run on the VM, logged in as yourself.** These commands cannot use the
[SOCKS5 forward](../containers/README.md#database-route) that the compute tool
uses, because the Python connector ignores `ALL_PROXY`. Run them on that VM,
which also needs private Google access and HTTPS egress to Google APIs. The VM
has no identity of its own. Each operator connects as their own user, runs
`gcloud auth application-default login --disable-quota-project` with their own
account and **must run `gcloud auth application-default revoke` before
leaving**, even after a failure. Until then, anyone who controls the VM can act
as that person. Never share the VM user or that login. The commands refuse a
service account key or the host's own service account. They ask Google who
is logged in and write that email to the evidence as `operator`, so a reviewer
can check that different people approved and accounted. If Google asks for
a quota project, only the approved project is accepted.

Unset every `PG*` variable, `STORAGE_EMULATOR_HOST`, `API_ENDPOINT_OVERRIDE`
and `GOOGLE_CLOUD_UNIVERSE_DOMAIN` first. They can redirect a session or a
token to another host, so the commands stop before creating any client.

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
with its independently verified name. Assume the IAM marker has NOLOGIN, no
elevated role attributes and no onward memberships. Check its other
restrictions above.

**`cloudsqlsuperuser` must match exactly.** The owner approved the state read
from a managed PostgreSQL 16 instance: LOGIN, CREATEDB and CREATEROLE without
SUPERUSER, REPLICATION or BYPASSRLS, and only these memberships, all granted by
Bootstrap. Any other attribute, member, membership or grant by the group is a
hold, and so is a missing one.

| Role granted | Member | ADMIN | SET | INHERIT |
| --- | --- | --- | --- | --- |
| `cloudsqlsuperuser` | `postgres`, `cloudsqlagent`, `cloudsqlimportexport`, `cloudsqllogical` | No | Yes | Yes |
| `pg_checkpoint` | `cloudsqlsuperuser` | Yes | Yes | Yes |
| `pg_monitor`, `pg_signal_backend` | `cloudsqlsuperuser` | No | Yes | Yes |
| `pg_read_all_settings`, `pg_read_all_stats`, `pg_stat_scan_tables` | `pg_monitor` | No | Yes | Yes |

`postgres` inherits these rights. It can read monitoring data, including the
SQL text of other sessions, end sessions of roles that are not superusers and
force checkpoints. Never put a secret in a SQL statement. The checks also hold
if `pg_checkpoint` or `pg_signal_backend` belongs to any role, or `pg_monitor`
to any role but the three listed. **They do not follow those three further.**
Confirm separately that `pg_read_all_settings`, `pg_read_all_stats` and
`pg_stat_scan_tables` belong to no role. No login, owner or workload in this
plan may belong to the group.

Google can change its roles, so check every instance. The memberships of the
four owners and the administrator are **unverified Cloud SQL assumptions**
until setup runs. Hold on any discrepancy, missing record or inability to
inspect. Never modify provider roles or infer actual grants from the
configuration.

#### The one object the marker may own

On the observed instance, `cloudsqliamserviceaccount` owns one relation in
`cloudsqladmin`, Google's own database. **We cannot say what it is**, because
Cloud SQL refuses logins to that database. Members inherit the owner's rights,
so the owner approved a narrow exception that rests on two conditions:

- **The marker has this object or none.** It must be a single relation, owned
  rather than granted, in a `cloudsqladmin` that belongs to Bootstrap. Any second
  object, other kind of object, grant or other database is a hold.
- **`cloudsqladmin` refuses every planned account.** The inventory and both
  maintenance steps try it as the administrator. The drill tries it as every
  other planned account, so run that target before any job. Later setup steps do
  not repeat the attempt. Hold if an account connects or a refusal is unclear.

The checks cannot notice if Google replaces the object with another single
relation there. The exception covers synthetic data only. Obtain a new owner
decision before loading any other data.

#### Check the roles first

After the infrastructure owner creates the administrator's IAM database user
and before anything else is created, the DBA opens the maintenance window.
Remove PUBLIC rights from `postgres` and `template1`, then run
`GRANT CONNECT ON DATABASE postgres TO "test-admin@example-test.iam"`.
Without both, the inventory cannot connect or cannot come back clean. Then run:

```bash
APPROVED=(--approved-digest "$DIGEST" --instance "$CONNECTION_NAME" --evidence "$EVIDENCE")
"${LIVE[@]}" inventory "${APPROVED[@]}"
```

It connects to `postgres` as the administrator, changes nothing and lists
every difference from the assumptions above at once. It checks the server
version, role attributes, every member of `cloudsqlsuperuser` and the IAM
marker, both directions of membership with each grantor and flag, what the
group's three predefined roles belong to, objects tied to the marker, that
`cloudsqladmin` refuses the administrator, `createrole_self_grant` defaults and overrides,
existing owner roles or planned databases (even closed ones), and PUBLIC or login rights on
each database. Workload logins appear only once they exist. Any difference
is a hold for the owner to resolve. Never edit a provider role or relax the
script to clear one. A clean result approves nothing. Revoke the CONNECT grant if creation does
not follow in the same window. The temporary DBA must
still run `SHOW createrole_self_grant` in the creator session immediately
before creation, because a connection option can change it there.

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

The commands do not create roles or repair memberships. Before any real
role creation, require separate authorization and verification of the
instance, built-in identities, initial grants and audit trail. After
creation, reconcile the creation events, role names, OIDs and grantors with
the approved change record. Names and current catalog rows alone cannot
prove this history. Keep authenticated evidence and independent signoffs
outside the checkout.

For the opt-in only, write those verified facts to a private TOML file and
pass it as `--creator-record` on every provisioning call. It holds
`connection_name`, `approved_digest`, `postgres_oid`, `bootstrap_name`,
`administrator_oid` and a `[role_oids]` table with `provisioner`, `working`,
`protected` and `serving`. Never fill it from the session being checked or
reuse it for another instance, digest or identity.

Pin approved Alembic revision IDs and use three distinct physical names.
The `working` and `authority` tiers both target `databases.private`.
Only `snapshot` and `sibling` use the serving history, one fresh database
per reader. Do not copy records, rename, combine, stamp or adopt existing
installations. Serialize changes to roles, memberships and grants across the
instance. The migration lock covers only its own database.

### Run one step at a time

```bash
"${LIVE[@]}" provision STEP "${APPROVED[@]}" --tier TIER --creator-record "$CREATOR"
```

Each call runs exactly one step on a fresh connection and closes it. No step
runs another. `EVIDENCE` must be an owner-only directory outside any
checkout. The command writes the intent there before connecting, then the
operator, identities, target and result. A file without a `finished` or
`failed` line means the outcome is unknown. Exit status 0 means success, 1 a completed action that
did not pass and 2 a hold. On a hold, reconcile before retrying.

| Order | Step | Tier | Effect |
| --- | --- | --- | --- |
| 1 | `check-maintenance` | `working`, `snapshot` or `sibling` | Read-only role check on `postgres`, during the temporary CONNECT grant below |
| 2 | `create` | Same | Create one closed database |
| 3 | `check` | Same | Repeat the role check on the new database |
| 4 | `prepare` | Same | Restrict `public` and allow the owners to install objects. **Stop here for empty setup.** |
| 5 | `migrate` | `working`, then `authority` | Apply `w011_report_coverage` and `p004_calibration` under separate owners |
| 6 | `seal` | `working` | Revoke CREATE from both owners |
| 7 | `stage` | `working` | Grant named working rights to the two services |
| 8 | `enroll` | `authority` | Enroll the pinned [principals](../docs/authority.md) |
| 9 | `grant` | `authority` | Verify everything and open CONNECT in one transaction |
| 10 | `restore` | `snapshot` or `sibling` | After steps 1–4 for that tier, load `--directory`, verify it and grant its reader |

The administrator may hold CONNECT on `postgres` only for the
[inventory](#check-the-roles-first) and steps 1 and 2. Revoke it immediately
afterwards, even on failure. Creation cannot roll
back. Never drop or adopt a target on retry.

Never migrate a serving target. Pin the approved manifest SHA-256 in
`manifest_sha256` first. A blank entry disables that restore. Pin the serving
revision sealed in the release too (`s002_report_coverage` for new exports).
A mismatch leaves the copy closed. A new pin needs a new digest and approval. A failed restore can leave a loaded, closed copy.
Use a new generation for a rebuild. Keep the independent
[export rehearsal](../docs/export.md) on its own target and login.
Changes and rotation require a separately approved drain, audit, revocation
and re-enrollment procedure.

**End every access window**, including after preparation alone, either
grant step or any failure. Close administrator sessions.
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
| Image publisher | Repository writer for approved builds only, and read of build sources under `build-source/` in the dev bucket. No database access. Separate from the release publisher. |
| Converter | Slurm only, otherwise not created. Repository reader for conversion to private SquashFS only. No database access. |
| `batch_pull` | Repository reader to resolve the image digest only. Runs no job. No database access. |
| Cluster node account | Belongs to the Union cluster. Repository reader for the job's pull only. No database or bucket access. |
| External worker | Slurm only, otherwise not created. Use the private converted image. No bucket, registry or database access. |
| Ingestion | Read the dedicated managed credential. No bucket or database access. |
| Admission service | Read working inputs and review controls. Lock both histories and append batches, evidence, changes and rejections. |
| Publication service | Verify working inputs, validation and review controls. Serialize and record a synthetic generation through protected functions. |
| Independent reviewer | Record verdicts through the authority interface using separately scoped review material. |
| Designated approver | Approve scope, routes and candidate digest through authority functions only. |
| Accountant | Read authority exposure, scope, route, reservation and receipt. Settle through the authority function. Cannot reserve. Confirm rehearsal accounting separately. |
| Broker | Read the same ledger tables and reserve. Cannot settle, cancel or confirm. Holds the run checkpoints and submits jobs. |
| Publisher | Create release objects after checks. No database access. |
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

The `[batch]` limits cover container jobs on Union and are proposals only. The
[handoff tool](../tools/batch_handoff.py) binds each request to the `[union]`
table: organization, project, domain, queue and cluster. Recovery rejects a run
whose record names another queue or cluster. The cluster is shared, and its pods
have network access and a shared identity that this plan does not control, so
only synthetic work may run there. Keep the route closed until the sign-in, the
image pull and accounting are verified.

**Two buckets.** `dev_bucket` holds working files under two fixed prefixes.
`build-source/` is for image builds and only `image_publisher` reads it.
`checkpoints/` is for run checkpoints and only `broker` uses it. Condition each
grant on its prefix. `release_bucket` holds finished releases and must be
separate, because its retention period covers the whole bucket and would block
checkpoint updates. The [permission list](../containers/README.md#permissions)
names what each identity needs. Give no other workload access. Remove the
default grants to project editors and viewers from both buckets.
`development_project_number` in the owner pin proves who owns a globally named
bucket.

**Job charges.** Union sends no bill for one job. The ledger charges its recorded
seconds, queue included, at the rate in the run file. The rate is part of the
request, so any change needs a new scope approval. The owner approves a rate
above the real cost, because nothing independent confirms the amount.

Release export and restoration checks also require separate approval.
Keep publication closed until an isolated exporter has verified access to
the frozen working view and a private local export directory. Assign and
verify a restore checker before accepting a final manifest.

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

Never reuse a published name. The storage `publisher` creates release
objects from a sealed local export. It has no database access. Only the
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

1. **Denials and accounting before dispatch.** Run the drill right after
   `grant` and before any other record exists, once per target:

   ```bash
   for target in private postgres template1 cloudsqladmin; do
     "${LIVE[@]}" drill "$target" "${APPROVED[@]}" || break
   done
   ```

   After a restore, repeat it with `snapshot` and `sibling`. The drill
   connects as every planned identity. A login without access must be refused
   by the database, or refused a connection certificate if it has no database
   user. Failing to read the instance record proves nothing. A login with
   access tries every table, sequence, function, schema, role and grant-option
   action outside its [permissions](#expected-application-permissions).
   On `private` it also races four reservations for one budget, settles one
   receipt twice at once and reports a changed receipt. It always ends by
   holding its own scope, even after a failure, Ctrl-C, SIGHUP or SIGTERM. The
   evidence names the scope before approving it and keeps every check so far.
   If the last check is not `held`, or the process was killed outright, the
   scope accepts work until it expires within 15 minutes. The
   administrator is listed as `untested`. Verify its closed access separately.
   Automatic promotion is [withheld here](../docs/promotion.md), so the drill
   expects the publication login to be denied it. A timeout, missing object or failed impersonation counts as a
   failure. It refuses a private database with other records and any release
   except the synthetic fixture. Its operator needs temporary impersonation of
   every planned account. Withdraw that before anyone approves an operational
   scope. Check late receipts and interrupted sessions separately.

   The designated approver then runs `approve-scope`, `allow-route` and
   `approve-candidate`. Limits cannot exceed the approved plan. The broker
   runs `reserve` and the accountant runs `settle`. Neither can do the other. Run each with `--help` for its arguments.
   Dispatch only after `reserve` exits 0. Status 1 marks a replay.
   `settle` takes a JSON receipt and the SHA-256 that the metering source
   confirmed through a separate channel. Status 1 marks a committed `conflict`
   or `overrun`, which holds the scope. The digest pins the bytes. It cannot
   show that the source is honest.
2. **Every attempt, including smoke tests.** Enforce concurrency and attempt
   caps outside the agent. Count concurrent jobs across the run. Count the
   initial attempt and retries per work item across restarts. Apply all
   independent scope limits. Reserve the full maximum before dispatch under a
   unique attempt. For Slurm multiply requested CPUs and GPUs by wall seconds
   separately and reconcile against scheduler accounting. For Union bound
   resources, duration, retries and rates in USD micros and charge the recorded
   time at the approved rate. For models include the main session and all
   delegates under an enforced token cap with independent provider records.
   Never assume free usage. Require independently verified controls before
   the first submission on any route.
3. **Transfer.** Record owner approval for each direction, endpoint, region
   pair, data class, purpose, principal, permitted operations, retention and
   byte limit. Without an approved Slurm cluster, only the Union image pull and in-network
   SQL paths apply, and no external link, federation or converter is set up.
   Otherwise the proposed paths are private GAR to converter and Union over HTTPS and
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
   Require private API paths for release
   writes by publisher, release reads by builder and credential retrieval by
   ingestion. All paths remain pending. Deny other routes and
   model transfers by default. Verify rights including commercial use and
   provider transfer before admitting any source. Test a tiny synthetic
   object under each prefix. Compare size and digest, verify wrong-prefix,
   wrong-identity, overwrite and delete denials, then arrange approved cleanup.
   A cluster that must upload files needs its own approved storage rule.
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
5. **Serving.** First [seal the synthetic release](../docs/fixture-regression.md#seal-the-release)
   away from this instance. `archive` uploads it as the publisher
   while the builder verifies each object. It writes the pinned generations to
   a new private file, `--pins`. Before uploading it checks that path, the
   builder's access and that the release is absent. After a failure follow
   [the recovery steps](../docs/export.md#recover-a-partial-archive). `fetch` recovers exactly those generations into a fresh directory
   for `restore`. `storage-denials` confirms that every other identity gets a
   403 on the pinned manifest. `read` prints sorted relationships and lineage
   for one exact context under the reader's login.
   Keep generation, audience, purpose, identity and status in a
   restricted catalog outside immutable manifests. Separate evaluation and
   inference. Activate only after membership, exclusion, digest, SDK parity
   and denial checks. On retirement block new opens, honor holds, drain and
   revoke, then verify the frozen manifest, all referenced objects, checksums
   and reconstruction dependencies. Block deletion if anything is missing or
   unverifiable. Remove only the verified exclusive copy. On withdrawal
   invalidate sessions and caches immediately. Restore only with current
   rights and exact parity from frozen artifacts. Test working backups and
   point-in-time recovery separately.

Run `uv run --locked pytest -m 'not postgres'` for offline checks. Run the
grant tests only on the fresh, disposable PostgreSQL 16 CI cluster. They
change the maintenance database ACL and create and drop roles and databases.
Never point them at an administered instance. The
[command tests](../tests/test_operator_postgres.py) replace only the transport.
Real cloud logins, network paths, token renewal, provider policies and
deployment remain pending.
