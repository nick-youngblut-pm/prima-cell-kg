# Adopt an existing development deployment

This root tracks six dedicated resources. It rejects infrastructure changes
during adoption. It cannot authorize setup, a release or a change to shared
services. Keep the [database procedure](../development/README.md) separate.

| Address | What to verify before each plan |
| --- | --- |
| `google_compute_network.private` | Original creator, numeric ID, custom subnet mode, routes and every consumer |
| `google_compute_subnetwork.clients` | Subnet ID, VPC, region, private access, client range and attached clients |
| `google_compute_global_address.allocation` | Global reservation ID, creation time, VPC and reserved service range |
| `google_service_networking_connection.sql` | Dedicated connection, exact reserved range and no other consumers |
| `google_sql_database_instance.development` | Creation operation, service identity, private VPC, encrypted connector, backups and deletion protection |
| `google_artifact_registry_repository.images` | Original repository, creation time, immutable tags and private access |

The provider-managed peer, APIs, owner tags, project policy, IAM, logins,
database grants, stored images and any other resources stay outside this
root. Do not manage a shared service through a dependency. Never import
someone else's service. Shared dependencies may be inspected read-only.
Treat every future infrastructure edit, including replacing or changing a
peering, as a separate reviewed change. Do not bypass the guard to fix drift.

## Establish ownership and protect state

1. Obtain the development project ID and number from the owner. Match the
   authenticated principal, client and resource project explicitly before
   every operation. Use explicit project flags for cloud reads. Verify
   creator in audit records and creation operations, current owner and IDs
   in live inventory, consumers across the whole dependency graph and
   absence of competing management. Check existing state custodians,
   deployments and recent writes. A name or owner tag alone is insufficient.
   Stop the entire adoption on any unknown, mismatch or other owner.
2. Complete the [separate state bootstrap](bootstrap/README.md) first.
   Verify the exact dedicated bucket, exclusive custody, recovery, effective
   permissions and independent protected backups. Stop if project or inherited
   access is broad or unknown. Keep all local inputs, plans, credentials and
   diagnostics out of the bucket. Use one trusted operator and an encrypted
   private workspace outside Git. Keep the default Terraform workspace,
   locking and refresh enabled. Serialize operators externally. The GCS
   lock covers one state key only. Never copy a local installation into
   this backend or run from competing states. A local deployment needs a
   separately approved migration.
3. Use Linux amd64 with verified Terraform 1.17.3, the committed
   provider lock and a short-lived authenticated identity. Start with a
   fresh private operator account with no prior credentials. Sign in the
   approved principal through both gcloud and application default login.
   Use only the default configuration. Inspect saved client properties for
   impersonation, alternate endpoints, credential files and universe changes.
   Revoke both sign-ins when finished. Verify and
   record the gcloud principal and the effective Terraform application
   default identity independently. Require the same approved principal.
   Use a clean, keyless environment with no credential or impersonation
   overrides. Stop on any uncertainty. Verify the
   effective project independently of input values. Clear ambient settings,
   provider overrides, proxies, command injections, alternate endpoints,
   debug logging and service account keys. Never put credentials in configuration,
   arguments, plans, review material or Git. Treat all generated files and
   terminal output as sensitive even if Terraform marks no values sensitive.
4. Set `ROOT` to an absolute, private, owner-only directory and `CODE` to
   the trusted reviewed checkout. Restore both variables and the clean
   environment in every new shell. Stop if state exists before first
   initialization, or is missing for drift checks. Use only the files below. Never
   accept binaries from third parties or a different backend. The saved plan
   can embed backend settings which the JSON interface cannot authenticate.

Before initialization, set `STATE_BUCKET` to the approved bucket name.
Terraform can write an empty state during setup. Inspect all generations
and locks at `development/v1` first. For initial adoption require an unused
prefix, including no prior deleted generations. Stop on uncertain history,
a missing expected state or another writer.

```bash
(
  set -eu
  umask 077
  mkdir -m 700 "$ROOT/work"
  cd "$ROOT/work"
  cp "$CODE"/infrastructure/{main.tf,imports.tf,versions.tf,.terraform.lock.hcl} .
  terraform init -input=false -lockfile=readonly \
    -backend-config="bucket=${STATE_BUCKET:?}" -backend-config=prefix=development/v1
  terraform fmt -check
  terraform validate
)
```

After initialization and again after planning, verify all generations,
the new empty state and lineage. If the first state appears only at plan
time, verify it before checking that plan. Before every guard check, prepare
`$ROOT/custody.json` independently in mode 0600 with four strings, `bucket`,
`project_number`, `created` (exact timeCreated from gcloud storage buckets
describe with --raw --format=json) and `generation` (the approved current
state generation). Refresh this pin only after verifying any state change
with the custodian. Reuse it unchanged between plan approval and adoption.

Supply owner-only files with mode 0600. In `inputs.tfvars.json`, provide
one `development` object containing all fields in [main.tf](main.tf).
Record the separately verified allowlist in `inventory.json` as a flat JSON
object. Use strings for every value. Include `project`, `region`, `network`,
`subnet`, `reservation`, `instance` and `registry` with exact short names.
Add `network_id` and `subnet_id` as decimal IDs, `reservation_created`
from the address creationTimestamp, `registry_created` from repository
createTime and `sql_identity` from serviceAccountEmailAddress. Preserve
timestamp precision and timezone. Never derive this inventory from a plan.

## Review and import

Create the plan here only after verifying the working copy and backend.
Run without targets, alternate variable sources or lifecycle exclusions.
Use a fresh filename per attempt. Inspect the full plan privately. Require
six imports with zero adds, updates, deletes or replacements. An existing
setting missing from code calls for a reviewed correction, never ignoring
the field. Compare all six identities with the independent allowlist.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  attempt=$(mktemp -d "$ROOT/import.XXXXXXXX")
  echo "Private import directory $attempt"
  terraform plan -input=false -lock-timeout=30s \
    -var-file="$ROOT/inputs.tfvars.json" -out="$attempt/import.tfplan"
)
```

Set `IMPORT_DIR` to the exact recorded attempt directory. Verify the
current state generation and prepare the custody file before continuing.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  python3 "$CODE/tools/check_adoption.py" "$ROOT/inventory.json" "${IMPORT_DIR:?}/import.tfplan"
)
```

Record the resulting binary SHA-256 with the reviewed commit, inventory,
backend location, operator and scope. Check approval, identity, live
inventory and freshness again before using that recorded digest. A new
plan requires a new review. The [guard](../tools/check_adoption.py)
checks the pinned archive layout, source, resource IDs, dependency links
and actions, then passes the same private copy to Terraform. It cannot
establish provenance, authority, absence of other managers or current
cloud state outside the checks below. Use only locally generated, trusted plans.

The guard uses the authenticated gcloud CLI for read-only project, bucket
and exact state generation checks. It refuses an unset or different active
gcloud project before any cloud read. Verify that gcloud and Terraform use
the same intended principal, project and default service endpoints. The
guard compares the initialized backend, storage controls, state contents
and the archived state lineage and serial.
It cannot prove access isolation or authenticate the backend embedded in
the saved binary. Never accept a plan from another workspace. Hold the
external writer freeze through apply and recheck all generations afterward.
Terraform checks the state serial and lineage under its own lock.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  python3 "$CODE/tools/check_adoption.py" "$ROOT/inventory.json" \
    "${IMPORT_DIR:?}/import.tfplan" --adopt "${REVIEWED_SHA256:?}"
)
```

## Verify, recover and monitor

After import have the custodian verify the new state and update
`generation` in `custody.json` before either clean check.
Check `terraform state list` and compare every ID privately. Protect and
back up the state immediately. Repeat the following twice after import
and before any later change. Require exit 0 and six matching no-ops.
Exit 1 signals an error and 2 signals a difference. Investigate both.
Also repeat the live checks above for attributes and resources outside
the provider's drift detection.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  check=$(mktemp -d "$ROOT/check.XXXXXXXX")
  echo "Private check directory $check"
  status=0
  terraform plan -input=false -lock-timeout=30s -detailed-exitcode \
    -var-file="$ROOT/inputs.tfvars.json" -out="$check/check.tfplan" || status=$?
  echo "Plan exit $status"
  [ "$status" -eq 0 ] || exit "$status"
  python3 "$CODE/tools/check_adoption.py" "$ROOT/inventory.json" "$check/check.tfplan" --clean
)
```

### Computed drift

Exit 0 with a `resource drift` refusal can indicate drift in a computed field, such as
the list of available maintenance versions. Do not ignore it. Compare
the protected backup, provider schema, current inventory and full plan.
Stop if any identity, dependency, access, configuration or managed setting
changed. For confirmed provider-computed metadata only, obtain separate
state reconciliation approval. Back up state and generate a fresh saved
plan with the same inputs and `-refresh-only`. Review the exact drift fields,
all six IDs, zero additions or removals from state, no other objects and
zero infrastructure actions. Bind that binary digest and the approved
metadata delta to the decision. Have the state custodian verify the digest
and apply only that saved refresh under exclusive lock, outside the
one-time import command. Back up the result and have the custodian verify and update the
generation pin in `custody.json` before repeating both clean checks.
This procedure never authorizes a normal update.

The adoption guard deliberately rejects refresh-only reconciliation.
Use a separately reviewed state-only procedure. Keep the saved binary and
JSON in the protected workspace, and record the path outside this shell.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  refresh=$(mktemp -d "$ROOT/refresh.XXXXXXXX")
  terraform plan -refresh-only -input=false -lock-timeout=30s -var-file="$ROOT/inputs.tfvars.json" -out="$refresh/state.tfplan"
  terraform show -json "$refresh/state.tfplan" > "$refresh/inspection.json"
  sha256sum "$refresh/state.tfplan"
)
```

Only after the custodian inspects the full JSON and approves the exact
refresh-only binary, set `REFRESH_DIR` to that recorded private directory
and `REFRESH_SHA256` to the recorded lowercase digest. Verify both before
applying it in the same exclusive workspace.

```bash
(
  set -eu
  umask 077
  cd "$ROOT/work"
  [[ ${REFRESH_SHA256:?} =~ ^[0-9a-f]{64}$ ]]
  [[ $(sha256sum < "$REFRESH_DIR/state.tfplan") == "$REFRESH_SHA256  -" ]]
  terraform apply -input=false -lock-timeout=30s "$REFRESH_DIR/state.tfplan"
)
```

### Interrupted adoption

Preserve any `errored.tfstate` as private evidence for custodian
reconciliation. It can contain newer state than the bucket.
If import started, preserve its private diagnostic even if the command
reported failure. After an interruption stop all writers, preserve the current files and
check locks, state lineage, serial, addresses and cloud inventory. Never
blindly retry, force unlock, push state, apply a partial import or destroy
resources. For a suspected stale lock, record the holder and exact
generation, prove the process ended, obtain custodian approval and release
only that lock with a matching generation precondition. Otherwise stop.
Reconcile partial records with the state custodian. After reconciliation,
move any `errored.tfstate` to protected evidence outside the working directory. To recover
a first import without a backup, confirm no active operation or lock,
verify all six live resources remain unchanged and establish that only
state objects were written. If the state is complete, verify and update the
generation pin with the custodian and run both clean checks.
If partial, have the custodian preserve the workspace, remote generations
and backups. Stop until a separately approved reconciliation establishes
one authoritative state. Never restart against a partial or emptied prefix. Stop if any fact is uncertain. For lost state after
successful adoption, verify the newest matching protected backup and restore under
exclusive control only after approval. Have the custodian verify and update
the generation pin after any restore. Recheck both clean plans before
resuming. Expire temporary plans and diagnostics under the operator's
retention rules. Keep private evidence and prior state versions retrievable.
