# Establish dedicated state storage

**Hold all real state until the custodian proves exclusive access and
recovery.** Even initialization can write state. Use a newly authorized
dedicated bucket with no unrelated data. Never adopt another user's
resources. The [development root](../README.md) manages six services.
This separate root manages only the existing bucket and has its own
encrypted, independently backed up local state under one custodian.
Never store the bucket's own state in that bucket. Neither root grants IAM.

## Before either root runs

1. Confirm the authenticated principal, project ID and number, region,
   dedicated ownership, creation event and timestamp with the owner.
   This guard requires the same project and region as the six development
   resources. Names must be 3 to 63 lowercase letters, digits or hyphens
   with alphanumeric first and last characters. Check these limits before
   provisioning. A separate project requires a design change and approval.
   Obtain separate authority to create a bucket if needed. Create it once
   outside these roots with regional Standard storage, uniform access,
   enforced public access prevention, Google-managed encryption, object
   versioning and seven-day soft delete. Do not set default object holds
   or bucket retention that would prevent releasing locks. Forbid lifecycle
   rules and default customer-managed keys. Re-read all
   settings and the creation record. Stop on unknowns or competing owners.
2. Review bucket bindings, project convenience grants, service agents,
   group membership, impersonation, project and ancestor policies and any
   denies with the administrator. Check effective object read, list,
   overwrite, delete and restore, bucket deletion, policy changes and
   ability to delegate. Enforced public prevention still allows project
   members. Bucket policy alone cannot remove inherited grants. Require
   verified allow and denial evidence for all relevant identities.
   If shared access remains, keep the bucket empty except for explicitly
   approved disposable checks. Stop until project administrators
   can prove isolation in this project or a revised design is approved. Never change shared IAM as part of bootstrap.
3. Identify the state custodian and recovery operator. Document exclusive
   writer control and recovery approvals. Separate bucket administration
   from routine state use. No workload, CI or unrelated client access.
   Require independent encrypted backups with tested restore. Versioning
   and soft delete alone cannot protect against administrative loss.

## Adopt the bucket separately

Only after explicit approval and the checks above, use a fresh, owner-only
directory on the custodian's approved durable encrypted storage.
Set `umask 077`, use mode 0600 for files, and apply the parent's clean
environment and independent identity checks before any command. Confirm
no previous state or competing management. Use the same verified Linux
amd64 Terraform and provider lock as the parent. Copy only `bucket.tf` from
this directory and `.terraform.lock.hcl` from its parent. Keep the default
local backend here. Keep this workspace out of version control and back
up the state separately after every change.

Supply an owner-only variable file containing one `bucket` object with
the name, project, project_number (string), region, created (exact provider
time_created instant in RFC 3339, for example
`2026-01-01T10:00:00Z`) and the full label map from the independently verified inventory.
Labels are checked against the observed effective set without requesting
any label writes.
Run `terraform init -input=false -lockfile=readonly` and `terraform validate`.
Generate a fresh saved import plan with that file. Inspect its complete
JSON privately and compare creation time, location, labels and project
number with the original inventory. This differs from the parent guard's
raw CLI timestamp format. Convert the independent creation timestamp to
UTC, retaining fractional seconds. Stop if provider precision disagrees. Require a single no-op import of
`google_storage_bucket.state`, successful checks, no drift, no other
resources or side effects and zero creates, updates, deletes or replacements.
Stop for any mismatch. The six-resource guard rejects this separate root.

Obtain custodian approval bound to the exact saved binary digest and
inventory before any import. Verify the digest again under exclusive
control, then apply only that binary. Back up the result and verify two
fresh plans with detailed exit code zero and no drift. If interrupted,
preserve all files and reconcile with the custodian before proceeding.
Never destroy or recreate the bucket to recover state.

## Rehearse on disposable data only

Use a fresh random prefix outside the real state path in the approved
bucket. Use a separate directory with a GCS backend, no providers or
resources and only a synthetic string output. Never upload plans,
credentials or real infrastructure data. Keep detailed logs private.

1. Initialize the disposable backend and apply a first value. Record the
   generation and digest of the resulting default state. An initial empty
   version can also exist.
2. With no active writer, create a synthetic default lock object at the
   disposable prefix using a create-only generation precondition. Confirm
   a plan with zero lock timeout fails on that lock and the state generation
   is unchanged. Remove only the test lock by matching generation.
3. Apply a second value. Verify automatic lock removal and both state
   versions. Copy the first generation over the second using exact source
   and destination generation preconditions. Compare bytes and require
   a zero-change plan against the first value.
4. Soft-delete the noncurrent second generation by exact ID and restore
   it against the current generation. Verify the second value with a fresh
   zero-change plan. Remove only known disposable generations, verify no
   active or noncurrent test objects and record retained bytes and expiry.
   Retained versions, including old locks, incur storage charges.

For real recovery stop all writers, preserve generations and locks and
investigate the cause. Never force unlock or roll back a live state based
on this exercise. Verify lineage, serial, checksums, current resource IDs
and any operations since backup. Obtain a specific recovery decision.
Restore only the approved generation with a destination precondition under
exclusive control. Update the independent custody record, verify both
clean checks and back up the result before resuming.
