# Development container and recovery probe

One synthetic CPU probe runs in two phases on Slurm and once on Google Cloud
Batch. Rehearse it offline first. The [live path](#run-the-authorized-probe)
needs the owner's approval of the exact scope in the protected ledger. No site
configuration or spending authority ships here.

**Offline rehearsal.** From the repository root, run
`uv run --locked pytest tests/test_container.py tests/test_live.py`. It goes
through both backends in the documented order with a fake scheduler and
service, including lost acknowledgements. It cannot establish image
availability, scheduler behavior, mount isolation, hardware access, billing
or preemption safety.

## Prepare a private image pair

An owner authorizes each step below as provisioning, outside any scheduled
run. A schedule refuses compute until the SquashFS digest exists, so it cannot
reserve the conversion itself. Use a new restricted record directory.

```sh
tool="uv run --locked python -m tools.image --project $PROJECT --settings $SETTINGS --owner-pin $PIN --records $RECORDS"
$tool build --revision "$REVIEWED"   # prints the pushed digest
$tool resolve --revision "$REVIEWED" # prints the platform digest
$tool convert                        # prints the image record
```

Copy `$REVIEWED` from the approved review, as a full commit ID. Never derive it
from the checkout. `build` refuses any other checkout. `resolve` reads the
pushed digest from the `build.json` recorded for that same commit.

Before the first build, set `image_sha256` in the private settings to 64
zeros. After `resolve`, set it to the printed platform digest and have the
owner approve the full reference. `build` submits one Cloud Build of a clean
commit and refuses to start twice from the same records. `resolve` accepts an
OCI or Docker index and selects its linux/amd64 child. `convert` needs enroot
and no local container daemon. It uses a fresh cache, compares every layer with
the approved manifest and writes the recipe that `provenance.py` verifies.

1. After separate approval, build once with Google Cloud Build using a
   clean, reviewed checkout and the root Dockerfile. Target Linux amd64. The base pin is the
   [platform manifest for Python 3.12 slim Bookworm](https://github.com/docker-library/repo-info/blob/ce41cf67e013744daa9ca405412db7b68cfc0c10/repos/python/remote/3.12-slim-bookworm.md)
   at pin time. Revalidate it before building. Use an isolated builder and
   approved dependency sources. Keep credentials outside the context and
   image. Record the source revision, Dockerfile and lock hashes, builder,
   base, installed versions and build evidence. Test imports and both probe
   phases as a non-root user with a writable volume at `/work`.
2. Publish only to the approved private Google Artifact Registry (GAR)
   repository. Retain the build ID and exact SHA-256 of the resulting Linux
   amd64 OCI **platform manifest**. If published through an index, resolve
   and verify its child. Record the full immutable reference
   `<region>-docker.pkg.dev/<project>/<repository>/<image>@sha256:<hex>`.
   Pull that same reference for conversion and any separately approved
   Batch recovery test. Reject tags,
   index digests, local image IDs and the base digest as substitutes.
3. On an approved isolated converter, fetch by that digest. Verify the raw
   manifest bytes, config and every layer against their descriptors. Convert
   only that verified input with pinned tooling to a fresh private SquashFS.
   Disable cache reuse unless content identity is verified. Record a private
   recipe with input reference, platform, converter and compression tool
   versions and hashes, exact arguments, settings, mounts and output location.
   Exclude auth material. Hash the recipe bytes and the completed file.
4. Have the trusted builder retain immutable evidence linking the build,
   recipe, conversion log and result. Load the full reference and SHA-256 digests of the
   recipe and output into [ContainerImage](../src/prima_cell_kg/images.py).
   Call [Conversion(image).verify](provenance.py) with the independently
   approved full reference and the three files. Save the returned record
   in the restricted run manifest and compare it again on recovery. This compares bytes only.
   It cannot authenticate the record or prove the conversion took place.
   Hold on missing evidence, drift or verification errors. Protect the file
   from replacement through launch and recheck on the worker before Pyxis
   opens the same immutable path. Never reuse a named container.

## Prepare private development configuration

An infrastructure owner must verify the development target, transfers,
allocation, account and non-preemptible QoS against current associations
and policy. Pin them outside the checkout. Verify Slurm, Pyxis, Enroot and
worker architecture compatibility. Confirm that both the queue and
historical accounting can be searched by job name. Accounting need not store
comments and the queue forgets finished jobs within minutes, so the unique job
name carries the attempt ID. Stop if any prerequisite is unknown.

Use approved persistent storage visible to workers, with restricted access,
quota, retention and cleanup rules. Keep images read-only. Precreate a
unique restricted attempt directory for logs and a separate empty `probe`
subdirectory writable by the worker identity. Verify ownership and reject
symlinks or shared writers. Keep checkpoints and results across allocation
loss. Never mount the repository, home, logs or credentials.

[slurm.toml](slurm.toml) lists the argument vectors for one batch allocation
and one Pyxis step inside it. The submitter binds all angle brackets from
[private settings](live.example.toml) and refuses anything unusual.
Use verified absolute executable and storage paths. Reject option, shell,
mount delimiter and Slurm filename substitutions in bindings. Start with a
clean submission environment. Audit scheduler variables, site plugins,
implicit mounts, network and identity access. Verify effective mounts and
environment on a worker without logging values. Fail closed if secrets or
home could be exposed. Review the [batch export rules](https://slurm.schedmd.com/sbatch.html),
[step export rules](https://slurm.schedmd.com/srun.html) and
[Pyxis flags](https://github.com/NVIDIA/pyxis) against installed versions.

## Bound each attempt before dispatch

Leave partition selection to the scheduler. The example requests one task,
one CPU, 512 MiB and five minutes. It requests no GPU. Reassess resources
for other work and require a justified, explicit GPU count if needed.
Disable automatic retries and confirm site policy enforces the bounds.

- During offline setup, define each route's unit, ceiling, independent
  receipt source and maximum receipt age. Before even a smoke test, verify
  those approved limits in the independently administered spending store.
  Check authority, lease, scope, expiry, remaining budget and concurrency.
- In that store, reserve each requested count times maximum wall hours
  against every applicable limit. Require confirmation before dispatch.
  Charge allocated rather than requested CPUs, for the time limit plus the
  time the scheduler takes to end a job. Set both explicitly as
  `allocation_cpus` and `kill_grace_seconds`. The grace must exceed
  `KillWait` plus `OverTimeLimit` by at least 60 seconds, because jobs can end
  later than those settings suggest. `scope` and every submission read both from
  `scontrol show config` and refuse a smaller one. For example, a scheduler
  that hands out two CPUs and a grace of 150 seconds require
  2 x (300 + 150) = 900 CPU-seconds per attempt, not 300.
  Hold if exposure is unbounded or any control is unverified.
- Include separate model and other charges. Count settled usage and open
  commitments once. Local fixtures cannot grant authority or settle charges.
- Keep only the reservation reference in the agent's run record. Before
  dispatch, persist the run ID, unique attempt ID, request, code, image pair,
  effective mount plan and next action. Recheck the lease, authority and
  confirmed reservation at dispatch. Only a separately authorized holder may
  submit. Put the attempt ID in the job name and save the job ID immediately.
  The request carries an absolute deadline, so a late or queued job can never
  run past the reservation.

## Recover without duplicate work

1. On restart or lost acknowledgement, acquire a fresh lease. Match the
   attempt and job IDs against queue, history, restricted logs and staged
   artifacts. Reconnect to active work and reuse verified results. Hold
   missing, conflicting or ambiguous outcomes. Never infer cancellation
   from an empty queue. The inspector treats an empty search as unknown until
   the job's deadline has passed. Even then only the accountant's verified
   cancellation releases the attempt.
2. Record backend, job identity, actual mounts, terminal state, exit status,
   runtime, log references and result hashes privately. Reconcile allocated
   CPUs and GPUs and elapsed time with independent Slurm accounting. Retain
   reservations across crashes and delayed receipts until independently
   settled or cancellation is verified. Hold stale or conflicting records.
3. For the probe, the first successful attempt writes exactly `v1 10`
   followed by a newline. Verify its digest and origin. Stage a verified copy
   in a fresh attempt's probe directory under the same run. Reserve again
   before that attempt. Require a clean exit and `sum=55` from the same
   image. Quarantine partial or mismatched checkpoints.
4. Before permitting preemptible work, separately demonstrate controlled
   interruption, durable checkpoint recovery and equivalence to an
   uninterrupted result on workers for the actual workload. Test lost
   acknowledgements and delayed accounting too. Keep preemption disabled
   until those checks pass. No rehearsal grants production clearance.

## Run the authorized probe

**Stop without a current approval for this exact scope.** A passing rehearsal,
a schedule or this page grants nothing. Copy
[live.example.toml](live.example.toml) and one
[run.example.toml](run.example.toml) per run outside the checkout. Install the
cloud clients with `uv sync --locked --extra compute`.

An operator whom the owner allows to act as the plan's `broker` account runs
every command. An agent may prepare the files and read the output, but never
holds that permission. The process acts only as `broker` for storage, Batch,
logs and the ledger, whatever login is active, and checks this first. `broker`
can reserve but not settle. The accountant is a different person or service on
a different login. It can settle but not reserve. First
[grant the permissions](#permissions) and
[open the database route](#database-route).

```sh
live="uv run --locked --extra compute python -m tools.live --config $CONFIG --project $PROJECT"
$live --run-id "$RUN" scope          # opens no session, prints what the owner approves
$live --run-id "$RUN" start          # creates the checkpoint, reserves the session
$live --run-id "$RUN" submit write   # reconciles first, submits at most once
$live --run-id "$RUN" inspect        # reconnects after any interruption
$live --run-id "$RUN" settle write   # prints the accountant's receipt arguments
```

Every action takes the lease, does one thing and returns the lease. A session
that died keeps it for at most `lease_seconds`. Any `Hold` means stop and
inspect. Never repeat a submission by hand.

1. **Approve the Slurm scope.** The approver records the printed scope ID,
   policy, expiry and route limits. The route owners write
   `<run-id>.meters.toml` with `scope_id` and, under `[routes.slurm]`,
   `[routes.batch]` and `[routes.model]`, the times `observed_at` and
   `enforced_until`. Refresh it within the approved maximum age.
2. **Run both phases.** `submit write`, `inspect` until it succeeded, then
   `submit resume` and `inspect` again. Each phase has its own reservation.
3. **Settle Slurm.** `settle` reads final usage from `sacct` and prints
   `observed_at` in Unix seconds. The accountant
   checks it and calls `authority.settle`. Inspect once more, then settle the
   model session last. A repeated `settle` prints the first output again,
   because a new time for a settled attempt holds the scope. If that output
   got too old before use, have the accountant confirm that the ledger has no
   receipt for the attempt. Then remove its `.receipt.json` file and repeat.
4. **Approve a second scope for Batch.** Its request names the finished
   second-phase job, so it cannot exist earlier. Use a new run ID and session.
   Each run file has its own `[limits]`. Subtract what the first run spent or
   still holds from the shared ceilings. Leave the shared settings unchanged,
   since they are part of the first scope. The tool refuses Batch limits that
   exceed what the Slurm run left.
5. **Run Batch** with `start`, `submit probe`, `inspect` and `settle probe`.
   Settlement needs the final priced usage and billing, both in USD before
   credits. Wait until all of the job's billing rows have posted, and count
   each row once. The tool cannot check this. The two amounts may differ by at
   most the owner pin's `batch_billing_tolerance_usd_micros`, in either
   direction, and the billed amount is charged. Neither may exceed the
   reservation. The output also shows the priced usage, so the accountant can
   see an accepted difference. A tolerance at or above the reservation accepts
   any bill within it, even zero, so pin a smaller value for small jobs. The
   owner approved up to 50,000 millionths (0.05 USD) per job for M1
   development.

**Recovery needs an open session.** Every inspection checks the original model
reservation. It must still be unsettled, and `session_seconds` must not have
passed. Allow for the queue, both phases and a later recovery. After it expires
the accountant reconciles outside this tool.

### When a run is on hold

No case below assumes that a job did not run.

| Situation | What to do |
| --- | --- |
| The ledger refused a reservation | Fix the printed reason. `inspect` clears the unused attempt after the ledger and the backend both show nothing. |
| Batch refused the request or never answered | Wait at least 15 minutes and `inspect`. If the job is absent, the accountant looks for its creation in the audit log twice, a few minutes apart, because entries can arrive late. Only if both checks find none, the accountant settles it as cancelled with zero use. `inspect` then accepts it. |
| Someone cancelled a job | `inspect`, then `settle`. A job that never started settles as cancelled. One that started counts as failed and settles with its real usage. |
| Someone deleted a Batch job | Permanent hold. The accountant settles from billing records, outside this tool. Never delete a job before settlement. |
| The process died during `inspect` | `inspect` again after the lease expires. This never submits. If an attempt then shows as failed or cancelled, the hold stays and that work needs a new scope. `settle` still works. |

### Permissions

Grant each on the named resource, not on the project, where possible.

| Identity | Permission | Needed by |
| --- | --- | --- |
| Operator | Token creator on `converter` and `broker` | `resolve`, `convert`, all live commands |
| Operator | Cloud Build editor, account user on `image_publisher`, bucket metadata read on the staging bucket, object create under `build-source/` | `build` |
| Operator | IAP tunnel user and OS Login on the tunnel VM, instance read | Database route |
| `image_publisher` | Writer on the image repository, object read under `build-source/` in the staging bucket, log writer | `build` |
| `converter` | Reader on the image repository | `resolve`, `convert` |
| `broker` | Bucket metadata read and object read, create and delete on the checkpoint bucket. Replacing an object needs delete | All live commands except `scope` |
| `broker` | Cloud SQL client and instance user, database login enrolled by the [database script](../development/README.md) | All live commands except `scope` |
| `broker` | Service usage consumer on the project | Every Google API call |
| `broker` | Batch job editor, account user on `batch_pull`, log viewer | `submit probe`, `inspect`, `settle probe` |
| `batch_pull` | Reader on the image repository, Batch agent reporter, log writer | The Batch job |
| `accountant` | Cloud SQL client and instance user, enrolled database login, audit log and billing read | Settlement |

The owner enables the Artifact Registry, Batch, Cloud Build, Cloud SQL Admin,
Compute Engine, IAM Credentials, IAP, Logging and Storage APIs. The tools never
enable a service. The run needs two private buckets, for staging and for
checkpoints. `build` uploads its source to `build-source/` in the staging bucket,
never to the project's shared Cloud Build bucket. Workers may not use that prefix.

### Database route

The instance has no public address. The
[Cloud SQL Auth Proxy](https://cloud.google.com/sql/docs/postgres/sql-proxy)
runs on the operator's own machine, under that person's login. It reaches the
private address through a small VM in the same network, over an SSH tunnel
through [Identity-Aware Proxy](https://cloud.google.com/iap/docs/using-tcp-forwarding).

For this route the VM only forwards traffic. Give it no service account, no access scopes and
no external address. Allow ingress on TCP 22 from Google's published IAP range
only, and egress to the instance's private address on TCP 3307.

```sh
# Terminal 1: SOCKS5 forward, on loopback only
gcloud compute ssh "$VM" --project="$PROJECT" --zone="$ZONE" --tunnel-through-iap -- \
  -N -o ExitOnForwardFailure=yes -D "127.0.0.1:$PORT"

# Terminal 2
umask 077
install -d -m 0700 "$SOCKETS"
ALL_PROXY="socks5://127.0.0.1:$PORT" cloud-sql-proxy --private-ip --auto-iam-authn \
  --impersonate-service-account="$BROKER_ACCOUNT" \
  --unix-socket="$SOCKETS" "$CONNECTION_NAME"
```

Keep `umask 077`. The proxy asks for mode 0777 on the directory it creates for
the instance, and the tool refuses one that others can enter. Google documents
[the SOCKS5 setting](https://github.com/GoogleCloudPlatform/cloud-sql-proxy#running-behind-a-socks5-proxy)
and the tunnel. **This combination is untested here.** Check it with a
read-only query before relying on it.

Set `database_socket` to `$SOCKETS/$CONNECTION_NAME`. Keep the socket path
below about 100 characters, the limit for a Unix socket. The proxy logs in as
`broker` for anyone who reaches the socket, so the directory must be owner-only.
The tool checks it. It takes the database and login names from the approved
plan and the ledger session confirms them. It uses no password and refuses to
run while any `PG*` variable is set. If the tunnel drops, the broker loses its
lock and stops before submitting. The accountant
uses a separate proxy on their own machine.
