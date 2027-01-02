# Development container and recovery probe

One synthetic CPU probe writes a checkpoint and completes it in a fresh
container. For M1, one job on [Union](https://www.union.ai/docs/v2/union/)
runs both phases. The ledger calls this route `batch`. The Slurm path
is tested offline but has no approved cluster, so leave it
[disabled](#slurm-is-disabled). Rehearse the probe offline first. The [live path](#run-the-authorized-probe)
needs the owner's approval of the exact scope in the protected ledger. No site
configuration or spending authority ships here.

**Offline rehearsal.** From the repository root, run
`uv run --locked pytest tests/test_container.py tests/test_live.py`. It goes
through both backends in the documented order with a fake scheduler and
service, including lost acknowledgements. It cannot establish image
availability, scheduler behavior, mount isolation, hardware access, billing
or preemption safety.

## Prepare the private image

An owner authorizes each step below as provisioning, outside any scheduled
run. The cluster pulls the resolved image directly. Only Slurm needs `convert`, and a
schedule refuses Slurm work until both conversion digests exist. Use a new
restricted record directory.

```sh
tool="uv run --locked python -m tools.image --project $PROJECT --settings $SETTINGS --owner-pin $PIN --records $RECORDS"
$tool build --revision "$REVIEWED"   # prints the pushed digest
$tool resolve --revision "$REVIEWED" # prints the platform digest
$tool convert                        # Slurm only, prints the image record
```

Copy `$REVIEWED` from the approved review, as a full commit ID. Never derive it
from the checkout. `build` refuses any other checkout. `resolve` reads the
pushed digest from the `build.json` recorded for that same commit.

Before the first build, set `image_sha256` in the private settings to 64
zeros. After `resolve`, set it to the printed platform digest and have the
owner approve the full reference. `build` submits one Cloud Build of a clean
commit and refuses to start twice from the same records. `resolve` accepts an
OCI or Docker index and selects its linux/amd64 child. It reads the registry as
`batch_pull`. `convert` needs a planned `converter` account, enroot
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
   Use that same reference for the Union job and any conversion. Reject tags,
   index digests, local image IDs and the base digest as substitutes.
3. **Slurm only.** On an approved isolated converter, fetch by that digest. Verify the raw
   manifest bytes, config and every layer against their descriptors. Convert
   only that verified input with pinned tooling to a fresh private SquashFS.
   Disable cache reuse unless content identity is verified. Record a private
   recipe with input reference, platform, converter and compression tool
   versions and hashes, exact arguments, settings, mounts and output location.
   Exclude auth material. Hash the recipe bytes and the completed file.
4. **Slurm only.** Have the trusted builder retain immutable evidence linking the build,
   recipe, conversion log and result. Load the full reference and SHA-256 digests of the
   recipe and output into [ContainerImage](../src/prima_cell_kg/images.py).
   Call [Conversion(image).verify](provenance.py) with the independently
   approved full reference and the three files. Save the returned record
   in the restricted run manifest and compare it again on recovery. This compares bytes only.
   It cannot authenticate the record or prove the conversion took place.
   Hold on missing evidence, drift or verification errors. Protect the file
   from replacement through launch and recheck on the worker before Pyxis
   opens the same immutable path. Never reuse a named container.

## Slurm is disabled

No cluster is approved. Keep the route closed in four places:

- Delete `[slurm]` from the private copy of
  [live.example.toml](live.example.toml). The tool then refuses every Slurm run.
- Set the shared and per-run Slurm limits to one CPU-second and no GPU-seconds.
  The ledger still needs a source for the route. Use `slurm-disabled` as its
  `source_id` and the same `max_age_seconds` as `[batch]`, because the shortest age
  limits every route. In each meters file, the infrastructure owner confirms
  under `[routes.slurm]` that no cluster can be reached.
- Delete `worker_region` and the `worker` and `converter` accounts from the
  [development settings](../development/environment.example.toml). Create
  neither account.
- Delete `recipe` and `squashfs` from each Union run file.

Before anyone uses a new cluster, the owner must approve it and the next three
sections must be checked against it. They were written for another site.

## Prepare private Slurm configuration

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
3. For the Slurm probe, the first successful attempt writes exactly `v1 10`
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
holds that permission. The process acts only as `broker` for storage and the
ledger, whatever login is active, and checks this first. It reaches Union with
the operator's own sign-in, from the file named by `union_config`. Never create
an API key, and unset every `FLYTE_*`, `UNION_*`, `_F_*` and `_U_*` variable.
The tool refuses a file with a key, a command or an unverified connection. It
needs the address and a person's sign-in, `Pkce` or `DeviceFlow`:

```yaml
admin:
  endpoint: dns:///<union-host>
  authType: DeviceFlow
```

Sign in before the first live command with
`uv run --locked --extra compute flyte --config "$UNION_CONFIG" get project`.
`broker`
can reserve but not settle. The accountant is a different person or service on
a different login. It can settle but not reserve. First
[grant the permissions](#permissions) and
[open the database route](#database-route).

```sh
live="uv run --locked --extra compute python -m tools.live --config $CONFIG --project $PROJECT"
$live --run-id "$RUN" scope          # opens no session, prints what the owner approves
$live --run-id "$RUN" start          # creates the checkpoint, reserves the session
$live --run-id "$RUN" submit probe   # reconciles first, submits at most once
$live --run-id "$RUN" inspect        # reconnects after any interruption
$live --run-id "$RUN" status         # prints the saved checkpoint, even on hold
$live --run-id "$RUN" settle probe   # prints the accountant's receipt arguments
```

Every action takes the lease, does one thing and returns the lease. A session
that died keeps it for at most `lease_seconds`. Any `Hold` means stop and
inspect. Never repeat a submission by hand.

1. **Approve the scope.** The approver records the printed scope ID,
   policy, expiry and route limits. The route owners write
   `<run-id>.meters.toml` with `scope_id` and, under `[routes.slurm]`,
   `[routes.batch]` and `[routes.model]`, the times `observed_at` and
   `enforced_until`. Refresh it within the approved maximum age. The ledger
   always lists all three routes. Give Slurm a limit of one CPU-second, which
   no job fits.
2. **Submit once.** Run `start`, then `submit probe`. It reads the accepted run
   back before it reports success. One job checks that its
   volume is empty, writes the checkpoint in one container and completes it in
   the next.
3. **Recover in a fresh session.** End the session that submitted. Start a new
   one with only the run ID and the private configuration, and run `inspect`
   until the job succeeded. Success needs the stored result `sum=55` and a
   record that the first container ended before the second began, in the
   last attempt and on the approved cluster. Union repeats an attempt by itself
   if the platform lost it, for example with its node. That is still the same
   job and the same reservation. Never submit again because of it.
4. **Settle the job** with `settle probe`. The charge is the time from start to
   end in the run record, queue and repeated attempts included and rounded up
   to whole seconds, at the run file's `micros_per_second` plus `fixed_micros`.
   The job's limit of 300 seconds covers all attempts together. Set
   `max_seconds` to at least 360, because a job stopped there needs time to end.
   Union sends no bill for one job, so nothing independent confirms the amount. Approve a rate
   above the real cost. A charge above the reservation holds.
5. **Close the run.** The accountant checks the printed receipt and calls
   `authority.settle`. Inspect once more and repeat `settle probe`, which holds
   if the recorded time changed. `inspect` alone does not compare the charge.
   Then settle the model session last. A repeated `settle` prints the first output again,
   because a new time for a settled attempt holds the scope. If that output
   got too old before use, have the accountant confirm that the ledger has no
   receipt for the attempt. Then remove its `.receipt.json` file and repeat.

Every run file has its own `[limits]`. Subtract what earlier runs spent or still
hold from the shared ceilings. The tool compares each run with the full
ceilings only, so the approver must check the sum.

**Recovery needs an open session.** Every inspection checks the original model
reservation. It must still be unsettled, and `session_seconds` must not have
passed. Allow for the queue, the job and a later recovery. After it expires
the accountant reconciles outside this tool.

### When a run is on hold

No case below assumes that a job did not run.

| Situation | What to do |
| --- | --- |
| The ledger refused a reservation | Fix the printed reason. `inspect` clears the unused attempt after the ledger and the backend both show nothing. |
| Union refused the request or never answered | Wait at least 15 minutes and `inspect`. If the run is absent, the accountant [looks for its exact name](#look-for-a-run-by-name) twice, a few minutes apart, with a separate sign-in. Only if both checks find none, the accountant settles it as cancelled with zero use. `inspect` then accepts it. |
| The job succeeded but `inspect` reports incomplete evidence | The record can arrive late. Wait a few minutes and `inspect` again, which never submits. If the result, a container time or the cluster is still missing or wrong, keep the hold. The accountant settles outside this tool. |
| Someone aborted a job | `inspect`, then `settle`. It counts as failed and settles with its recorded time, even if it never left the queue. |
| The run record disappeared after `submit` or `inspect` saw it | Permanent hold, even if the ledger shows a cancellation. The accountant settles the full reservation, outside this tool. |
| The process died during `inspect` | `inspect` again after the lease expires. This never submits. If an attempt then shows as failed or cancelled, the hold stays and that work needs a new scope. `settle` still works. |

### Look for a run by name

`status` prints the `job_id` of every saved attempt. State `unknown` means that
the request got no answer. The accountant then asks Union, with their own
sign-in file and the organization, project and domain from the approved plan:

```sh
flyte="uv run --locked --extra compute flyte --config $ACCOUNTANT_UNION_CONFIG --org $UNION_ORG"
$flyte get run --project "$UNION_PROJECT" --domain "$UNION_DOMAIN" --limit 1  # must list a run
$flyte get run --project "$UNION_PROJECT" --domain "$UNION_DOMAIN" "$JOB_ID"
```

Only "not found" from the second command, right after the first one worked,
counts as absent. A sign-in or connection error proves nothing.

### Permissions

Grant each on the named resource, not on the project, where possible.

| Identity | Permission | Needed by |
| --- | --- | --- |
| Operator | Token creator on `batch_pull` and `broker` | `resolve`, all live commands |
| Operator | Own Union sign-in that can run jobs in the planned project, domain and queue | `submit probe`, `inspect`, `settle probe` |
| Operator | Cloud Build editor, account user on `image_publisher`, bucket metadata read on the dev bucket, object create under `build-source/` | `build` |
| Operator | IAP tunnel user and OS Login on the tunnel VM, instance read | Database route |
| `image_publisher` | Writer on the image repository, object read under `build-source/` in the dev bucket, log writer | `build` |
| `broker` | Bucket metadata read on the dev bucket, and object read, create and delete under its `checkpoints/`. Replacing an object needs delete | All live commands except `scope` |
| `broker` | Cloud SQL client and instance user, database login enrolled by the [database script](../development/README.md) | All live commands except `scope` |
| `broker` | Service usage consumer on the project | Every Google API call |
| `batch_pull` | Reader on the image repository | `resolve` |
| The cluster's node account, `image_reader` in the settings | Reader on the image repository only | The Union job |
| `accountant` | Cloud SQL client and instance user, enrolled database login, a separate Union sign-in | Settlement |

The owner enables the Artifact Registry, Cloud Build, Cloud SQL Admin,
Compute Engine, IAM Credentials, IAP, Logging and Storage APIs. The tools never
enable a service. The node account belongs to the
cluster's own cloud project. The owner must approve that grant.

**The pod is not isolated.** It runs on a shared cluster, can reach the network
and could use the cluster's shared identity. It gets no service account token
file, secret or input. Run only synthetic work this way.

The run needs only the private dev bucket, which must exist
before `build`. Otherwise `gcloud` may create it without the planned access
settings. `build` uploads its source to `build-source/` in that bucket, never
to the project's shared Cloud Build bucket.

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
