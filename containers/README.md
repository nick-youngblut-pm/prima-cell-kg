# Development container and recovery rehearsal

This is an offline design for a synthetic CPU probe. No submitter, site
configuration or spending authority ships here. From the repository root,
`uv run --locked pytest tests/test_container.py` checks the request and
exercises byte comparisons and checkpoint recovery with temporary files.
These checks cannot establish image availability, scheduler behavior,
mount isolation, hardware access, billing or preemption safety.

## Prepare a private image pair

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
worker architecture compatibility. Confirm the job comment survives in
both queue and historical records. Stop if any prerequisite is unknown.

Use approved persistent storage visible to workers, with restricted access,
quota, retention and cleanup rules. Keep images read-only. Precreate a
unique restricted attempt directory for logs and a separate empty `probe`
subdirectory writable by the worker identity. Verify ownership and reject
symlinks or shared writers. Keep checkpoints and results across allocation
loss. Never mount the repository, home, logs or credentials.

[slurm.toml](slurm.toml) lists argument vectors for a future batch allocation
and one Pyxis step inside it. All angle brackets require private bindings.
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
  The example needs at least 1/12 CPU-hour and zero GPU-hours per
  attempt. Round up for allocation granularity, enforced overruns and billing
  rules. Hold if exposure is unbounded or any control is unverified.
- Include separate model and other charges. Count settled usage and open
  commitments once. Local fixtures cannot grant authority or settle charges.
- Keep only the reservation reference in the agent's run record. Before
  dispatch, persist the run ID, unique attempt ID, request, code, image pair,
  effective mount plan and next action. Recheck the lease, authority and
  confirmed reservation at dispatch. Only a separately authorized holder may
  submit. Put the attempt ID in the comment and save the job ID immediately.

## Recover without duplicate work

1. On restart or lost acknowledgement, acquire a fresh lease. Match the
   attempt and job IDs against queue, history, restricted logs and staged
   artifacts. Reconnect to active work and reuse verified results. Hold
   missing, conflicting or ambiguous outcomes. Never infer cancellation
   from an empty queue.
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
