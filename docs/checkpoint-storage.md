# Restricted checkpoint storage

The [journal](../src/prima_cell_kg/checkpoint_storage.py) stores a lease
and manifest in one versioned JSON object. Its caller is a trusted broker.
A session can supply notes, but must never receive bucket write credentials.
Do not log the object, the metadata or provider diagnostics.

## Storage contract

Construct `Journal(bucket, expected)` with a dedicated private bucket and
the run loaded from independent protected configuration. The object name
is derived from the run ID. A digest in the name confers no permissions.
Never reuse an ID or delete and recreate a checkpoint to resolve a hold.

1. For a newly approved run, use `write(lease, manifest, if_generation_match=0)`
   once. Cloud Storage supports [generation
   preconditions](https://cloud.google.com/storage/docs/request-preconditions)
   for both create and replace.
2. On resume, call `read()`. It checks the current generation, byte limit,
   wire version, exact run and target. The returned `Stored.generation`
   belongs to the object store. The in-memory rehearsal's local counter
   must never be substituted for it.
3. After the broker independently authorizes a transition, persist it with
   `if_generation_match=observed.generation`. Use the generation returned
   by the write for the next update. Never combine a refreshed generation
   with stale contents. The client must supply fresh, unversioned
   [blob handles](https://cloud.google.com/python/docs/reference/storage/latest/google.cloud.storage.blob.Blob)
   and verify transfer integrity.
4. Any error is a hold. A write timeout can follow a successful commit.
   Re-read the current object and reconcile the attempt against independent
   accounting, scheduler and artifact records before deciding what to do.
   Missing or invalid objects, an interrupted inspection or contradictory
   evidence require independent resolution. Never infer absence of work
   from a missing acknowledgement.

Keep records below the one MiB limit. Store references to restricted
artifacts instead of payloads. Version one accepts only the pinned encoder's
exact output. Check old records before changing the schema or encoder.
A matching run and valid encoding cannot authenticate claims about jobs,
balances, approvals, ownership or time.

## Verification limits

Run `uv run --locked pytest tests/test_checkpoint_storage.py` for the
synthetic transport, fresh-process readback and lost acknowledgement cases.
The tests use no cloud identity or live scheduler. This is a persistence
component only. A deployment still needs restricted identities, a protected
clock, independently verified receipts and a broker that serializes lease
takeover with job acceptance. Every submitting path must persist intent
before dispatch and fence stale holders at acceptance. A generation check
alone cannot do that. Keep live execution disabled until separately approved
and demonstrated.
