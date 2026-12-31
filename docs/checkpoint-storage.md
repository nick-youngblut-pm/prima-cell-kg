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
   Missing or invalid objects or contradictory evidence require independent
   resolution. The [broker](#broker) can repeat an interrupted inspection. Never infer absence of work
   from a missing acknowledgement.

Keep records below the one MiB limit. Store references to restricted
artifacts instead of payloads. Version one accepts only the pinned encoder's
exact output. Check old records before changing the schema or encoder.
A matching run and valid encoding cannot authenticate claims about jobs,
balances, approvals, ownership or time.

## Verification limits

Run `uv run --locked pytest tests/test_checkpoint_storage.py` for the
synthetic transport, fresh-process readback and lost acknowledgement cases.
The tests use no cloud identity or live scheduler. A deployment still needs
restricted identities and independently verified receipts. Keep live
execution disabled until separately approved and demonstrated.

## Broker

[JournalStore](../src/prima_cell_kg/broker.py) runs the same state machine as
the in-memory rehearsal on this journal. It alone may write the object.

- A lease has one holder, a random fencing token and an expiry of at most
  five minutes. A holder can renew or release it. Others wait for the expiry.
- A generation check alone cannot fence a submission. The broker therefore
  also holds an exclusive lock on its own ledger session, from the
  last lease check until the scheduler has answered. Acquiring a lease needs
  the same lock. The database also supplies the time.
- It saves the attempt, reserves its maximum and saves again before it submits
  once. A missing answer leaves the attempt unknown. Later sessions look for
  that exact attempt and never submit it again.
- A crash during an inspection leaves a marker that blocks submission. A new
  complete inspection by the current holder replaces it and never submits.
  Only failed or cancelled work can be submitted again, so the marker stays if
  an attempt shows either state. The lost look might have contradicted it.
- A crash or refusal during a reservation leaves the prepared attempt. The next
  inspection drops it only if the ledger holds no reservation and the backend
  has no such job. Otherwise it becomes an attempt with an unknown outcome.

Open the bucket with [open_bucket](../src/prima_cell_kg/cloud_storage.py). It
requires the project ID and number from the owner pin and checks who owns the
bucket and that it is private before returning a handle. It acts as the
planned `broker` account, not as the active login, and ignores the active
gcloud project and any endpoint override. Test with `uv run --locked pytest tests/test_broker.py
tests/test_cloud_storage.py`.
