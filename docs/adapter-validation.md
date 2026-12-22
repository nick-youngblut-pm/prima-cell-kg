# Same-run adapter validation

A new adapter or analysis script can pass the synthetic gate in its first
run. The verifier checks the code review, a known-answer test and the
evidence review together. It never executes submitted code or writes graph
rows. A passing result confers no live permissions.

1. Build an `Adapter` from trusted inputs. Use the checkpoint `Run` with
   the evidence `Access` scope and policy version, the source artifact hash
   in `input_digests` and the measured image SHA-256 in `image_digest`.
   For container jobs also retain the verified `Run.container` image and
   conversion pins. Include the complete source bytes, sorted exact dependency pins, the
   active admission rules digest and a small input with an independently
   chosen expected output. Pins use lowercase names separated by hyphens
   and numeric releases such as `python==3.12.0`.
2. Before reviews begin, a separate approver calls
   `authority.approve_scope(adapter.rules_scope, adapter.rules_policy, deadline)`
   for the agreed rules. Leave this extra scope without spending routes.
   Its key is fixed by run ID. Changed rules require separate approval
   for a new run. The [review scope](evidence_review.md) controls access
   and holds only evidence verdicts for one review chain. The rules scope
   holds the independent code verdicts without duplicating the budget.
3. Set `Batch.adapter_sha256` to `adapter.digest`. This binds the evidence to
   the entire implementation and fixture. The approved reviewer independently
   checks the source, dependencies, environment and fixture, observes the
   output and creates a `KnownAnswer` for that digest. The same reviewer can
   issue both the `CodeReview` and the separate evidence `Review`. Use the
   approved prompt version covering both tasks.
4. Retain both records' `encode()` bytes by digest in immutable restricted
   storage. Use the authenticated reviewer connection and trusted
   `Readers(working, protected)` to call `record_code_review` and `record_review`.
   Checkpoint both digests in `Manifest.notes.reviews`, retaining earlier
   reviews. Recover retained bytes with `CodeReview.decode` and `Review.decode`
   against those digests. A changed implementation needs a fresh test and both reviews,
   even if it produced identical rows. Accepted evidence closes the chain.
   Start a new authorized run for changes after acceptance.
5. In the admission transaction call
   `verify_adapter(readers, manifest, expected, batch, code, evidence)`.
   For a corrected batch supply the full sequence of previous evidence
   records as `previous`. Reconstruct `expected` and `batch` from the current run,
   actual executable, effective rules and staged bytes. Use trusted record
   types and fresh readers with complete ledger visibility and `SELECT`
   on their respective Alembic revision tables. The evidence checks require
   both targets at the installed heads. Hold on any error.
   The returned sample describes coverage. The caller must still serialize
   against concurrent changes, validate all rows, rights and lineage and
   check current authority before merge.

The [fixture](../tests/test_adapter_validation.py) runs a local sign mapping
with a simulated image pin. [PostgreSQL tests](../tests/test_adapter_validation_postgres.py)
use distinct database logins in disposable CI. Live identity separation,
container execution and storage durability remain unverified.
