# Same-run adapter validation

A new adapter or analysis script can pass the synthetic gate in its first
run. The verifier checks the code review, a known-answer test and the
evidence review together. It never executes submitted code or writes graph
rows. A passing result confers no live permissions.

1. Build an `Adapter` from trusted inputs. Use the checkpoint `Run` with
   the evidence `Access` scope and policy version, the source artifact hash
   in `input_digests` and the measured image SHA-256 in `image_digest`.
   For container jobs also retain the verified `Run.container` image and
   conversion pins. Include the complete source bytes, sorted exact dependency
   pins, the active admission rules digest and a small input with an independently
   chosen expected output. Pins use lowercase names separated by hyphens
   and exact versions such as `python==3.12.0` or `example==2.0.post1`.
   Numeric versions may include an epoch, pre-release, post-release,
   development or local build segment. Hold unsupported pins without
   approximating the installed version.
2. Before any approval, a separate approver verifies the protected revision
   on their own connection with `verify_revision(connection, "protected")`.
   They authorize the evidence scope and call
   `authority.approve_scope(adapter.rules_scope, adapter.rules_policy, deadline)`
   for the agreed rules. Leave this extra scope without spending routes.
   Its key is fixed by run ID. Changed rules require separate approval
   for a new run. Approval also pins the entire checkpoint `Run`.
   The [review scope](evidence_review.md) controls access
   and holds only evidence verdicts for one review chain. The rules scope
   holds the independent code verdicts without duplicating the budget.
3. Set `Batch.adapter_sha256` to `adapter.digest`. This binds the evidence to
   the entire implementation and fixture. The approved reviewer independently
   checks the source, dependencies, environment and fixture, observes the
   output and creates a `KnownAnswer` for that digest. Retain the exact
   adapter inputs even if evidence review comes first. The same reviewer can
   issue both the `CodeReview` and the separate evidence `Review`. Use the
   approved prompt version covering both tasks.
4. Retain both records' `encode()` bytes by digest in immutable restricted
   storage. Use the authenticated reviewer connection and trusted
   `Readers(working, protected)`. Normally call `record_code_review` first,
   then `record_adapter_evidence(connection, readers, adapter, evidence, code=code)`
   with the accepted code record. The latter checks adapter corrections before
   calling the generic evidence writer. Serialize writes for the run, commit
   each record before the next call and use fresh read-committed readers.
   On a first attempt with no code verdict, evidence may come first.
   In that case omit `code` and supply the recorded review as
   `recorded_evidence` to `record_code_review`. An evidence rejection targeting
   the adapter rules out a code acceptance for that attempt.
   Checkpoint both digests in `Manifest.notes.reviews`, retaining earlier
   reviews. Recover retained bytes with `CodeReview.decode` and `Review.decode`
   against those digests.
5. In the admission transaction call
   `verify_adapter(readers, manifest, expected, batch, code, evidence)`.
   Reconstruct `expected` and `batch` independently from the current run,
   actual executable and staged bytes. Take the effective rules from
   `rules_digest()` as described below. Use trusted record
   types and fresh readers with complete ledger visibility and `SELECT`
   on their respective Alembic revision tables. The evidence checks require
   both targets at the installed heads. Hold on any error.
   The returned sample describes coverage. The caller must still serialize
   against concurrent changes, validate all rows, rights and lineage and
   check current authority before merge.

## Pin the admission rules in force

`Adapter.rules_sha256` must equal `prima_cell_kg.admission.rules_digest()`
for the installed package. The digest covers the source of every module that
decides admission and the working and protected revision heads. The approver
computes it from the reviewed package before calling `authority.approve_scope`:

```bash
uv run --locked python -c "from prima_cell_kg.admission import rules_digest; print(rules_digest())"
```

`project_batch` and `admit` refuse any other value. A process reads the digest
once, when it imports the package, so it keeps describing the code that is
running. Restart admission processes after an upgrade.
Any edit to those modules, even a comment, and any new working or protected
revision needs separate approval for a new run. Finish or abandon open runs
before upgrading the package. A replay of a batch admitted under earlier rules
is also refused, so reconcile uncertain commits against `kg.admission_batch`
first. Records already admitted keep their original digest and stay publishable.

A `kg.artifact_exclusion` keyed by a rules digest covers only batches admitted
under that digest. After a rules change, record the exclusion again under the
new digest before admitting anything. An exclusion keyed by the
[snapshot policy digest](snapshots.md) keeps blocking the source in new
snapshots across rules changes.

## Corrections

For a corrected batch, pass the ordered tuple of prior evidence reviews as
`previous` and the matching tuple of retained adapters as `previous_adapters`
to each recording call and to `verify_adapter`. Preserve rejected verdicts
in the checkpoint too.

- If code review or the known answer failed, stop before recording evidence.
  Correct the executable and obtain a fresh accepted code verdict first.
- If evidence rejected the adapter, correct the executable, retest it and
  record its accepted code verdict before recording the new evidence review.
  A new fixture alone cannot correct the executable. An invalid retry saved
  directly through the generic evidence writer requires a new authorized run.
- If only mappings, release changes or claims changed, reuse the unchanged
  adapter's accepted `CodeReview`. Record only the corrected evidence with
  `record_adapter_evidence` and verify the full history.

A recorded code verdict is final for that source, pins and image in this
run. Correcting only the fixture after a code verdict requires a new
authorized run. So does changing the checkpoint image or other run metadata,
or replacing accepted evidence.

The [fixture](../tests/test_adapter_validation.py) runs a local sign mapping
with a simulated image pin. [PostgreSQL tests](../tests/test_adapter_validation_postgres.py)
use distinct database logins in disposable CI. Live identity separation,
container execution and storage durability remain unverified.
