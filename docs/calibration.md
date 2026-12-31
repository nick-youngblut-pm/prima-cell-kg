# Synthetic review calibration

Use `prima_cell_kg.calibration` to rehearse a fixed review design on small,
deliberately incorrect examples. **Every result still requires manual promotion
approval.** A passing comparison confers no live clearance. There is no
hidden evaluation, model call, admission or publication step here.

## Freeze one design per evidence class and scope

Before seeing decisions, pin the source type, predicate, evidence class,
producer and reviewer model versions, both prompt versions and policy version.
Use distinct canonical model identities. Supply a digest of the synthetic batch,
a seed independent of outcomes, risk strata with exact sampling rates, an
acceptable false acceptance limit and a simultaneous one-sided confidence level.
Compute the batch digest with `challenge_digest`. `measure` recomputes it
and stops on any mismatch. Calling `evaluate` directly checks only the
digest's format and cannot detect edits to the underlying content.

All values below are illustrative.

```python
from fractions import Fraction
from prima_cell_kg.calibration import (
    Case,
    Challenge,
    Decision,
    Plan,
    Scope,
    Stratum,
    evaluate,
)

scope = Scope("toy", "sign", "support", "p", "1", "a", "r", "1", "b", "v1")
cases = tuple(
    Case(f"{risk}-{c}-{i}", f"{risk}-{c}-u{i}", risk, c)
    for risk in ("new", "common")
    for c in Challenge
    for i in range(15)
)
plan = Plan(
    scope=scope,
    batch_digest="a" * 64,  # placeholder
    seed="demo",
    strata=(Stratum("new", Fraction(1)), Stratum("common", Fraction(1, 2))),
    cases=cases,
    maximum_false_acceptance=Fraction(1, 2),
    confidence=Fraction(19, 20),
    controls=tuple(f"control-{i}" for i in range(8)),
)
assert plan.minimum_per_cell == 8

# Simulate paired decisions. Both models reject every incorrect example.
digest = plan.digest
rows = [
    Decision(digest, i, producer_accepts=False, reviewer_accepts=False)
    for sample in plan.samples
    for i in sample.selected_ids
]
# It must also accept every correct control.
rows += [Decision(digest, i, True, True) for i in plan.controls]
report = evaluate(plan, rows)
assert report.counts.total == 115 and report.within_limit
```

Include each of these categories within each declared risk stratum.

| Category | Example of the injected error |
| --- | --- |
| Flipped sign | A record says activation where the source says inhibition. |
| Fabricated claim | The proposed relationship never appears in the source. |
| Missing field | A signed predicate lacks a required sign. |
| Duplicate experiment | A mirror and its original are counted twice. Treat the pair as one test unit. |
| Provenance error | A claim points to the wrong experiment. |

Define risk assignments before sampling, for example to cover changed mappings,
rare predicates and missing context where present. Use one case per independent
unit. The plan rejects repeated case or unit IDs anywhere in the frame. In each
risk and category cell, rank IDs by SHA-256 of compact JSON `[seed, case_id]`
(with ASCII escapes), breaking ties by ID. Take the first `ceil(rate * population)`
without replacement. The example takes 15 new and 8 common cases per category.
The immutable plan records the full frame, procedure version, derived minimum,
cell populations and selected IDs. Its digest binds all of these and the inputs
above, independent of input order.

## Measure the offline reviewer

`measure` obtains the decisions from
[simulated review](evidence_review.md) instead of accepting them by hand.
Stage one deliberately corrupted batch per case, keyed by case ID, and one
correct batch per control. Put a mirrored experiment and its original in the
same batch.

```python
plan = Plan(..., batch_digest=challenge_digest(batches), controls=controls)
report = measure(plan, batches, adapter, reconstruct, inspect)
```

The reviewer must accept every control in the same run. One rejected control
fails the report, so rejecting everything cannot pass. The plan needs at least
`minimum_per_cell` controls.

The reader returns `Absent` when it searched the source and the record is not
there. Only a fabricated claim may get that answer. A plain `Unavailable`
means the reviewer could not answer. It stops the run with no report, as does
`Absent` for a record that exists. Never return `Absent` for an outage.

`challenge_digest` covers every staged claim, source digest and review access.
Any change after freezing stops the run. Each batch must also match the
whole scope: source type, predicate, evidence class, models, versions,
prompts and policy. `Scope.of` derives it from the staged report, review
access and adapter rules, exactly as publication does. The producer staged the error and
counts as accepting it. The reviewer falsely accepts only when every
verdict on that batch accepts, so here disagreement means the reviewer
caught the error. Run one plan per evidence class.
[The test](../tests/test_calibration_review.py) covers all five categories
and a reviewer that misses two of them. Its cases are public, so it
measures the procedure and qualifies no reviewer.

## Interpret the result

Supply exactly one pair of binary decisions per selected case with the frozen
plan digest. Evaluate each evidence class separately. A reviewer acceptance
counts as a false acceptance even if the producer rejected the case.
Opposite decisions count as a disagreement. Agreement can still be wrong.
Missing decisions invalidate the evaluation. Counts and rates use all selected
cases in the cell or plan as their denominator. Plan totals describe the
sample mix and do not estimate population rates under unequal sampling.

For simultaneous confidence `C` across `m` cells, use Bonferroni tail probability
`alpha = (1 - C) / m` in each cell. At limit `L` the probability of zero errors
is `(1 - L)^n`. The smallest feasible sample is the first positive integer
`n` with `(1 - L)^n <= alpha`. Reject any smaller cell before evaluation.
This justifies feasibility with zero errors only. A design intended to tolerate
errors or attain a target power may need more cases.

For `k < n` false acceptances, the one-sided Clopper–Pearson upper endpoint
solves `P(Binomial(n, p) <= k) = alpha` for `p`. At `k = n` use one.
The evaluator inverts the exact binomial tail with integer arithmetic and
rounds the endpoint upward by less than or equal to one billionth. The grid
includes the exact limit, so equality passes and rounding cannot change the
decision. Every cell must meet the limit. One failing cell requires fresh
evaluation even when the overall observed error rate is low.

The interpretation assumes independent, identically distributed Bernoulli
outcomes within each cell and selection independent of the decisions. It
targets the process generating examples. It does not estimate defects in a
fixed batch. Synthetic examples only exercise the arithmetic. IDs cannot
establish independence or rule out leakage. Confidence applies to this one
prespecified plan, with no repeated looks, reseeding or pooling across plans.

## Retain the outcome

Wrap the report with the identity of the custodian who holds the cases
and the producer whose claims it covers. They must differ.

```python
from prima_cell_kg.calibration import Calibration

record = Calibration(custodian="custodian", producer="producer", report=report)
saved = record.encode()
assert Calibration.decode(saved, record.digest) == record
```

Keep the encoded bytes outside the database, including for failures. Decoding
repeats the evaluation from the plan and decisions, so edited totals or
bounds fail even with a matching digest. `scope.coverage` is the
protected key for this evidence. The
[publication rehearsal](promotion.md) checks it against the release.

Changes to the frame, scope, models, prompts, policy or design require fresh
decisions. A digest detects mismatches but cannot prove when a plan was frozen,
authenticate a reviewer or verify model approvals. Any future live evaluation
needs independent custody of hidden cases disjoint from public examples,
external approval records and separate review and publication controls.
None of these tools waives deterministic checks, individual review,
adjudication, spending limits or recovery requirements.
