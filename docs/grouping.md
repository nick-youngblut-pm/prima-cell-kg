# Counting independent reports

The frozen baseline `exact-observations-v1` applies to one eligible
proposition after authorization, lineage filtering and quality checks.
Always recompute after an exclusion. Never assign a vote to a publication
or database just because its identifier differs.

1. Store each report with its accession, artifact, locator, method,
   epistemic status, quality rule, own-claim stance and grouping reason.
   Record the assessment under that rule as `pass`, `fail` or `unavailable`.
   Keep the positive sample size when known and leave it null otherwise.
   Only passing items are eligible for a vote.
   Keep the reporting release (`reporting_id`) separate from the artifact
   with the underlying observations (`artifact_id`). A locator belongs
   to one reporting release. Admission and snapshot selection must check
   the rights of both lineages before grouping. Reporting the same sample
   through two releases never creates another vote.
   The stable ID identifies a report version. A reviewed correction can
   retain the same locator. Select only admitted versions at the requested
   cutoff before grouping. Pin the exact experiment IDs in each traceable
   report in `experiment_ids`, sorted
   in byte order (`COLLATE "C"`) without duplicates. The insert trigger checks membership
   in the observation ancestry. Complete all experiment and sample links
   first, even when constraints are deferred. The trigger can fill an empty array only when that
   ancestry has one experiment. A pool names every contributing experiment.
   Register each physical sample once under the original study and model
   subsequent deposits as derived artifacts. Mark unresolved cross-study
   aliases as `unknown`. The loader uses the registered IDs directly.
   Repeated use of the same sample counts conservatively as one unit within
   an exact comparison, even under a different assay or analysis. A paper
   can contain several independent samples. Unavoidable ambiguity goes in
   `unknown` or `publication_only` and contributes coverage alone.
   Leave `experiment_ids` empty for both statuses. A citation with no attributable
   observations can use a reference artifact with zero experiments and
   the publication ID. Retain all known sources needed for rights checks
   independently of the absence of a vote.
2. Compare signed observations only after resolving ordered endpoints,
   predicate, mechanism, molecular states, biological context, conditions
   and readout. A positive observation of inhibition supports inhibition.
   An opposite sign opposes a claim only under a reviewed rule declaring
   the two effects exclusive. Missing comparison details preclude sign
   comparison. Resolve the context state and all required terms and
   components before constructing a scope. An arbitrary scope ID cannot
   establish completeness. Skip sign comparison for missing dimensions,
   mechanisms or molecular states. Select IDs for one assertion with matching
   `kg.evidence.readout` and `kg.evidence.conditions` before grouping.
   Neither field is part of the assertion key. Keep the stored stance
   for that exact comparison, including inconclusive hypotheses. Only a supporting
   observation can become opposition to a different, exclusive opposite
   claim. Do not reverse stored opposition or nulls.
   Supply `classify(null_interval=...)` only for a reported
   null test. Keep confidence intervals for directional results in the
   evidence row without passing them to that argument. An interval qualifies as a null only when fully inside
   predefined equivalence bounds. Hypotheses carry no observed support.
3. Group identical sets of samples. Prefer attributable subsets to a
   pooled estimate even when the subset is inconclusive. Determine
   independence before inspecting the direction of the result.
   If the remaining minimal sets overlap, withhold both
   from voting until resolved. A lone pool contributes at most one vote.
   Keep every pool in provenance. Conflicting informative stances within
   one group yield one unresolved vote. Inconclusive reports alone receive
   no vote.
4. Report unknown and overlapping report IDs separately. The sensitivity
   range assumes between zero and one additional independent estimate per
   withheld report, an intentionally loose upper limit. It never changes
   the voting denominator. `kg.consensus_fraction` and
   `serving.relationship` show it as `sensitivity_low` and
   `sensitivity_high`. It covers only reports listed under that claim.

## Use the working graph

Call `prima_cell_kg.evidence.install_evidence(connection)` to install at
least `w006_evidence`. Supply a trusted connection with complete lineage
visibility and a finite statement timeout for inserts and reads. Each
insert traverses at most 1,000 artifacts and permits up to 1,000 distinct
experiments. Call `load_reports(connection, ids)` on an authorized selection
of up to 10,000 reports. It rejects more than 100,000 joined sample rows
or incomplete visibility instead of returning partial groups. Apply the
predicate comparison and call `group_reports` for one proposition at a time.
Before changing the unit rule, compare results with this baseline and freeze
a new version separately.

## Before importing study data

A staged report can name one record in `kg.technical_context` with the
optional `technical` key. Store the record first. Admission refuses an
unknown record or one from another biological scope. The reviewer
reconstructs the record ID and its state (`confounded`, `unconfounded` or
`unassessed`) from the source. Omit the key when the source describes no
technical record. Reports are append-only, so a later link needs a correction.

`serving.evidence` shows `technical_id` and `confounded`. An empty
`technical_id` means no record was cited. An empty `confounded` beside a
record means nobody assessed it. The flag changes no vote or count.

Readers see the technical record's stable ID and its flag. Never put the name
of a restricted or excluded study, or anything that identifies one, in that
ID. No other technical detail reaches them. Hold imports that need assay-specific strata
or replicate counts in the serving copy.
