# Counting independent reports

The frozen baseline `exact-observations-v1` applies to one eligible
proposition after authorization, lineage filtering and quality checks.
Always recompute after an exclusion. Never assign a vote to a publication
or database just because its identifier differs.

1. Store each report with its accession, artifact, locator, method,
   epistemic status, quality rule, own-claim stance and grouping reason.
   Keep the reporting release (`reporting_id`) separate from the artifact
   with the underlying observations (`artifact_id`). A locator belongs
   to one reporting release. Admission and snapshot selection must check
   the rights of both lineages before grouping. Reporting the same sample
   through two releases never creates another vote.
   The stable ID identifies a report version. A reviewed correction can
   retain the same locator. Select only admitted versions at the requested
   cutoff before grouping. Resolve the observation through its ancestors
   to canonical sample IDs.
   Repeated use of the same sample counts conservatively as one unit within
   an exact comparison, even under a different assay or analysis. A paper
   can contain several independent samples. Unavoidable ambiguity goes in
   `unknown` or `publication_only` and contributes coverage alone.
2. Compare signed observations only after resolving ordered endpoints,
   predicate, mechanism, molecular states, biological context, conditions
   and readout. A positive observation of inhibition supports inhibition.
   An opposite sign opposes a claim only under a reviewed rule declaring
   the two effects exclusive. Missing comparison details preclude sign
   comparison. An interval qualifies as a null only when fully inside
   predefined equivalence bounds. Hypotheses carry no observed support.
3. Group identical sets of samples. Prefer attributable subsets to a
   pooled estimate. If the remaining minimal sets overlap, withhold both
   from voting until resolved. A lone pool contributes at most one vote.
   Keep every pool in provenance. Conflicting informative stances within
   one group yield one unresolved vote. Inconclusive reports alone receive
   no vote.
4. Report unknown and overlapping report IDs separately. The sensitivity
   range assumes between zero and one additional independent estimate per
   withheld report, an intentionally loose upper limit. It never changes
   the voting denominator.

Use the restricted working graph for origin resolution. A caller must
supply an authorized set with complete lineage visibility. The recursive query starts from
the selected reports and withholds results when row security could hide
part of the lineage. Before a new import changes
the unit rule, compare the proposed result with this baseline and freeze
a new version separately.
