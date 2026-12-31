-- Show each report's technical record and whether it is confounded. NULL in
-- confounded means unassessed. NULL in technical_id means no record was cited.
ALTER TABLE projection.snapshot DROP CONSTRAINT snapshot_serving_revision_check;
ALTER TABLE projection.snapshot ADD CONSTRAINT snapshot_serving_revision_check
    CHECK (serving_revision IN ('s001_projection', 's002_report_coverage'));

CREATE TABLE projection.technical (
    evidence_id projection.digest PRIMARY KEY REFERENCES projection.evidence,
    technical_id text NOT NULL,
    confounded boolean
);
REVOKE ALL ON projection.technical FROM PUBLIC;

CREATE OR REPLACE VIEW serving.evidence AS
SELECT i.snapshot_id, i.assertion_id AS claim_id, i.group_id, i.stance AS relative_stance,
       i.outcome, e.*, t.technical_id, t.confounded
FROM projection.consensus_input i JOIN projection.evidence e USING (evidence_id)
LEFT JOIN projection.technical t USING (evidence_id);

-- Each withheld report could add between zero and one independent estimate.
-- Report that range beside the counts and never in eligible or voting.
CREATE OR REPLACE VIEW serving.relationship AS
SELECT c.*, a.scope_id, s.state AS scope_state, a.predicate, a.is_symmetric,
       a.source_id, a.source_kind, x.taxon AS source_taxon,
       a.target_id, a.target_kind, y.taxon AS target_taxon,
       a.sign, a.mechanism, a.source_state, a.target_state,
       a.sequence_ref, a.residue, a.site, a.after_state,
       support::numeric / nullif(voting, 0) AS support_fraction,
       opposition::numeric / nullif(voting, 0) AS opposition_fraction,
       qualified_null::numeric / nullif(voting, 0) AS qualified_null_fraction,
       unresolved::numeric / nullif(voting, 0) AS unresolved_fraction,
       0::bigint AS sensitivity_low,
       unknown_origin + overlapping AS sensitivity_high
FROM projection.consensus c JOIN projection.assertion a USING (assertion_id)
JOIN projection.context s USING (scope_id)
JOIN projection.entity x ON x.entity_id = a.source_id
JOIN projection.entity y ON y.entity_id = a.target_id;
