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
