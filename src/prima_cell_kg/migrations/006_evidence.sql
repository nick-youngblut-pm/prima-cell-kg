-- A report describes a single claim. Opposite-sign comparisons are query-relative.
CREATE TABLE kg.evidence (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    assertion_id bigint NOT NULL,
    artifact_id bigint NOT NULL,
    locator kg.label NOT NULL,
    reporting_id kg.label NOT NULL,
    FOREIGN KEY (assertion_id, artifact_id, locator, reporting_id)
        REFERENCES kg.assertion_artifact (assertion_id, artifact_id, locator, reporting_id),
    source_form kg.label NOT NULL,
    study_design kg.label NOT NULL,
    method kg.label NOT NULL,
    epistemic_status text NOT NULL CHECK (epistemic_status IN ('observed','inferred','hypothesis')),
    quality_rule kg.label NOT NULL,
    stance text NOT NULL CHECK (stance IN ('support','opposition','qualified_null','inconclusive')),
    ci_low numeric,
    ci_high numeric,
    margin_low numeric,
    margin_high numeric,
    readout kg.label NOT NULL,
    conditions kg.label NOT NULL,
    grouping_rule kg.label NOT NULL CHECK (grouping_rule = 'exact-observations-v1'),
    grouping_reason kg.label NOT NULL,
    independence text NOT NULL CHECK (independence IN ('traceable','publication_only','unknown')),
    publication_id bigint REFERENCES kg.publication,
    CHECK (independence <> 'publication_only' OR publication_id IS NOT NULL),
    CHECK (epistemic_status <> 'hypothesis' OR stance = 'inconclusive'),
    CHECK (num_nonnulls(ci_low,ci_high) = 0 OR
        (num_nonnulls(ci_low,ci_high) = 2 AND '-Infinity' < ci_low AND ci_low <= ci_high AND ci_high < 'Infinity')),
    CHECK (num_nonnulls(margin_low,margin_high) = 0 OR
        (num_nonnulls(margin_low,margin_high) = 2 AND '-Infinity' < margin_low AND margin_low < 0
         AND 0 < margin_high AND margin_high < 'Infinity')),
    CHECK (stance <> 'qualified_null' OR
        (num_nonnulls(ci_low,ci_high,margin_low,margin_high) = 4
         AND margin_low <= ci_low AND ci_high <= margin_high))
);
-- A later reviewed correction may retain its locator. The admission
-- history selects exactly the eligible version at a given cutoff.
CREATE INDEX evidence_by_claim ON kg.evidence (assertion_id, artifact_id, locator);
CREATE INDEX evidence_by_reporter ON kg.evidence (reporting_id, locator);
CREATE INDEX evidence_by_artifact ON kg.evidence (artifact_id, assertion_id);
CREATE TRIGGER evidence_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.evidence
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
