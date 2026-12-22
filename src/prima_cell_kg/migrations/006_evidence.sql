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
    quality_assessment text NOT NULL CHECK (quality_assessment IN ('pass','fail','unavailable')),
    sample_size integer CHECK (sample_size > 0),
    experiment_ids text[] NOT NULL DEFAULT '{}'
        CHECK (public.valid_rights_list(experiment_ids) AND cardinality(experiment_ids) <= 1000),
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
    CHECK (independence = 'traceable' OR cardinality(experiment_ids) = 0),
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

-- Freeze only the experiments behind this result. The artifact and its
-- complete ancestry remain attached for provenance and permission checks.
CREATE FUNCTION kg.select_experiments() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = off AS $$
DECLARE
    choices text[];
    ancestor_count integer;
    incomplete boolean;
BEGIN
    IF NEW.independence <> 'traceable' THEN
        RETURN NEW;
    END IF;
    WITH RECURSIVE reach(id) AS (
        SELECT NEW.artifact_id
        UNION
        SELECT d.parent_id FROM reach r JOIN kg.derivation d ON d.child_id = r.id
    ), bounded AS MATERIALIZED (
        SELECT id FROM reach LIMIT 1001
    ), experiments AS (
        SELECT DISTINCT e.id, e.stable_id::text AS label, e.sample_count FROM bounded b
        JOIN kg.artifact_experiment ae ON ae.artifact_id = b.id
        JOIN kg.experiment e ON e.id = ae.experiment_id
        LIMIT 1001
    )
    SELECT (SELECT count(*) FROM bounded),
           ARRAY(SELECT label FROM experiments ORDER BY label COLLATE "C"),
           EXISTS (
               -- Links may precede their targets inside a data-modifying CTE.
               -- Resolve all targets before trusting any declared count.
               SELECT FROM bounded b LEFT JOIN kg.artifact a ON a.id = b.id
               LEFT JOIN public.source_release r ON r.artifact_id = a.stable_id
               WHERE cardinality(r.upstream_ids) IS DISTINCT FROM (
                   SELECT count(*) FROM kg.derivation d WHERE d.child_id = b.id
               ) OR a.experiment_count IS DISTINCT FROM (
                   SELECT count(*) FROM kg.artifact_experiment ae
                   JOIN kg.experiment e ON e.id = ae.experiment_id
                   WHERE ae.artifact_id = b.id
               )
           ) OR EXISTS (
               SELECT FROM experiments x WHERE x.sample_count <> (
                   SELECT count(*) FROM kg.experiment_sample es
                   JOIN kg.sample s ON s.id = es.sample_id AND s.study_id = es.study_id
                   WHERE es.experiment_id = x.id
               )
           )
    INTO ancestor_count, choices, incomplete;
    IF ancestor_count > 1000 OR cardinality(choices) > 1000 THEN
        RAISE EXCEPTION 'report ancestry exceeds limit' USING ERRCODE = '23514';
    END IF;
    IF incomplete THEN
        RAISE EXCEPTION 'incomplete experiment or sample links' USING ERRCODE = '23514';
    END IF;
    IF cardinality(NEW.experiment_ids) = 0 AND cardinality(choices) = 1 THEN
        NEW.experiment_ids := choices;
    END IF;
    IF cardinality(NEW.experiment_ids) NOT BETWEEN 1 AND 1000
       OR NOT (NEW.experiment_ids <@ choices)
       OR NEW.experiment_ids <> ARRAY(
           SELECT DISTINCT x COLLATE "C" FROM unnest(NEW.experiment_ids) AS t(x) ORDER BY 1
       ) THEN
        RAISE EXCEPTION 'select the exact experiments in byte order without duplicates' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER evidence_experiments BEFORE INSERT ON kg.evidence
    FOR EACH ROW EXECUTE FUNCTION kg.select_experiments();
