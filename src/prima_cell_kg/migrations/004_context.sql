-- Install after identity and before importing assertions. A context is assembled
-- and named in one transaction. Only the normalized biological scope is hashed.
-- The predecessor has no context table. Block writes between the preflight
-- and constraint creation so a concurrent import cannot introduce a scope.
LOCK TABLE kg.assertion IN SHARE ROW EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM kg.assertion) THEN
        RAISE EXCEPTION 'unbound assertion scopes prevent context upgrade'
            USING ERRCODE = '23503',
            HINT = 'Stay at the identity revision. Reconcile each distinct scope_id '
                   'on a fresh target in a separately reviewed migration.';
    END IF;
END;
$$;

CREATE TYPE kg.scope_state AS ENUM
    ('specified','unknown','unreported','inapplicable','withheld','independent');
CREATE TYPE kg.design AS ENUM
    ('observational','interventional','unknown','unreported','inapplicable','withheld');
CREATE TYPE kg.value_state AS ENUM
    ('reported','unknown','unreported','inapplicable','withheld');
CREATE TYPE kg.dimension AS ENUM (
    'taxon','strain','subspecies','tissue','anatomical_region','cell_type','subtype',
    'cell_line','cell_state','developmental_stage','differentiation_stage','disease',
    'physiology','cell_cycle','genetic_background','genotype','age','sex','ancestry',
    'control','culture'
);

CREATE DOMAIN kg.seconds AS numeric CHECK (VALUE >= 0 AND VALUE < 'Infinity');
CREATE TABLE kg.context (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE,
    digest bytea UNIQUE,
    state kg.scope_state NOT NULL,
    design kg.design NOT NULL DEFAULT 'unreported',
    sample_state kg.value_state NOT NULL DEFAULT 'unreported',
    sample_s kg.seconds,
    CHECK ((sample_state = 'reported') = (sample_s IS NOT NULL)),
    CHECK (state = 'specified' OR (design = 'unreported' AND sample_state = 'unreported'))
);
ALTER TABLE kg.assertion ADD FOREIGN KEY (scope_id) REFERENCES kg.context (stable_id);
CREATE INDEX assertion_scope ON kg.assertion (scope_id);

-- Omitted dimensions mean unreported. Store no redundant unreported rows.
CREATE TABLE kg.context_term (
    context_id bigint REFERENCES kg.context,
    dimension kg.dimension,
    state kg.value_state NOT NULL CHECK (state <> 'unreported'),
    normalized kg.label,
    CHECK ((state = 'reported') = (normalized IS NOT NULL)),
    PRIMARY KEY (context_id, dimension)
);
CREATE INDEX term_lookup ON kg.context_term (dimension, normalized, context_id);

-- Components form a set. Simultaneous components can share a step. Canonical
-- times use seconds. Keep unresolved interventions and unsupported dose
-- conversions in staging. Never encode a reported dose as missing.
CREATE TYPE kg.modality AS ENUM ('genetic','chemical','environmental','cytokine');
CREATE TYPE kg.dose_unit AS ENUM ('mol/L','g/L','U/mL','mg/kg','fraction','Cel','Gy','count');
CREATE TABLE kg.context_component (
    context_id bigint REFERENCES kg.context NOT NULL,
    id bigint GENERATED ALWAYS AS IDENTITY,
    modality kg.modality NOT NULL,
    entity kg.label NOT NULL REFERENCES kg.entity (stable_id),
    action_state kg.value_state NOT NULL DEFAULT 'unreported',
    action kg.label, -- e.g. activation vs inhibition of the same target
    dose_state kg.value_state NOT NULL DEFAULT 'unreported',
    dose numeric,
    unit kg.dose_unit,
    onset_state kg.value_state NOT NULL DEFAULT 'unreported',
    onset_s kg.seconds,
    duration_state kg.value_state NOT NULL DEFAULT 'unreported',
    duration_s kg.seconds,
    order_state kg.value_state NOT NULL DEFAULT 'unreported',
    step integer CHECK (step > 0),
    PRIMARY KEY (context_id, id),
    CHECK (unit NOT IN ('Cel','Gy') OR modality = 'environmental'),
    CHECK ((action_state = 'reported') = (action IS NOT NULL)),
    CHECK ((dose_state = 'reported') = (dose IS NOT NULL)),
    CHECK ((dose IS NULL) = (unit IS NULL)),
    CHECK (dose > '-Infinity' AND dose < 'Infinity' AND
        CASE unit WHEN 'Cel' THEN dose >= -273.15
                  WHEN 'fraction' THEN dose BETWEEN 0 AND 1
                  WHEN 'count' THEN dose >= 0 AND trunc(dose) = dose
                  ELSE dose >= 0 END),
    CHECK ((onset_state = 'reported') = (onset_s IS NOT NULL)),
    CHECK ((duration_state = 'reported') = (duration_s IS NOT NULL)),
    CHECK ((order_state = 'reported') = (step IS NOT NULL)),
    UNIQUE NULLS NOT DISTINCT (context_id, modality, entity, action_state, action, dose_state, dose, unit,
        onset_state, onset_s, duration_state, duration_s, order_state, step)
);
CREATE INDEX component_lookup ON kg.context_component (entity, context_id);

-- Use ordered JSON arrays only as an unambiguous digest encoding. Strip
-- insignificant decimal zeros and exclude source spellings and local keys.
CREATE FUNCTION kg.context_digest(c kg.context) RETURNS bytea
LANGUAGE sql STABLE AS $$
    SELECT sha256(convert_to(jsonb_build_array(
        'scope-v1', (c).state, (c).design, (c).sample_state, trim_scale((c).sample_s),
        (SELECT jsonb_agg(jsonb_build_array(dimension, state, normalized)
                          ORDER BY dimension::text COLLATE "C")
         FROM kg.context_term WHERE context_id = (c).id),
        (SELECT jsonb_agg(item ORDER BY item::text COLLATE "C")
         FROM (
            SELECT jsonb_build_array(modality, entity, action_state, action, dose_state, trim_scale(dose), unit,
                onset_state, trim_scale(onset_s), duration_state, trim_scale(duration_s),
                order_state, step) AS item
            FROM kg.context_component WHERE context_id = (c).id
         ) AS components)
    )::text, 'UTF8'))
$$;

CREATE FUNCTION kg.name_context() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    has_components boolean;
    has_terms boolean;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.stable_id IS NOT NULL OR NEW.digest IS NOT NULL THEN
            RAISE EXCEPTION 'insert unnamed context first' USING ERRCODE = '23514';
        END IF;
        RETURN NEW;
    END IF;
    IF OLD.stable_id IS NOT NULL OR NEW.id <> OLD.id OR NEW.stable_id IS NULL THEN
        RAISE EXCEPTION 'context is immutable' USING ERRCODE = '23514';
    END IF;
    SELECT EXISTS (SELECT FROM kg.context_component WHERE context_id = OLD.id)
        INTO has_components;
    SELECT EXISTS (SELECT FROM kg.context_term WHERE context_id = OLD.id)
        INTO has_terms;
    IF has_components <> (NEW.design = 'interventional')
       OR (NEW.state = 'specified') <> (has_terms OR NEW.design <> 'unreported'
                                       OR NEW.sample_state <> 'unreported') THEN
        RAISE EXCEPTION 'inconsistent context state or design' USING ERRCODE = '23514';
    END IF;
    NEW.digest := kg.context_digest(NEW);
    RETURN NEW;
END;
$$;
CREATE TRIGGER name_context BEFORE INSERT OR UPDATE ON kg.context
    FOR EACH ROW EXECUTE FUNCTION kg.name_context();

CREATE FUNCTION kg.require_named_context() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM kg.context c WHERE c.id = NEW.id AND
               (c.stable_id IS NULL OR c.digest IS DISTINCT FROM kg.context_digest(c))) THEN
        RAISE EXCEPTION 'unfinished context' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER require_named_context AFTER INSERT ON kg.context
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.require_named_context();

-- No transaction can see another transaction's unfinished scope.
CREATE FUNCTION kg.require_open_context() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT FROM kg.context WHERE id = NEW.context_id AND stable_id IS NULL) THEN
        RAISE EXCEPTION 'context is absent or immutable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER add_term BEFORE INSERT ON kg.context_term
    FOR EACH ROW EXECUTE FUNCTION kg.require_open_context();
-- A condition can represent a defined intervention in any modality.
CREATE FUNCTION kg.check_component_kind() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM kg.entity e WHERE e.stable_id = NEW.entity AND
        (e.kind = 'condition' OR CASE NEW.modality
            WHEN 'genetic' THEN e.kind IN ('gene','transcript')
            WHEN 'chemical' THEN e.kind = 'small_molecule'
            WHEN 'environmental' THEN e.kind = 'small_molecule'
            WHEN 'cytokine' THEN e.kind IN ('protein','complex')
        END)
    ) THEN
        RAISE EXCEPTION 'incompatible component entity' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER component_kind BEFORE INSERT ON kg.context_component
    FOR EACH ROW EXECUTE FUNCTION kg.check_component_kind();
CREATE TRIGGER add_component BEFORE INSERT ON kg.context_component
    FOR EACH ROW EXECUTE FUNCTION kg.require_open_context();

-- Each report can retain its original terms, units and technical conditions
-- even when multiple reports share the same biological scope.
CREATE TABLE kg.technical_context (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    context_id bigint NOT NULL REFERENCES kg.context,
    original_design kg.label,
    original_sample_time kg.label,
    biological_state kg.value_state NOT NULL DEFAULT 'unreported',
    biological_replicates integer CHECK (biological_replicates > 0),
    technical_state kg.value_state NOT NULL DEFAULT 'unreported',
    technical_replicates integer CHECK (technical_replicates > 0),
    confounded boolean, -- authoritative flag, NULL means unassessed
    detail_count integer NOT NULL CHECK (detail_count >= 0),
    CHECK ((biological_state = 'reported') = (biological_replicates IS NOT NULL)),
    CHECK ((technical_state = 'reported') = (technical_replicates IS NOT NULL)),
    UNIQUE (id, context_id)
);
CREATE INDEX technical_scope ON kg.technical_context (context_id);

CREATE TABLE kg.reported_term (
    report_id bigint,
    context_id bigint NOT NULL,
    dimension kg.dimension,
    original kg.label NOT NULL,
    PRIMARY KEY (report_id, dimension),
    FOREIGN KEY (report_id, context_id) REFERENCES kg.technical_context (id, context_id),
    FOREIGN KEY (context_id, dimension) REFERENCES kg.context_term
);
CREATE TABLE kg.reported_component (
    report_id bigint,
    context_id bigint NOT NULL,
    component_id bigint,
    original_modality kg.label,
    original_entity kg.label NOT NULL,
    original_action kg.label,
    original_dose kg.label,
    original_unit kg.label,
    original_onset kg.label,
    original_duration kg.label,
    original_order kg.label,
    PRIMARY KEY (report_id, component_id),
    FOREIGN KEY (report_id, context_id) REFERENCES kg.technical_context (id, context_id),
    FOREIGN KEY (context_id, component_id) REFERENCES kg.context_component
);

CREATE TYPE kg.technical_dimension AS ENUM (
    'collection','storage','preservation','dissociation','enrichment','sorting',
    'sample_type','pooling','processing_site','assay','analyte','protocol_version',
    'library_preparation','kit','chemistry','capture_platform','multiplexing',
    'spatial_resolution','manufacturer','sequencer_model','read_layout','read_length',
    'depth_summary','sequencing_run','lane','batch','plate','reference_build',
    'annotation_release','preprocessing','analysis_method','software','container',
    'configuration_digest','run_id','independent_units','sampling_frame','uncertainty',
    'detectable_effect','multiplicity','robustness','confounding'
);
CREATE TABLE kg.technical_term (
    report_id bigint REFERENCES kg.technical_context,
    dimension kg.technical_dimension,
    state kg.value_state NOT NULL,
    original kg.label,
    normalized kg.label,
    CHECK ((state = 'reported') = (normalized IS NOT NULL)),
    CHECK (state <> 'reported' OR original IS NOT NULL),
    CHECK (state NOT IN ('unreported','withheld') OR original IS NULL),
    PRIMARY KEY (report_id, dimension)
);
CREATE INDEX technical_lookup ON kg.technical_term (dimension, normalized, report_id);

-- Declare the total across all three detail tables. Committed reports
-- cannot be extended because every insertion must preserve that count.
CREATE FUNCTION kg.check_report() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    report bigint;
BEGIN
    IF TG_TABLE_NAME = 'technical_context' THEN
        report := NEW.id;
    ELSE
        report := NEW.report_id;
    END IF;
    IF NOT EXISTS (
        SELECT FROM kg.technical_context r JOIN kg.context c ON c.id = r.context_id
        WHERE r.id = report
          AND (r.original_design IS NULL OR c.design NOT IN ('unreported','withheld'))
          AND (r.original_sample_time IS NULL OR c.sample_state NOT IN ('unreported','withheld'))
          AND NOT EXISTS (
              SELECT FROM kg.reported_term o JOIN kg.context_term t USING (context_id, dimension)
              WHERE o.report_id = report AND t.state IN ('unreported','withheld'))
          AND NOT EXISTS (
              SELECT FROM kg.reported_component o JOIN kg.context_component p
                  ON (o.context_id, o.component_id) = (p.context_id, p.id)
              WHERE o.report_id = report AND (
                  (p.action_state IN ('unreported','withheld') AND o.original_action IS NOT NULL)
                  OR (p.dose_state IN ('unreported','withheld') AND
                      num_nonnulls(o.original_dose, o.original_unit) > 0)
                  OR (p.onset_state IN ('unreported','withheld') AND o.original_onset IS NOT NULL)
                  OR (p.duration_state IN ('unreported','withheld') AND o.original_duration IS NOT NULL)
                  OR (p.order_state IN ('unreported','withheld') AND o.original_order IS NOT NULL)))
          AND r.detail_count = (SELECT count(*) FROM kg.reported_term WHERE report_id = report)
                             + (SELECT count(*) FROM kg.reported_component WHERE report_id = report)
                             + (SELECT count(*) FROM kg.technical_term WHERE report_id = report)
          AND (r.confounded IS TRUE OR NOT EXISTS (
              SELECT FROM kg.technical_term WHERE report_id = report
              AND dimension = 'confounding' AND state = 'reported'))
    ) THEN
        RAISE EXCEPTION 'incomplete, extended or inconsistent report' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER immutable_context BEFORE DELETE OR TRUNCATE ON kg.context
    FOR EACH STATEMENT EXECUTE FUNCTION kg.reject_identity_change();
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY[
        'technical_context','reported_term','reported_component','technical_term'
    ] LOOP
        EXECUTE format('CREATE CONSTRAINT TRIGGER complete_report AFTER INSERT
            ON kg.%I DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
            EXECUTE FUNCTION kg.check_report()', relation);
    END LOOP;
    FOREACH relation IN ARRAY ARRAY[
        'context_term','context_component','reported_term','reported_component',
        'technical_context','technical_term'
    ] LOOP
        EXECUTE format('CREATE TRIGGER immutable_scope BEFORE UPDATE OR DELETE OR TRUNCATE
            ON kg.%I FOR EACH STATEMENT EXECUTE FUNCTION kg.reject_identity_change()', relation);
    END LOOP;
END;
$$;

-- Exact scopes require reported biology or an intervention. Explicitly
-- unknown or withheld details preclude exactness. Omitted dimensions are
-- unreported and cannot satisfy a request that specifies those dimensions.
CREATE FUNCTION kg.match_context(scope kg.label, wanted kg.label,
                                 allow_independent boolean DEFAULT false)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT coalesce((
        SELECT CASE
            WHEN c.id = w.id THEN 'exact'
            WHEN allow_independent AND c.state = 'independent' THEN 'broader'
        END
        FROM kg.context c, kg.context w
        WHERE c.stable_id = scope AND w.stable_id = wanted AND w.state = 'specified'
          AND (w.design = 'interventional' OR EXISTS (
              SELECT FROM kg.context_term t WHERE t.context_id = w.id
              AND t.state = 'reported' AND t.dimension NOT IN ('control','culture')))
          AND w.design NOT IN ('unknown','withheld')
          AND w.sample_state NOT IN ('unknown','withheld')
          AND NOT EXISTS (SELECT FROM kg.context_term t WHERE t.context_id = w.id
                          AND t.state IN ('unknown','withheld'))
          AND NOT EXISTS (
              SELECT FROM kg.context_component p WHERE p.context_id = w.id
              AND ARRAY[p.action_state,p.dose_state,p.onset_state,p.duration_state,p.order_state]
                  && ARRAY['unknown','withheld']::kg.value_state[])
    ), 'unsupported')
$$;

-- Match a requested dimension, never treating absent data as a wildcard.
-- Only an explicitly independent claim can use this broader fallback.
CREATE FUNCTION kg.match_dimension(scope kg.label, field kg.dimension, wanted kg.label,
                                   allow_independent boolean DEFAULT false)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN field IS NULL OR wanted IS NULL THEN 'unsupported'
        WHEN EXISTS (
            SELECT FROM kg.context c JOIN kg.context_term t ON t.context_id = c.id
            WHERE c.stable_id = scope AND c.state = 'specified'
              AND t.dimension = field AND t.normalized = wanted
        ) THEN 'exact'
        WHEN allow_independent AND EXISTS (
            SELECT FROM kg.context WHERE stable_id = scope AND state = 'independent'
        ) THEN 'broader'
        ELSE 'unsupported'
    END
$$;
