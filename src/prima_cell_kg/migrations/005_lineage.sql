-- The working graph uses the rights ledger installed in public.
CREATE TABLE kg.study (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    accession kg.label UNIQUE NOT NULL
);

CREATE TABLE kg.sample (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    study_id bigint NOT NULL REFERENCES kg.study,
    accession kg.label NOT NULL,
    UNIQUE (study_id, accession),
    UNIQUE (id, study_id)
);

CREATE TABLE kg.publication (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    identifier kg.label UNIQUE NOT NULL
);

CREATE TABLE kg.experiment (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    study_id bigint NOT NULL REFERENCES kg.study,
    assay kg.label NOT NULL,
    sample_count integer NOT NULL CHECK (sample_count > 0),
    initial_publication_status text NOT NULL DEFAULT 'unknown'
        CHECK (initial_publication_status IN ('unpublished', 'unknown')),
    UNIQUE (id, study_id)
);
CREATE INDEX experiment_study ON kg.experiment (study_id);

CREATE TABLE kg.experiment_sample (
    experiment_id bigint NOT NULL,
    sample_id bigint NOT NULL,
    study_id bigint NOT NULL,
    PRIMARY KEY (experiment_id, sample_id),
    FOREIGN KEY (experiment_id, study_id) REFERENCES kg.experiment (id, study_id),
    FOREIGN KEY (sample_id, study_id) REFERENCES kg.sample (id, study_id)
);
CREATE INDEX sample_experiments ON kg.experiment_sample (sample_id, experiment_id);

CREATE TABLE kg.experiment_publication (
    experiment_id bigint NOT NULL REFERENCES kg.experiment,
    publication_id bigint NOT NULL REFERENCES kg.publication,
    recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (experiment_id, publication_id)
);
CREATE INDEX publication_experiments ON kg.experiment_publication (publication_id, experiment_id);

-- Discoveries append to the history without changing experimental identity.
CREATE VIEW kg.experiment_publication_status WITH (security_invoker = true) AS
    SELECT e.id AS experiment_id,
           CASE WHEN EXISTS (
               SELECT FROM kg.experiment_publication p WHERE p.experiment_id = e.id
           ) THEN 'linked' ELSE e.initial_publication_status END AS publication_status
    FROM kg.experiment e
    WHERE NOT row_security_active('kg.experiment_publication');

CREATE TABLE kg.dataset_version (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    accession kg.label NOT NULL,
    version kg.label NOT NULL,
    manifest_sha256 public.rights_digest NOT NULL,
    UNIQUE (accession, version)
);

CREATE TABLE kg.analysis_run (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    workflow_run kg.label NOT NULL,
    method_version kg.label NOT NULL,
    code_revision kg.label NOT NULL,
    config_sha256 public.rights_digest NOT NULL,
    container_sha256 public.rights_digest NOT NULL,
    seed bigint
);

-- The rights ledger owns the immutable version, digest and complete input list.
-- A primary dataset can contain observations from several experiments.
CREATE TABLE kg.artifact (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL REFERENCES public.source_release (artifact_id),
    dataset_version_id bigint REFERENCES kg.dataset_version,
    run_id bigint UNIQUE REFERENCES kg.analysis_run,
    experiment_count integer NOT NULL CHECK (experiment_count >= 0),
    origin_kind text NOT NULL DEFAULT 'observation',
    CHECK (CASE origin_kind
        WHEN 'observation' THEN run_id IS NULL AND dataset_version_id IS NOT NULL
            AND experiment_count > 0
        WHEN 'reference' THEN run_id IS NULL AND experiment_count = 0
        WHEN 'derived' THEN run_id IS NOT NULL AND experiment_count = 0
        ELSE false
    END)
);
CREATE INDEX dataset_artifacts ON kg.artifact (dataset_version_id);

CREATE TABLE kg.artifact_experiment (
    artifact_id bigint NOT NULL REFERENCES kg.artifact,
    experiment_id bigint NOT NULL REFERENCES kg.experiment,
    PRIMARY KEY (artifact_id, experiment_id)
);
CREATE INDEX experiment_artifacts ON kg.artifact_experiment (experiment_id, artifact_id);

-- Seal the links with their owner. Commit requires a complete observation,
-- and later transactions cannot change which samples or experiments it covers.
CREATE FUNCTION kg.check_experiment() RETURNS trigger LANGUAGE plpgsql SET row_security = off AS $$
DECLARE
    owner_id bigint;
BEGIN
    IF TG_TABLE_NAME = 'experiment' THEN
        owner_id := NEW.id;
    ELSE
        owner_id := NEW.experiment_id;
    END IF;
    IF NOT EXISTS (
        SELECT FROM kg.experiment WHERE id = owner_id
        AND sample_count = (SELECT count(*) FROM kg.experiment_sample WHERE experiment_id = owner_id)
    ) THEN
        RAISE EXCEPTION 'Incomplete or changed experiment' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER experiment_complete AFTER INSERT ON kg.experiment
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_experiment();
CREATE CONSTRAINT TRIGGER samples_complete AFTER INSERT ON kg.experiment_sample
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_experiment();

CREATE FUNCTION kg.check_origins() RETURNS trigger LANGUAGE plpgsql SET row_security = off AS $$
DECLARE
    owner_id bigint;
BEGIN
    IF TG_TABLE_NAME = 'artifact' THEN
        owner_id := NEW.id;
    ELSE
        owner_id := NEW.artifact_id;
    END IF;
    IF NOT EXISTS (
        SELECT FROM kg.artifact WHERE id = owner_id AND experiment_count = (
            SELECT count(*) FROM kg.artifact_experiment WHERE artifact_id = owner_id
        )
    ) THEN
        RAISE EXCEPTION 'Incomplete or changed origins' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER artifact_complete AFTER INSERT ON kg.artifact
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_origins();
CREATE CONSTRAINT TRIGGER origins_complete AFTER INSERT ON kg.artifact_experiment
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_origins();

CREATE TABLE kg.derivation (
    child_id bigint NOT NULL REFERENCES kg.artifact,
    parent_id bigint NOT NULL REFERENCES kg.artifact,
    PRIMARY KEY (child_id, parent_id),
    CONSTRAINT input_precedes_output CHECK (parent_id < child_id)
);
CREATE INDEX derivation_outputs ON kg.derivation (parent_id, child_id);

-- Immutable, parent-first inserts impose a topological order even under
-- concurrent writers. Never synthesize a root for an invisible input.
CREATE FUNCTION kg.materialize_inputs() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
DECLARE
    inputs text[];
BEGIN
    SELECT upstream_ids INTO inputs FROM public.source_release
    WHERE artifact_id = NEW.stable_id AND lineage_complete;
    IF inputs IS NULL OR (cardinality(inputs) = 0) <> (NEW.run_id IS NULL) THEN
        RAISE EXCEPTION 'Incomplete or inconsistent artifact lineage' USING ERRCODE = '23514';
    END IF;
    INSERT INTO kg.derivation (child_id, parent_id)
        SELECT NEW.id, a.id FROM unnest(inputs) AS i(stable_id)
        JOIN kg.artifact a USING (stable_id);
    IF (SELECT count(*) FROM kg.derivation WHERE child_id = NEW.id) <> cardinality(inputs) THEN
        RAISE EXCEPTION 'Missing input artifact' USING ERRCODE = '23503';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER materialize_inputs AFTER INSERT ON kg.artifact
    FOR EACH ROW EXECUTE FUNCTION kg.materialize_inputs();

-- A second writer cannot append an undeclared edge, even by direct SQL.
CREATE FUNCTION kg.check_input() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM kg.artifact c JOIN public.source_release s ON s.artifact_id = c.stable_id
        JOIN kg.artifact p ON p.stable_id = ANY(s.upstream_ids)
        WHERE c.id = NEW.child_id AND p.id = NEW.parent_id
    ) THEN
        RAISE EXCEPTION 'Undeclared input' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_input BEFORE INSERT ON kg.derivation
    FOR EACH ROW EXECUTE FUNCTION kg.check_input();

-- Each assertion can have many independent or overlapping reports.
CREATE TABLE kg.assertion_artifact (
    assertion_id bigint NOT NULL REFERENCES kg.assertion,
    artifact_id bigint NOT NULL REFERENCES kg.artifact,
    locator kg.label NOT NULL,
    reporting_id kg.label NOT NULL REFERENCES public.source_release (artifact_id),
    PRIMARY KEY (assertion_id, artifact_id, locator, reporting_id)
);
CREATE INDEX reporting_assertions ON kg.assertion_artifact (reporting_id, locator);
CREATE INDEX artifact_assertions ON kg.assertion_artifact (artifact_id, assertion_id);

CREATE TABLE kg.artifact_exclusion (
    policy_sha256 public.rights_digest NOT NULL,
    artifact_id bigint NOT NULL REFERENCES kg.artifact,
    reason kg.label NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (policy_sha256, artifact_id, reason)
);

CREATE TABLE kg.artifact_supersession (
    previous_id bigint PRIMARY KEY REFERENCES kg.artifact,
    replacement_id bigint NOT NULL REFERENCES kg.artifact,
    reason kg.label NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    CHECK (previous_id < replacement_id)
);
CREATE INDEX replaced_artifacts ON kg.artifact_supersession (replacement_id);

CREATE FUNCTION kg.protect_lineage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Lineage is append-only' USING ERRCODE = '23514';
END;
$$;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY[
        'study', 'sample', 'publication', 'experiment', 'experiment_sample',
        'experiment_publication', 'dataset_version', 'analysis_run', 'artifact',
        'artifact_experiment', 'derivation', 'assertion_artifact',
        'artifact_exclusion', 'artifact_supersession'
    ] LOOP
        EXECUTE format('CREATE TRIGGER protect_lineage BEFORE UPDATE OR DELETE OR TRUNCATE
            ON kg.%I FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage()', relation);
    END LOOP;
END;
$$;
