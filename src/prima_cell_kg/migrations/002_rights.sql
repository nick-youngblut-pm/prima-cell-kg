-- Apply once in a trusted schema, in one transaction.
CREATE DOMAIN rights_text AS text CHECK (VALUE ~ '[^[:space:]]');
CREATE DOMAIN rights_digest AS text CHECK (VALUE ~ '^[0-9a-f]{64}$');
CREATE DOMAIN rights_url AS text CHECK (
    VALUE ~ '^https://[a-zA-Z0-9][a-zA-Z0-9.-]*(/[^[:space:]]*)?$'
);
CREATE FUNCTION valid_rights_list(items text[]) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT cardinality(items) = 0 OR (
        array_ndims(items) = 1 AND array_lower(items, 1) = 1
        AND NOT EXISTS (
            SELECT FROM unnest(items) AS entry(item)
            WHERE item IS NULL OR item !~ '[^[:space:]]'
        )
    )
$$;
CREATE DOMAIN rights_list AS text[] CHECK (valid_rights_list(VALUE));

CREATE TABLE source_release (
    artifact_id rights_text PRIMARY KEY,
    resource rights_text NOT NULL,
    release_version rights_text NOT NULL,
    file_sha256 rights_digest NOT NULL,
    file_url rights_url NOT NULL,
    file_retrieved_at timestamptz NOT NULL CHECK (isfinite(file_retrieved_at)),
    partition_name text NOT NULL CHECK (partition_name IN ('public', 'proprietary')),
    upstream_ids rights_list NOT NULL,
    lineage_complete boolean NOT NULL DEFAULT false,
    UNIQUE (resource, release_version, file_sha256)
);
CREATE INDEX source_release_upstream ON source_release USING gin (upstream_ids);

-- Immutable parent sets, inserted parents first. No concurrent insert can
-- reference a parent it cannot see, and no existing edge can be reversed.
CREATE FUNCTION check_rights_parents() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog AS $$
DECLARE
    invalid_parent boolean;
BEGIN
    -- Resolve parents in the target schema even when the writer stages
    -- another source_release table earlier on its search path.
    EXECUTE format(
        'SELECT EXISTS (
            SELECT FROM unnest($1) AS parent(id)
            WHERE id = $2 OR NOT EXISTS (
                SELECT FROM %I.source_release WHERE artifact_id = parent.id
            )
        )', TG_TABLE_SCHEMA
    ) INTO invalid_parent USING NEW.upstream_ids, NEW.artifact_id;
    IF invalid_parent THEN
        RAISE EXCEPTION 'Missing or cyclic rights dependency' USING ERRCODE = '23503';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER check_rights_parents BEFORE INSERT ON source_release
    FOR EACH ROW EXECUTE FUNCTION check_rights_parents();

-- A new observation invalidates previous decisions even before a new
-- evaluation exists. Contiguous revisions prevent forks and late backfill.
CREATE TABLE terms_observation (
    artifact_id text NOT NULL REFERENCES source_release,
    terms_version integer NOT NULL CHECK (terms_version > 0),
    previous_version integer GENERATED ALWAYS AS (nullif(terms_version - 1, 0)) STORED,
    terms_sha256 rights_digest NOT NULL,
    terms_url rights_url NOT NULL,
    terms_retrieved_at timestamptz NOT NULL CHECK (isfinite(terms_retrieved_at)),
    PRIMARY KEY (artifact_id, terms_version),
    FOREIGN KEY (artifact_id, previous_version) REFERENCES terms_observation
);

CREATE TABLE license_decision (
    artifact_id text NOT NULL,
    terms_version integer NOT NULL,
    decision_version integer NOT NULL CHECK (decision_version > 0),
    previous_version integer GENERATED ALWAYS AS (nullif(decision_version - 1, 0)) STORED,
    evaluator rights_text NOT NULL,
    status text NOT NULL CHECK (status IN ('approved', 'denied', 'unresolved', 'suspended')),
    audience rights_text NOT NULL,
    effective_at timestamptz NOT NULL CHECK (isfinite(effective_at)),
    expires_at timestamptz CHECK (isfinite(expires_at) AND expires_at > effective_at),
    cost text NOT NULL CHECK (cost IN ('free', 'paid', 'unknown')),
    entitlement rights_text,
    entitlement_expires_at timestamptz CHECK (isfinite(entitlement_expires_at)),
    permissions rights_list NOT NULL CHECK (permissions <@ ARRAY[
        'commercial', 'storage', 'retention', 'adaptation', 'model_use', 'model_transfer', 'export'
    ]),
    providers rights_list NOT NULL,
    notices rights_list NOT NULL,
    required_controls rights_list NOT NULL,
    PRIMARY KEY (artifact_id, terms_version, decision_version),
    FOREIGN KEY (artifact_id, terms_version) REFERENCES terms_observation,
    FOREIGN KEY (artifact_id, terms_version, previous_version) REFERENCES license_decision,
    CHECK (cost <> 'free' OR (entitlement IS NULL AND entitlement_expires_at IS NULL))
);

CREATE FUNCTION protect_rights_history() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Rights history is append-only' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER protect_sources BEFORE UPDATE OR DELETE OR TRUNCATE ON source_release
    FOR EACH STATEMENT EXECUTE FUNCTION protect_rights_history();
CREATE TRIGGER protect_terms BEFORE UPDATE OR DELETE OR TRUNCATE ON terms_observation
    FOR EACH STATEMENT EXECUTE FUNCTION protect_rights_history();
CREATE TRIGGER protect_decisions BEFORE UPDATE OR DELETE OR TRUNCATE ON license_decision
    FOR EACH STATEMENT EXECUTE FUNCTION protect_rights_history();
