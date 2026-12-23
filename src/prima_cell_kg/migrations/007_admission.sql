-- Install on the working track. Admission also requires the protected track at runtime.
-- Only a dedicated trusted admission service gets EXECUTE on this function.
-- Holding the protected ledgers stable does not require granting it UPDATE.
CREATE FUNCTION kg.lock_admission() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    LOCK TABLE kg.admission_batch IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE authority.principal, authority.scope, authority.route, authority.verdict,
        public.terms_observation, public.license_decision,
        kg.experiment_publication, kg.artifact_exclusion, kg.artifact_supersession IN SHARE MODE;
END;
$$;
REVOKE ALL ON FUNCTION kg.lock_admission() FROM PUBLIC;

-- The writer takes the lock before allocating an ID. A committed cutoff cannot
-- acquire earlier rows later, even after an aborted merge leaves sequence gaps.
CREATE TABLE kg.admission_batch (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_sha256 public.rights_digest NOT NULL UNIQUE,
    staged_sha256 public.rights_digest NOT NULL,
    adapter_sha256 public.rights_digest NOT NULL,
    mapping_sha256 public.rights_digest NOT NULL,
    diff_sha256 public.rights_digest NOT NULL,
    code_review_sha256 public.rights_digest NOT NULL,
    evidence_review_sha256 public.rights_digest NOT NULL,
    policy_sha256 public.rights_digest NOT NULL,
    rules_sha256 public.rights_digest NOT NULL,
    scope_id kg.label NOT NULL,
    run_id kg.label NOT NULL,
    audience kg.label NOT NULL,
    artifact_id bigint NOT NULL REFERENCES kg.artifact,
    reporting_id kg.label NOT NULL REFERENCES public.source_release (artifact_id),
    resource kg.label NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (id, resource, artifact_id, reporting_id)
);

-- Exactly one initial version and at most one successor per source record.
-- Withdrawals are tombstones, never evidence. Retain the old assertion so
-- the snapshot builder can invalidate it even on a change of proposition.
ALTER TABLE kg.evidence ADD UNIQUE (stable_id, assertion_id, artifact_id, locator, reporting_id);
CREATE TABLE kg.admission_change (
    version_sha256 public.rights_digest PRIMARY KEY,
    content_sha256 public.rights_digest NOT NULL,
    resource kg.label NOT NULL,
    record_id kg.label NOT NULL,
    batch_id bigint NOT NULL,
    artifact_id bigint NOT NULL,
    reporting_id kg.label NOT NULL,
    assertion_id bigint NOT NULL REFERENCES kg.assertion,
    locator kg.label NOT NULL,
    previous_sha256 public.rights_digest,
    evidence_id kg.label,
    coverage text NOT NULL CHECK (coverage IN ('batch', 'sample', 'individual')),
    CHECK (evidence_id = version_sha256),
    CHECK (evidence_id IS NOT NULL OR previous_sha256 IS NOT NULL),
    UNIQUE (resource, record_id, batch_id),
    UNIQUE (resource, record_id, version_sha256),
    UNIQUE NULLS NOT DISTINCT (resource, record_id, previous_sha256),
    FOREIGN KEY (batch_id, resource, artifact_id, reporting_id)
        REFERENCES kg.admission_batch (id, resource, artifact_id, reporting_id),
    FOREIGN KEY (resource, record_id, previous_sha256)
        REFERENCES kg.admission_change (resource, record_id, version_sha256),
    FOREIGN KEY (evidence_id, assertion_id, artifact_id, locator, reporting_id)
        REFERENCES kg.evidence (stable_id, assertion_id, artifact_id, locator, reporting_id)
);
CREATE UNIQUE INDEX batch_observation ON kg.admission_change
    (batch_id, assertion_id, artifact_id, locator, reporting_id) WHERE evidence_id IS NOT NULL;
CREATE INDEX change_batch ON kg.admission_change (batch_id, assertion_id);
CREATE INDEX change_predecessor ON kg.admission_change (previous_sha256);

CREATE INDEX change_observation ON kg.admission_change (artifact_id, assertion_id, locator);

-- A relocated correction or withdrawal has one registered source record.
-- Authorize each predecessor separately, including later versions of that
-- record. The registration cannot silently move to a different record.
CREATE TABLE kg.replacement_record (
    assertion_id bigint NOT NULL,
    artifact_id bigint NOT NULL,
    locator kg.label NOT NULL,
    reporting_id kg.label NOT NULL,
    resource kg.label NOT NULL,
    record_id kg.label NOT NULL,
    PRIMARY KEY (assertion_id, artifact_id, locator, reporting_id),
    UNIQUE (assertion_id, artifact_id, locator, reporting_id, resource, record_id),
    FOREIGN KEY (assertion_id, artifact_id, locator, reporting_id)
        REFERENCES kg.assertion_artifact (assertion_id, artifact_id, locator, reporting_id)
);
CREATE TABLE kg.replacement_target (
    assertion_id bigint NOT NULL,
    artifact_id bigint NOT NULL,
    locator kg.label NOT NULL,
    reporting_id kg.label NOT NULL,
    resource kg.label NOT NULL,
    record_id kg.label NOT NULL,
    previous_sha256 public.rights_digest NOT NULL,
    PRIMARY KEY (assertion_id, artifact_id, locator, reporting_id, previous_sha256),
    FOREIGN KEY (assertion_id, artifact_id, locator, reporting_id, resource, record_id)
        REFERENCES kg.replacement_record (assertion_id, artifact_id, locator, reporting_id, resource, record_id),
    FOREIGN KEY (resource, record_id, previous_sha256)
        REFERENCES kg.admission_change (resource, record_id, version_sha256)
);
CREATE TRIGGER replacement_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.replacement_record
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER target_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.replacement_target
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

-- Admission serializes writers before ID allocation. Check the final state,
-- so correction keeps the same locator while the predecessor becomes history.
CREATE FUNCTION kg.check_admission_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = off AS $$
BEGIN
    IF NEW.previous_sha256 IS NOT NULL AND NOT EXISTS (
        SELECT FROM kg.admission_change p
        WHERE p.version_sha256 = NEW.previous_sha256 AND p.batch_id < NEW.batch_id
    ) THEN
        RAISE EXCEPTION 'Invalid admission chronology' USING ERRCODE = '23514';
    END IF;
    IF NEW.evidence_id IS NOT NULL AND EXISTS (
        SELECT FROM kg.admission_change other
        WHERE other.artifact_id = NEW.artifact_id AND other.assertion_id = NEW.assertion_id
          AND other.locator = NEW.locator AND other.evidence_id IS NOT NULL
          AND other.resource = NEW.resource AND other.record_id <> NEW.record_id
          AND NOT EXISTS (
              SELECT FROM kg.admission_change successor
              WHERE successor.previous_sha256 = other.version_sha256
          )
    ) THEN
        RAISE EXCEPTION 'Observation already active' USING ERRCODE = '23505';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER check_admission_change AFTER INSERT ON kg.admission_change
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_admission_change();

CREATE FUNCTION kg.admitted_at(cutoff bigint) RETURNS SETOF kg.evidence
LANGUAGE sql STABLE SECURITY INVOKER SET row_security = off AS $$
    SELECT e.* FROM kg.admission_change c
    JOIN kg.evidence e ON e.stable_id = c.evidence_id
    WHERE c.batch_id <= cutoff AND NOT EXISTS (
        SELECT FROM kg.admission_change next
        WHERE next.previous_sha256 = c.version_sha256 AND next.batch_id <= cutoff
    )
$$;

CREATE VIEW kg.changed_assertion WITH (security_invoker = true) AS
    SELECT batch_id, assertion_id FROM kg.admission_change
    UNION
    SELECT c.batch_id, p.assertion_id
    FROM kg.admission_change c JOIN kg.admission_change p
        ON p.version_sha256 = c.previous_sha256;

-- Never retain payloads, database diagnostics or free text from failed inputs.
CREATE TABLE kg.admission_rejection (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    staged_sha256 public.rights_digest NOT NULL,
    stage text NOT NULL DEFAULT 'admission' CHECK (stage IN ('projection', 'admission')),
    review_sha256 public.rights_digest,
    CHECK ((stage = 'projection') = (review_sha256 IS NULL)),
    reason text NOT NULL CHECK (reason IN ('invalid','ineligible','integrity')),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TRIGGER batch_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.admission_batch
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER change_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.admission_change
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER rejection_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.admission_rejection
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
