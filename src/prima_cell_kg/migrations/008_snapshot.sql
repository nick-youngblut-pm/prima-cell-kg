-- A reservation is never a publication. The working builder cannot promote it.
CREATE TABLE kg.release (
    release_id kg.label PRIMARY KEY,
    status text NOT NULL DEFAULT 'unpublished' CHECK (status = 'unpublished'),
    source_cutoff bigint NOT NULL CHECK (source_cutoff >= 0),
    working_revision kg.label NOT NULL,
    scoring_version kg.label NOT NULL,
    frozen_at timestamptz NOT NULL DEFAULT transaction_timestamp()
);

CREATE TABLE kg.snapshot (
    snapshot_id kg.label PRIMARY KEY,
    release_id kg.label NOT NULL UNIQUE REFERENCES kg.release,
    policy_sha256 public.rights_digest NOT NULL,
    audience kg.label NOT NULL,
    purpose text NOT NULL DEFAULT 'exploration' CHECK (purpose = 'exploration'),
    access_tier text NOT NULL DEFAULT 'public_sources' CHECK (access_tier = 'public_sources'),
    membership_sha256 public.rights_digest NOT NULL,
    member_count bigint NOT NULL CHECK (member_count >= 0),
    origin_count bigint NOT NULL CHECK (origin_count >= 0),
    reporting_count bigint NOT NULL CHECK (reporting_count >= 0),
    publication_count bigint NOT NULL CHECK (publication_count >= 0)
);

-- Reference this composite key from every snapshot-specific evidence input.
CREATE TABLE kg.snapshot_membership (
    snapshot_id kg.label REFERENCES kg.snapshot,
    evidence_id public.rights_digest REFERENCES kg.evidence (stable_id),
    rules_sha256 public.rights_digest NOT NULL,
    PRIMARY KEY (snapshot_id, evidence_id)
);
CREATE INDEX member_snapshots ON kg.snapshot_membership (evidence_id);

-- Exact rights history for each source and inherited dependency, including
-- publication-only coverage. The linked artifact pins its dataset or run.
CREATE TABLE kg.snapshot_origin (
    snapshot_id kg.label,
    evidence_id public.rights_digest,
    artifact_id kg.label REFERENCES kg.artifact (stable_id),
    terms_version integer NOT NULL,
    decision_version integer NOT NULL,
    PRIMARY KEY (snapshot_id, evidence_id, artifact_id),
    FOREIGN KEY (snapshot_id, evidence_id) REFERENCES kg.snapshot_membership,
    FOREIGN KEY (artifact_id, terms_version, decision_version)
        REFERENCES public.license_decision
);
CREATE INDEX origin_snapshots ON kg.snapshot_origin (artifact_id, snapshot_id);

-- A reporter can be a database with no observation graph of its own.
CREATE TABLE kg.snapshot_reporting (
    snapshot_id kg.label,
    evidence_id public.rights_digest,
    artifact_id public.rights_text,
    terms_version integer NOT NULL,
    decision_version integer NOT NULL,
    PRIMARY KEY (snapshot_id, evidence_id, artifact_id),
    FOREIGN KEY (snapshot_id, evidence_id) REFERENCES kg.snapshot_membership,
    FOREIGN KEY (artifact_id, terms_version, decision_version)
        REFERENCES public.license_decision
);
CREATE INDEX reporting_snapshots ON kg.snapshot_reporting (artifact_id, snapshot_id);

-- New papers may appear after freeze. Export only the links known at freeze.
CREATE TABLE kg.snapshot_publication (
    snapshot_id kg.label REFERENCES kg.snapshot,
    experiment_id bigint,
    publication_id bigint,
    PRIMARY KEY (snapshot_id, experiment_id, publication_id),
    FOREIGN KEY (experiment_id, publication_id) REFERENCES kg.experiment_publication
);

-- Validate once at commit, even for an empty set. Ordered fixed-width version
-- digests need no delimiter. Compare with admitted history, never raw evidence.
CREATE FUNCTION kg.check_snapshot() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
DECLARE
    cutoff bigint;
BEGIN
    SELECT source_cutoff INTO STRICT cutoff FROM kg.release WHERE release_id = NEW.release_id;
    IF NEW.member_count <> (
        SELECT count(*) FROM kg.snapshot_membership WHERE snapshot_id = NEW.snapshot_id
    ) OR NEW.membership_sha256 <> (
        SELECT encode(sha256(convert_to(coalesce(
            string_agg(evidence_id, '' ORDER BY evidence_id COLLATE "C"), ''), 'UTF8')), 'hex')
        FROM kg.snapshot_membership WHERE snapshot_id = NEW.snapshot_id
    ) OR NEW.origin_count <> (
        SELECT count(*) FROM kg.snapshot_origin WHERE snapshot_id = NEW.snapshot_id
    ) OR NEW.reporting_count <> (
        SELECT count(*) FROM kg.snapshot_reporting WHERE snapshot_id = NEW.snapshot_id
    ) OR NEW.publication_count <> (
        SELECT count(*) FROM kg.snapshot_publication WHERE snapshot_id = NEW.snapshot_id
    ) OR EXISTS (
        SELECT FROM kg.snapshot_membership m
        LEFT JOIN kg.admitted_at(cutoff) e ON e.stable_id = m.evidence_id
        LEFT JOIN kg.admission_change c ON c.version_sha256 = m.evidence_id
        LEFT JOIN kg.admission_batch b ON b.id = c.batch_id
        LEFT JOIN kg.artifact a ON a.id = e.artifact_id
        LEFT JOIN kg.snapshot_origin o ON o.snapshot_id = m.snapshot_id
            AND o.evidence_id = m.evidence_id AND o.artifact_id = a.stable_id
        LEFT JOIN kg.snapshot_reporting r ON r.snapshot_id = m.snapshot_id
            AND r.evidence_id = m.evidence_id AND r.artifact_id = e.reporting_id
        WHERE m.snapshot_id = NEW.snapshot_id AND (o.artifact_id IS NULL OR r.artifact_id IS NULL
            OR b.rules_sha256 IS DISTINCT FROM m.rules_sha256 OR b.audience IS DISTINCT FROM NEW.audience)
    ) THEN
        RAISE EXCEPTION 'Invalid frozen membership or origins' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER complete_snapshot AFTER INSERT ON kg.snapshot
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_snapshot();

-- Committed sets are already full. Check additions once per statement,
-- even if the caller switches the deferred header check to immediate.
CREATE FUNCTION kg.check_snapshot_size() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
BEGIN
    IF EXISTS (
        SELECT FROM (SELECT DISTINCT snapshot_id FROM added) a
        LEFT JOIN kg.snapshot s USING (snapshot_id)
        WHERE s.snapshot_id IS NULL OR
            s.member_count < (SELECT count(*) FROM kg.snapshot_membership m
                              WHERE m.snapshot_id = a.snapshot_id) OR
            s.origin_count < (SELECT count(*) FROM kg.snapshot_origin o
                              WHERE o.snapshot_id = a.snapshot_id) OR
            s.reporting_count < (SELECT count(*) FROM kg.snapshot_reporting r
                                 WHERE r.snapshot_id = a.snapshot_id) OR
            s.publication_count < (SELECT count(*) FROM kg.snapshot_publication p
                                   WHERE p.snapshot_id = a.snapshot_id)
    ) THEN
        RAISE EXCEPTION 'Snapshot is sealed' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER freeze_members AFTER INSERT ON kg.snapshot_membership
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION kg.check_snapshot_size();
CREATE TRIGGER freeze_origins AFTER INSERT ON kg.snapshot_origin
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION kg.check_snapshot_size();

CREATE TRIGGER freeze_reporting AFTER INSERT ON kg.snapshot_reporting
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION kg.check_snapshot_size();
CREATE TRIGGER freeze_publications AFTER INSERT ON kg.snapshot_publication
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION kg.check_snapshot_size();
CREATE TRIGGER reporting_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot_reporting
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER publication_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot_publication
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER release_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.release
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER snapshot_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER member_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot_membership
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER origin_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot_origin
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

-- Give only the designated publisher EXECUTE. A fresh READ COMMITTED
-- recheck must see changes that committed while acquiring these locks.
CREATE FUNCTION kg.lock_snapshot_inputs() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    LOCK TABLE kg.admission_batch, kg.admission_change,
        public.terms_observation, public.license_decision,
        kg.experiment_publication, kg.artifact_exclusion, kg.artifact_supersession,
        kg.artifact_experiment IN SHARE MODE;
END;
$$;
REVOKE ALL ON FUNCTION kg.lock_snapshot_inputs() FROM PUBLIC;

-- Restricted bookkeeping only. No reader grants, published names or pointer.
CREATE SCHEMA snapshot_catalog;
REVOKE ALL ON SCHEMA snapshot_catalog FROM PUBLIC;
CREATE TABLE snapshot_catalog.manifest (
    snapshot_id kg.label PRIMARY KEY REFERENCES kg.snapshot,
    manifest_ref kg.label NOT NULL UNIQUE,
    manifest_sha256 public.rights_digest NOT NULL,
    logical_sha256 public.rights_digest NOT NULL
);
CREATE TRIGGER manifest_history BEFORE UPDATE OR DELETE OR TRUNCATE ON snapshot_catalog.manifest
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

CREATE TABLE snapshot_catalog.generation (
    snapshot_id kg.label REFERENCES snapshot_catalog.manifest,
    generation bigint GENERATED ALWAYS AS IDENTITY,
    instance_name kg.label NOT NULL,
    database_name kg.label NOT NULL,
    schema_name kg.label,
    isolation text NOT NULL CHECK (isolation IN ('separate_database','separate_schema','filtered_view')),
    workload_identity kg.label NOT NULL,
    reader_role kg.label NOT NULL,
    serving_revision kg.label NOT NULL,
    status text NOT NULL DEFAULT 'building' CHECK (status IN ('building','ready','failed','retired')),
    verified_at timestamptz CHECK (isfinite(verified_at)),
    PRIMARY KEY (snapshot_id, generation),
    CHECK (isolation <> 'separate_schema' OR schema_name IS NOT NULL),
    CHECK ((status IN ('ready','retired')) = (verified_at IS NOT NULL))
);
CREATE UNIQUE INDEX one_ready_generation ON snapshot_catalog.generation (snapshot_id)
    WHERE status = 'ready';

CREATE FUNCTION snapshot_catalog.check_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.status = 'building' THEN RETURN NEW; END IF;
    ELSIF (to_jsonb(NEW) - 'status' - 'verified_at') = (to_jsonb(OLD) - 'status' - 'verified_at') THEN
        IF OLD.status = 'building' AND NEW.status IN ('ready','failed')
            AND (NEW.verified_at IS NULL OR NEW.verified_at <= clock_timestamp()) THEN
            RETURN NEW;
        ELSIF OLD.status = 'ready' AND NEW.status = 'ready'
            AND NEW.verified_at > OLD.verified_at AND NEW.verified_at <= clock_timestamp() THEN
            RETURN NEW;
        ELSIF OLD.status = 'ready' AND NEW.status = 'retired'
            AND NEW.verified_at = OLD.verified_at THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'Invalid serving generation transition' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER generation_transition BEFORE INSERT OR UPDATE ON snapshot_catalog.generation
    FOR EACH ROW EXECUTE FUNCTION snapshot_catalog.check_transition();
CREATE TRIGGER generation_history BEFORE DELETE OR TRUNCATE ON snapshot_catalog.generation
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

-- Readiness describes a serving copy only. Authorization and publication
-- are independent prerequisites outside this inventory.
CREATE VIEW snapshot_catalog.ready_generation WITH (security_invoker = true) AS
    SELECT g.*, m.manifest_ref, m.manifest_sha256, m.logical_sha256,
           s.release_id, s.policy_sha256, s.purpose, s.access_tier, s.audience
    FROM snapshot_catalog.generation g
    JOIN snapshot_catalog.manifest m USING (snapshot_id)
    JOIN kg.snapshot s USING (snapshot_id)
    WHERE g.status = 'ready';
REVOKE ALL ON ALL TABLES IN SCHEMA snapshot_catalog FROM PUBLIC;
