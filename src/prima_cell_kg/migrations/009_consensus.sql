-- Only the restricted working builder writes here. An assertion already
-- identifies the exact scope. Keep stable keys through export and replay.
CREATE TABLE kg.consensus (
    snapshot_id kg.label REFERENCES kg.snapshot,
    assertion_id kg.label REFERENCES kg.assertion (stable_id),
    scoring_version kg.label CHECK (scoring_version = 'descriptive-v1'),
    input_sha256 public.rights_digest NOT NULL,
    input_count bigint NOT NULL CHECK (input_count > 0),
    support bigint NOT NULL CHECK (support >= 0),
    opposition bigint NOT NULL CHECK (opposition >= 0),
    qualified_null bigint NOT NULL CHECK (qualified_null >= 0),
    unresolved bigint NOT NULL CHECK (unresolved >= 0),
    inconclusive bigint NOT NULL CHECK (inconclusive >= 0),
    unknown_origin bigint NOT NULL CHECK (unknown_origin >= 0),
    overlapping bigint NOT NULL CHECK (overlapping >= 0),
    excluded bigint NOT NULL CHECK (excluded >= 0),
    PRIMARY KEY (snapshot_id, assertion_id, scoring_version),
    CHECK (support + opposition + qualified_null + unresolved + inconclusive
           + unknown_origin + overlapping + excluded <= input_count),
    eligible bigint GENERATED ALWAYS AS
        (support + opposition + qualified_null + unresolved + inconclusive) STORED,
    informative bigint GENERATED ALWAYS AS (support + opposition + qualified_null) STORED,
    voting bigint GENERATED ALWAYS AS (support + opposition + qualified_null + unresolved) STORED,
    status text GENERATED ALWAYS AS ('descriptive'::text) STORED,
    replication text GENERATED ALWAYS AS
        (CASE WHEN support + opposition + qualified_null < 2 THEN 'unassessed'
              ELSE 'multiple_estimates' END) STORED
);

-- Counts and denominator are authoritative. Fractions are undefined at zero.
CREATE VIEW kg.consensus_fraction WITH (security_invoker = true) AS
SELECT c.*, a.scope_id, s.state AS scope_state, a.predicate,
       -- This scoring version has no reviewed source capability declarations.
       -- Never infer reporting completeness from the recorded outcomes.
       'unknown'::text AS captures_opposition,
       'unknown'::text AS captures_qualified_null,
       support::numeric / nullif(voting, 0) AS support_fraction,
       opposition::numeric / nullif(voting, 0) AS opposition_fraction,
       qualified_null::numeric / nullif(voting, 0) AS qualified_null_fraction,
       unresolved::numeric / nullif(voting, 0) AS unresolved_fraction
FROM kg.consensus c
JOIN kg.assertion a ON a.stable_id = c.assertion_id
JOIN kg.context s ON s.stable_id = a.scope_id;

-- Each report has a query-relative stance and its group's outcome. Reports
-- outside resolved groups have coverage or comparison roles only. Method, uncertainty
-- and provenance stay on the referenced report, never averaged across fits.
CREATE TABLE kg.consensus_input (
    snapshot_id kg.label,
    assertion_id kg.label,
    scoring_version kg.label,
    evidence_id public.rights_digest,
    group_id public.rights_digest,
    stance text CHECK (stance IN ('support','opposition','qualified_null','inconclusive')),
    outcome text NOT NULL CHECK (outcome IN
        ('support','opposition','qualified_null','unresolved','inconclusive',
         'unknown_origin','overlapping','excluded','comparison_only')),
    PRIMARY KEY (snapshot_id, assertion_id, scoring_version, evidence_id),
    FOREIGN KEY (snapshot_id, assertion_id, scoring_version) REFERENCES kg.consensus,
    FOREIGN KEY (snapshot_id, evidence_id) REFERENCES kg.snapshot_membership,
    CHECK ((group_id IS NULL) = (outcome IN
        ('unknown_origin','overlapping','excluded','comparison_only'))),
    CHECK ((stance IS NULL) = (group_id IS NULL)),
    CHECK (stance IS NULL OR stance IN ('inconclusive', outcome) OR outcome = 'unresolved')
);
CREATE INDEX consensus_by_member ON kg.consensus_input (snapshot_id, evidence_id);

CREATE TRIGGER consensus_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.consensus
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();
CREATE TRIGGER consensus_input_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.consensus_input
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

-- Check a complete header once at commit, including the version pinned at
-- freeze. Verify exact group assignments and input digests again at export.
CREATE FUNCTION kg.check_consensus() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM kg.snapshot s JOIN kg.release r USING (release_id)
        JOIN kg.snapshot_membership m USING (snapshot_id)
        JOIN kg.evidence e ON e.stable_id = m.evidence_id
        JOIN kg.assertion a ON a.id = e.assertion_id
        WHERE s.snapshot_id = NEW.snapshot_id AND r.scoring_version = NEW.scoring_version
              AND a.stable_id = NEW.assertion_id
    ) OR NOT EXISTS (
        SELECT FROM kg.consensus_input i
        WHERE i.snapshot_id = NEW.snapshot_id AND i.assertion_id = NEW.assertion_id
              AND i.scoring_version = NEW.scoring_version
        HAVING count(*) = NEW.input_count
           AND count(DISTINCT group_id) = NEW.eligible
           AND count(DISTINCT group_id) FILTER (WHERE outcome = 'support') = NEW.support
           AND count(DISTINCT group_id) FILTER (WHERE outcome = 'opposition') = NEW.opposition
           AND count(DISTINCT group_id) FILTER (WHERE outcome = 'qualified_null') = NEW.qualified_null
           AND count(DISTINCT group_id) FILTER (WHERE outcome = 'unresolved') = NEW.unresolved
           AND count(DISTINCT group_id) FILTER (WHERE outcome = 'inconclusive') = NEW.inconclusive
           AND count(*) FILTER (WHERE outcome = 'unknown_origin') = NEW.unknown_origin
           AND count(*) FILTER (WHERE outcome = 'overlapping') = NEW.overlapping
           AND count(*) FILTER (WHERE outcome = 'excluded') = NEW.excluded
    ) OR EXISTS (
        -- Every row must agree with the group's informative stances.
        SELECT FROM kg.consensus_input i
        WHERE i.snapshot_id = NEW.snapshot_id AND i.assertion_id = NEW.assertion_id
              AND i.scoring_version = NEW.scoring_version AND i.group_id IS NOT NULL
        GROUP BY i.group_id
        HAVING count(DISTINCT outcome) <> 1
            OR min(outcome) <> CASE count(DISTINCT nullif(stance, 'inconclusive'))
                WHEN 0 THEN 'inconclusive'
                WHEN 1 THEN min(nullif(stance, 'inconclusive'))
                ELSE 'unresolved'
            END
    ) THEN
        RAISE EXCEPTION 'Invalid consensus population or counts' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER complete_consensus AFTER INSERT ON kg.consensus
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_consensus();

-- Committed headers have no room left for additional inputs.
CREATE FUNCTION kg.check_consensus_size() RETURNS trigger LANGUAGE plpgsql
SET search_path = pg_catalog SET row_security = off AS $$
BEGIN
    IF EXISTS (
        SELECT FROM (SELECT DISTINCT snapshot_id, assertion_id, scoring_version FROM added) a
        LEFT JOIN kg.consensus c USING (snapshot_id, assertion_id, scoring_version)
        WHERE c.input_count IS NULL OR c.input_count < (
            SELECT count(*) FROM kg.consensus_input i
            WHERE i.snapshot_id = a.snapshot_id AND i.assertion_id = a.assertion_id
                  AND i.scoring_version = a.scoring_version
        )
    ) THEN
        RAISE EXCEPTION 'Consensus is sealed' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER seal_consensus AFTER INSERT ON kg.consensus_input
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION kg.check_consensus_size();
