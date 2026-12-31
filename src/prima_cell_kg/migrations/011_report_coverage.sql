-- Bind a report to the technical record it was measured under. Both describe
-- the same biological scope. NULL means the report cites no technical record.
ALTER TABLE kg.evidence ADD COLUMN technical_id bigint REFERENCES kg.technical_context;

CREATE FUNCTION kg.check_technical() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = off AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM kg.assertion a JOIN kg.context c ON c.stable_id = a.scope_id
        JOIN kg.technical_context t ON t.context_id = c.id
        WHERE a.id = NEW.assertion_id AND t.id = NEW.technical_id
    ) THEN
        RAISE EXCEPTION 'Technical record outside the claim scope' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER evidence_technical BEFORE INSERT ON kg.evidence
    FOR EACH ROW WHEN (NEW.technical_id IS NOT NULL) EXECUTE FUNCTION kg.check_technical();

-- Owner-only audit of the reports each freeze left out, by claim. A released
-- count would reveal a hidden source. Never grant a service SELECT here.
CREATE TABLE kg.snapshot_exclusion (
    snapshot_id kg.label REFERENCES kg.snapshot,
    assertion_id bigint REFERENCES kg.assertion,
    report_count bigint NOT NULL CHECK (report_count > 0),
    PRIMARY KEY (snapshot_id, assertion_id)
);
CREATE TRIGGER exclusion_history BEFORE UPDATE OR DELETE OR TRUNCATE ON kg.snapshot_exclusion
    FOR EACH STATEMENT EXECUTE FUNCTION kg.protect_lineage();

-- No other relation can reproduce the count later, so accept rows only from
-- the transaction that froze the snapshot.
CREATE FUNCTION kg.check_exclusion() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp SET row_security = off AS $$
BEGIN
    IF NOT EXISTS (
        SELECT FROM kg.snapshot s JOIN kg.release r USING (release_id)
        WHERE s.snapshot_id = NEW.snapshot_id AND r.frozen_at = transaction_timestamp()
    ) THEN
        RAISE EXCEPTION 'Snapshot is sealed' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER seal_exclusions BEFORE INSERT ON kg.snapshot_exclusion
    FOR EACH ROW EXECUTE FUNCTION kg.check_exclusion();

-- Each withheld report could add between zero and one independent estimate.
-- Report that range beside the counts and never in eligible or voting.
CREATE OR REPLACE VIEW kg.consensus_fraction WITH (security_invoker = true) AS
SELECT c.*, a.scope_id, s.state AS scope_state, a.predicate,
       -- This scoring version has no reviewed source capability declarations.
       -- Never infer reporting completeness from the recorded outcomes.
       'unknown'::text AS captures_opposition,
       'unknown'::text AS captures_qualified_null,
       support::numeric / nullif(voting, 0) AS support_fraction,
       opposition::numeric / nullif(voting, 0) AS opposition_fraction,
       qualified_null::numeric / nullif(voting, 0) AS qualified_null_fraction,
       unresolved::numeric / nullif(voting, 0) AS unresolved_fraction,
       0::bigint AS sensitivity_low,
       unknown_origin + overlapping AS sensitivity_high
FROM kg.consensus c
JOIN kg.assertion a ON a.stable_id = c.assertion_id
JOIN kg.context s ON s.stable_id = a.scope_id;
