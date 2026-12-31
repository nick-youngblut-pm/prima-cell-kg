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
