-- Keep every calibration outcome, including failures. Rows recorded before
-- this revision named no custodian or result, so none of them passes.
ALTER TABLE rehearsal.calibration RENAME TO calibration_outcome;
ALTER TABLE rehearsal.calibration_outcome
    ADD COLUMN custodian name,
    ADD COLUMN producer name REFERENCES authority.principal,
    ADD COLUMN passed boolean NOT NULL DEFAULT false,
    ADD COLUMN recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
        CHECK (isfinite(recorded_at)),
    ADD COLUMN invalidated_at timestamptz CHECK (isfinite(invalidated_at)),
    DROP CONSTRAINT calibration_pkey,
    ADD PRIMARY KEY (scope_id, coverage, challenge_report),
    ADD CONSTRAINT independent_custodian
        CHECK (NOT passed OR (custodian <> producer) IS TRUE);
ALTER TABLE rehearsal.calibration_outcome ALTER COLUMN passed DROP DEFAULT;

-- The scope approver sets the error limit once per scope and coverage, before
-- the challenge. There is no default, so a missing limit refuses.
CREATE TABLE rehearsal.calibration_limit (
    scope_id text REFERENCES authority.scope,
    coverage authority.digest,
    maximum_false_acceptance numeric NOT NULL
        CHECK (maximum_false_acceptance > 0 AND maximum_false_acceptance < 1),
    minimum_confidence numeric NOT NULL
        CHECK (minimum_confidence > 0 AND minimum_confidence < 1),
    approver name NOT NULL REFERENCES authority.principal,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, coverage)
);
CREATE FUNCTION rehearsal.approve_calibration(
    scope_key text, coverage_hash text, maximum numeric, confidence numeric
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
BEGIN
    PERFORM authority.actor('approver');
    budget := authority.lock_scope(scope_key);
    PERFORM authority.check_scope(budget);
    IF session_user <> budget.approver THEN
        RAISE EXCEPTION 'wrong approver';
    END IF;
    INSERT INTO rehearsal.calibration_limit
        (scope_id, coverage, maximum_false_acceptance, minimum_confidence, approver)
    VALUES (scope_key, coverage_hash, maximum, confidence, session_user);
END
$$;

-- The existing publication gate reads this name. Only the latest outcome
-- counts, so a failure or invalidation requires a new passing evaluation.
-- The publisher compares the retained report with the limits returned here.
CREATE VIEW rehearsal.calibration AS
    SELECT scope_id, coverage, challenge_report, expires_at, custodian, producer,
           maximum_false_acceptance, minimum_confidence
    FROM (
        SELECT DISTINCT ON (scope_id, coverage) *
        FROM rehearsal.calibration_outcome
        ORDER BY scope_id, coverage, recorded_at DESC, passed
    ) latest JOIN rehearsal.calibration_limit l USING (scope_id, coverage)
    WHERE l.approved_at < latest.recorded_at AND passed AND invalidated_at IS NULL AND NOT EXISTS (
        SELECT FROM authority.principal p
        WHERE p.login = latest.custodian AND p.duty IN ('producer', 'reviewer')
    );
REVOKE ALL ON rehearsal.calibration, rehearsal.calibration_limit FROM PUBLIC;
REVOKE ALL ON FUNCTION rehearsal.approve_calibration FROM PUBLIC;
