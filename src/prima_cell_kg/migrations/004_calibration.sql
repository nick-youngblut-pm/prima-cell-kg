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

-- The existing publication gate reads this name. Only the latest outcome
-- counts, so a failure or invalidation requires a new passing evaluation.
CREATE VIEW rehearsal.calibration AS
    SELECT scope_id, coverage, challenge_report, expires_at, custodian, producer
    FROM (
        SELECT DISTINCT ON (scope_id, coverage) *
        FROM rehearsal.calibration_outcome
        ORDER BY scope_id, coverage, recorded_at DESC, passed
    ) latest
    WHERE passed AND invalidated_at IS NULL AND NOT EXISTS (
        SELECT FROM authority.principal p
        WHERE p.login = latest.custodian AND p.duty IN ('producer', 'reviewer')
    );
REVOKE ALL ON rehearsal.calibration FROM PUBLIC;
