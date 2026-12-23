-- No serving grants or production pointer. Working tables are needed only
-- by the restricted Python job, never by the protected migration.
CREATE SCHEMA rehearsal;
REVOKE ALL ON SCHEMA rehearsal FROM PUBLIC;

-- The independent administrator imports only verified, passing evidence.
-- Keep the original reports outside the database, keyed by their digests.
CREATE TABLE rehearsal.publisher (
    login name PRIMARY KEY,
    role_id oid NOT NULL UNIQUE
);
CREATE TABLE rehearsal.validation (
    request authority.digest PRIMARY KEY,
    release_id text NOT NULL,
    snapshot_id text NOT NULL,
    manifest authority.digest NOT NULL,
    expected_generation bigint NOT NULL CHECK (expected_generation >= 0),
    rollback boolean NOT NULL,
    automatic boolean NOT NULL,
    report authority.digest NOT NULL,
    previous_profile authority.digest,
    candidate_profile authority.digest NOT NULL,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    CHECK ((expected_generation = 0) = (previous_profile IS NULL))
);
CREATE TABLE rehearsal.requirement (
    request authority.digest REFERENCES rehearsal.validation,
    scope_id text REFERENCES authority.scope,
    coverage authority.digest,
    PRIMARY KEY (request, scope_id, coverage)
);
CREATE TABLE rehearsal.calibration (
    scope_id text REFERENCES authority.scope,
    coverage authority.digest,
    challenge_report authority.digest NOT NULL,
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    PRIMARY KEY (scope_id, coverage)
);
CREATE TABLE rehearsal.unattended (
    scope_id text REFERENCES authority.scope,
    request authority.digest,
    retry_cap integer NOT NULL CHECK (retry_cap >= 0),
    concurrency_cap integer NOT NULL CHECK (concurrency_cap > 0),
    recovery_report authority.digest NOT NULL,
    denial_report authority.digest NOT NULL,
    approver name NOT NULL REFERENCES authority.principal,
    authorized_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at)),
    PRIMARY KEY (scope_id, request)
);

-- Separate from human approval of a manual action. This authorizes only
-- a synthetic unattended rehearsal under the designated scope policy.
CREATE FUNCTION rehearsal.authorize(
    scope_key text, request_hash text, retries integer, concurrency integer,
    recovery_hash text, denial_hash text, deadline timestamptz
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
BEGIN
    PERFORM authority.actor('approver');
    budget := authority.lock_scope(scope_key);
    PERFORM authority.check_scope(budget);
    IF session_user <> budget.approver OR deadline > budget.expires_at
       OR deadline <= clock_timestamp() OR NOT EXISTS (
           SELECT FROM rehearsal.validation WHERE request = request_hash AND automatic
       ) THEN
        RAISE EXCEPTION 'Invalid unattended authorization';
    END IF;
    INSERT INTO rehearsal.unattended
        (scope_id, request, retry_cap, concurrency_cap, recovery_report,
         denial_report, approver, expires_at)
    VALUES (scope_key, request_hash, retries, concurrency, recovery_hash,
            denial_hash, session_user, deadline);
END
$$;

-- Independently confirm the complete enabled route set, including continued
-- enforcement of outstanding bounds. A new reservation, receipt or verdict
-- invalidates the confirmation through the scope revision.
CREATE TABLE rehearsal.accounting (
    scope_id text REFERENCES authority.scope,
    request authority.digest,
    revision bigint NOT NULL,
    observed_at timestamptz NOT NULL CHECK (isfinite(observed_at)),
    report authority.digest NOT NULL,
    accountant name NOT NULL REFERENCES authority.principal,
    PRIMARY KEY (scope_id, request, revision, observed_at)
);
CREATE FUNCTION rehearsal.confirm(
    scope_key text, request_hash text, expected_revision bigint,
    observed timestamptz, report_hash text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
BEGIN
    PERFORM authority.actor('accountant');
    SELECT * INTO STRICT budget FROM authority.scope WHERE scope_id = scope_key FOR SHARE;
    PERFORM authority.check_scope(budget);
    IF budget.revision IS DISTINCT FROM expected_revision
       OR observed < budget.approved_at OR observed > clock_timestamp() THEN
        RAISE EXCEPTION 'Stale accounting confirmation';
    END IF;
    INSERT INTO rehearsal.accounting
    VALUES (scope_key, request_hash, expected_revision, observed, report_hash, session_user);
END
$$;

-- The highest committed generation is the pointer. Neither rollback nor
-- retry rewrites an existing publication. A request pins its predecessor.
CREATE TABLE rehearsal.history (
    generation bigint PRIMARY KEY CHECK (generation > 0),
    request authority.digest NOT NULL UNIQUE REFERENCES rehearsal.validation,
    release_id text NOT NULL,
    snapshot_id text NOT NULL,
    manifest authority.digest NOT NULL,
    profile authority.digest NOT NULL,
    rollback boolean NOT NULL,
    automatic boolean NOT NULL,
    publisher name NOT NULL DEFAULT session_user,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX publish_once ON rehearsal.history (release_id) WHERE NOT rollback;
CREATE VIEW rehearsal.active AS
    SELECT * FROM rehearsal.history ORDER BY generation DESC LIMIT 1;

-- Serialize publisher sessions and prevent changes to authority, balances,
-- verdicts and proof records until commit. Keep the synthetic transaction
-- short. Do the isolated restore before taking any of these locks.
CREATE FUNCTION rehearsal.begin_change() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    LOCK TABLE rehearsal.history IN EXCLUSIVE MODE;
    LOCK TABLE authority.principal, authority.scope, authority.route,
        authority.reservation, authority.receipt, authority.verdict, authority.promotion,
        rehearsal.publisher, rehearsal.validation, rehearsal.requirement, rehearsal.calibration,
        rehearsal.unattended, rehearsal.accounting IN SHARE MODE;
    IF current_setting('transaction_isolation') <> 'read committed'
       OR NOT EXISTS (
           SELECT FROM rehearsal.publisher p
           JOIN pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
           WHERE p.login = session_user AND r.rolcanlogin AND NOT r.rolsuper
             AND NOT r.rolcreaterole AND NOT r.rolcreatedb AND NOT r.rolreplication
             AND NOT r.rolbypassrls AND r.rolname <> current_user
             AND NOT EXISTS (SELECT FROM authority.principal a
                             WHERE a.login = p.login OR a.role_id = p.role_id)
       ) THEN
        RAISE EXCEPTION 'Dedicated publisher in READ COMMITTED required';
    END IF;
END
$$;

-- A confirmation must cover the last scope mutation, the exact request and
-- all routes. Final settlements stay final. Pending maxima remain charged.
CREATE FUNCTION rehearsal.check_budget(scope_key text, request_hash text, unattended boolean)
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
    checked timestamptz;
BEGIN
    SELECT * INTO STRICT budget FROM authority.scope WHERE scope_id = scope_key;
    PERFORM authority.check_scope(budget);
    SELECT max(c.observed_at) INTO checked
    FROM rehearsal.accounting c
    JOIN authority.principal p ON p.login = c.accountant
    JOIN pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
    WHERE c.scope_id = scope_key AND c.request = request_hash AND c.revision = budget.revision
      AND p.enabled AND p.duty = 'accountant' AND r.rolcanlogin;
    IF checked IS NULL OR NOT EXISTS (
        SELECT FROM pg_roles WHERE rolname = budget.approver AND rolcanlogin
    ) OR (NOT unattended AND NOT EXISTS (
        SELECT FROM authority.promotion a
        WHERE a.scope_id = scope_key AND a.approver = budget.approver
          AND a.candidate = request_hash AND a.approved_at <= checked
    )) OR (unattended AND NOT EXISTS (
        SELECT FROM rehearsal.unattended d JOIN authority.route b USING (scope_id)
        WHERE d.scope_id = scope_key AND d.approver = budget.approver
          AND d.request = request_hash AND d.authorized_at <= checked
          AND b.route IN ('slurm', 'batch')
    )) OR NOT EXISTS (
        SELECT FROM authority.reservation r LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE r.scope_id = scope_key AND r.route = 'model' AND NOT coalesce(c.cancelled, false)
    ) OR EXISTS (
        SELECT FROM authority.exposure e JOIN authority.route b USING (scope_id, route)
        WHERE e.scope_id = scope_key AND (
            e.charged > e.ceiling OR e.gpu_charged > e.gpu_seconds_ceiling
            OR b.approved_at > checked
            OR clock_timestamp() - checked > make_interval(secs => b.max_age_seconds))
    ) OR EXISTS (
        SELECT FROM authority.reservation r
        JOIN authority.route b USING (scope_id, route)
        LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE r.scope_id = scope_key AND (
            r.reserved_at > checked OR c.received_at > checked OR c.source_id <> b.source_id
            OR c.used_units > r.max_units OR c.used_gpu_seconds > r.max_gpu_seconds)
    ) THEN
        RAISE EXCEPTION 'Missing approval or unverified accounting';
    END IF;
END
$$;

-- Only the restricted verifier can call this after the independent restore
-- and working checks. Resolve all pointer fields from the protected receipt.
CREATE FUNCTION rehearsal.record(request_hash text, report_hash text, valid_until timestamptz)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    proof rehearsal.validation;
    prior rehearsal.history;
    scope_key text;
BEGIN
    PERFORM rehearsal.begin_change();
    SELECT * INTO STRICT proof FROM rehearsal.validation
        WHERE request = request_hash AND report = report_hash;
    SELECT * INTO prior FROM rehearsal.active;
    IF proof.expected_generation <> coalesce(prior.generation, 0)
       OR proof.previous_profile IS DISTINCT FROM prior.profile
       OR proof.release_id = prior.release_id
       OR proof.rollback IS DISTINCT FROM EXISTS (
           SELECT FROM rehearsal.history h WHERE h.release_id = proof.release_id
             AND h.manifest = proof.manifest AND h.snapshot_id = proof.snapshot_id
             AND h.profile = proof.candidate_profile
       ) THEN
        RAISE EXCEPTION 'Stale publication or invalid rollback';
    END IF;
    INSERT INTO rehearsal.history
        (generation, request, release_id, snapshot_id, manifest, profile, rollback, automatic)
    VALUES (proof.expected_generation + 1, proof.request, proof.release_id, proof.snapshot_id,
            proof.manifest, proof.candidate_profile, proof.rollback, proof.automatic);
    -- Recheck after any blocking write. An exception rolls back the insert.
    FOR scope_key IN SELECT DISTINCT scope_id FROM rehearsal.requirement WHERE request = request_hash
    LOOP
        PERFORM rehearsal.check_budget(scope_key, request_hash, proof.automatic);
    END LOOP;
    IF NOT FOUND OR valid_until IS NULL OR valid_until <= clock_timestamp()
       OR proof.expires_at <= clock_timestamp() OR (proof.automatic AND EXISTS (
        SELECT FROM rehearsal.requirement x
        LEFT JOIN rehearsal.calibration c USING (scope_id, coverage)
        LEFT JOIN rehearsal.unattended d USING (scope_id, request)
        WHERE x.request = request_hash AND (
            c.expires_at IS NULL OR c.expires_at <= clock_timestamp()
            OR d.expires_at IS NULL OR d.expires_at <= clock_timestamp())
    )) THEN
        RAISE EXCEPTION 'Missing validation, calibration or unattended evidence';
    END IF;
    RETURN proof.expected_generation + 1;
END
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA rehearsal FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA rehearsal FROM PUBLIC;
