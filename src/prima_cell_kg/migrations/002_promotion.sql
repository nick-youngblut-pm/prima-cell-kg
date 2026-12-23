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
    rules_scope text NOT NULL REFERENCES authority.scope,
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
    enforced_until timestamptz NOT NULL CHECK (isfinite(enforced_until) AND enforced_until > observed_at),
    report authority.digest NOT NULL,
    accountant name NOT NULL REFERENCES authority.principal,
    PRIMARY KEY (scope_id, request, revision, observed_at)
);
CREATE FUNCTION rehearsal.confirm(
    scope_key text, request_hash text, expected_revision bigint,
    observed timestamptz, deadline timestamptz, report_hash text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
BEGIN
    PERFORM authority.actor('accountant');
    SELECT * INTO STRICT budget FROM authority.scope WHERE scope_id = scope_key FOR SHARE;
    PERFORM authority.check_scope(budget);
    IF budget.revision IS DISTINCT FROM expected_revision
       OR observed < budget.approved_at OR observed > clock_timestamp()
       OR deadline <= clock_timestamp() THEN
        RAISE EXCEPTION 'Stale accounting confirmation';
    END IF;
    INSERT INTO rehearsal.accounting
    VALUES (scope_key, request_hash, expected_revision, observed, deadline, report_hash, session_user);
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
-- small. Hold these locks through the private restore and final checks.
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

-- Count attempts per scheduled task and the historical peak of simultaneous
-- compute reservations. A final receipt closes a reservation, never a crash.
CREATE FUNCTION rehearsal.within_caps(scope_key text, retries integer, concurrency integer)
RETURNS boolean LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    WITH compute AS (
        SELECT r.request_digest, r.reserved_at, c.received_at
        FROM authority.reservation r LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE r.scope_id = scope_key AND r.route <> 'model'
    ), events AS (
        SELECT reserved_at AS instant, 1 AS delta FROM compute
        UNION ALL
        SELECT received_at, -1 FROM compute WHERE received_at IS NOT NULL
    )
    SELECT NOT EXISTS (
        SELECT FROM compute GROUP BY request_digest HAVING count(*) - 1 > retries
    ) AND NOT EXISTS (
        SELECT FROM (SELECT sum(delta) OVER (ORDER BY instant, delta DESC) AS active FROM events) counts
        WHERE active > concurrency
    )
$$;

-- A confirmation must cover the last scope mutation, the exact request and
-- all routes. Final settlements stay final. Pending maxima remain charged.
CREATE FUNCTION rehearsal.check_budget(scope_key text, request_hash text, unattended boolean)
RETURNS timestamptz LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    budget authority.scope;
    confirmation rehearsal.accounting;
    deadline timestamptz;
BEGIN
    SELECT * INTO STRICT budget FROM authority.scope WHERE scope_id = scope_key;
    PERFORM authority.check_scope(budget);
    SELECT * INTO confirmation FROM rehearsal.accounting c
    WHERE c.scope_id = scope_key AND c.request = request_hash AND c.revision = budget.revision
    ORDER BY c.observed_at DESC LIMIT 1;
    -- Reservations belong to the scope. A later observation, including
    -- one for a different request, can shorten this request's bound but
    -- cannot extend it. Include tied observations conservatively.
    SELECT least((SELECT min(c.enforced_until) FROM rehearsal.accounting c
                  WHERE c.scope_id = scope_key AND c.revision = budget.revision
                    AND c.observed_at >= confirmation.observed_at),
                 budget.expires_at,
                 confirmation.observed_at + make_interval(secs => min(max_age_seconds)))
    INTO deadline FROM authority.route WHERE scope_id = scope_key;
    IF deadline <= clock_timestamp() OR NOT EXISTS (
        SELECT FROM authority.principal p
        JOIN pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
        WHERE p.login = confirmation.accountant AND p.enabled AND p.duty = 'accountant'
          AND r.rolcanlogin
    ) OR NOT EXISTS (
        SELECT FROM pg_roles WHERE rolname = budget.approver AND rolcanlogin
    ) OR (NOT unattended AND NOT EXISTS (
        SELECT FROM authority.promotion a
        WHERE a.scope_id = scope_key AND a.approver = budget.approver
          AND a.candidate = request_hash AND a.approved_at <= confirmation.observed_at
    )) OR (unattended AND NOT EXISTS (
        SELECT FROM rehearsal.unattended d JOIN authority.route b USING (scope_id)
        WHERE d.scope_id = scope_key AND d.approver = budget.approver
          AND d.request = request_hash AND d.authorized_at <= confirmation.observed_at
          AND b.route IN ('slurm', 'batch')
          AND rehearsal.within_caps(scope_key, d.retry_cap, d.concurrency_cap)
    )) OR NOT EXISTS (
        SELECT FROM authority.reservation r LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE r.scope_id = scope_key AND r.route = 'model' AND NOT coalesce(c.cancelled, false)
          AND NOT EXISTS (
              SELECT FROM authority.verdict v WHERE v.recorded_at < r.reserved_at
                AND (v.scope_id = scope_key OR v.scope_id IN (
                    SELECT rules_scope FROM rehearsal.requirement
                    WHERE request = request_hash AND scope_id = scope_key
                ))
          )
    ) OR EXISTS (
        SELECT FROM authority.exposure e JOIN authority.route b USING (scope_id, route)
        WHERE e.scope_id = scope_key AND (
            e.charged > e.ceiling OR e.gpu_charged > e.gpu_seconds_ceiling
            OR b.approved_at > confirmation.observed_at)
    ) OR EXISTS (
        SELECT FROM authority.reservation r
        JOIN authority.route b USING (scope_id, route)
        LEFT JOIN authority.receipt c USING (attempt_id)
        WHERE r.scope_id = scope_key AND (
            r.reserved_at > confirmation.observed_at OR c.received_at > confirmation.observed_at
            OR c.source_id <> b.source_id
            OR c.used_units > r.max_units OR c.used_gpu_seconds > r.max_gpu_seconds)
    ) THEN
        RAISE EXCEPTION 'Missing approval or unverified accounting';
    END IF;
    RETURN deadline;
END
$$;

-- The publisher runs the same gates twice under one set of locks. Preflight
-- returns NULL without writing. Only the final call records a generation.
CREATE FUNCTION rehearsal.record(
    request_hash text, report_hash text, valid_until timestamptz, publish boolean DEFAULT true
)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    proof rehearsal.validation;
    prior rehearsal.history;
    scope_key text;
    accounting_deadline timestamptz;
    evidence_deadline timestamptz;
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
    IF publish THEN
        INSERT INTO rehearsal.history
            (generation, request, release_id, snapshot_id, manifest, profile, rollback, automatic)
        VALUES (proof.expected_generation + 1, proof.request, proof.release_id, proof.snapshot_id,
                proof.manifest, proof.candidate_profile, proof.rollback, proof.automatic);
    END IF;
    -- Recheck after any blocking write. An exception rolls back the insert.
    FOR scope_key IN SELECT DISTINCT scope_id FROM rehearsal.requirement
                     WHERE request = request_hash ORDER BY scope_id
    LOOP
        accounting_deadline := least(accounting_deadline,
            rehearsal.check_budget(scope_key, request_hash, proof.automatic));
    END LOOP;
    -- Missing automatic evidence has already expired. Only read the
    -- clock after collecting every deadline, including separate rule scopes.
    SELECT min(least(r.expires_at,
        CASE WHEN proof.automatic THEN coalesce(c.expires_at, '-infinity') END,
        CASE WHEN proof.automatic THEN coalesce(d.expires_at, '-infinity') END
    )) INTO evidence_deadline
    FROM rehearsal.requirement x
    JOIN authority.scope r ON r.scope_id = x.rules_scope
    LEFT JOIN rehearsal.calibration c ON c.scope_id = x.scope_id AND c.coverage = x.coverage
    LEFT JOIN rehearsal.unattended d ON d.scope_id = x.scope_id AND d.request = x.request
    WHERE x.request = request_hash;
    IF valid_until IS NULL OR accounting_deadline IS NULL OR evidence_deadline IS NULL
       OR least(valid_until, proof.expires_at, accounting_deadline, evidence_deadline)
          <= clock_timestamp() THEN
        RAISE EXCEPTION 'Missing validation, calibration or unattended evidence';
    END IF;
    RETURN CASE WHEN publish THEN proof.expected_generation + 1 END;
END
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA rehearsal FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA rehearsal FROM PUBLIC;
