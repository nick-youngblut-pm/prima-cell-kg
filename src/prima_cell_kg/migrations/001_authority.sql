-- Applied only by the protected Alembic revision as a dedicated owner.
CREATE SCHEMA authority;
REVOKE ALL ON SCHEMA authority FROM PUBLIC;

-- The owner enrolls one duty per authenticated login and grants only the
-- corresponding entry points. Bind both name and OID against login reuse.
CREATE TABLE authority.principal (
    login name PRIMARY KEY,
    role_id oid NOT NULL UNIQUE,
    duty text NOT NULL CHECK (duty IN ('approver', 'accountant', 'producer', 'reviewer')),
    model text CHECK (btrim(model) <> ''),
    model_version text CHECK (btrim(model_version) <> ''),
    enabled boolean NOT NULL DEFAULT true,
    CHECK (duty NOT IN ('producer', 'reviewer') OR
           (model IS NOT NULL AND model_version IS NOT NULL))
);

CREATE FUNCTION authority.actor(required_duty text) RETURNS authority.principal
LANGUAGE plpgsql SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    identity_row principal;
BEGIN
    SELECT p.* INTO STRICT identity_row
    FROM principal p JOIN pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
    WHERE p.login = session_user AND p.enabled AND p.duty = required_duty
    FOR SHARE OF p;
    RETURN identity_row;
END
$$;

CREATE DOMAIN authority.digest AS text
    CHECK (VALUE COLLATE "C" ~ '^[0-9a-f]{64}$');

CREATE TABLE authority.scope (
    scope_id text PRIMARY KEY CHECK (btrim(scope_id) <> ''),
    policy_version text NOT NULL CHECK (btrim(policy_version) <> ''),
    approver name NOT NULL REFERENCES authority.principal,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL CHECK (isfinite(expires_at) AND expires_at > approved_at),
    held boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL DEFAULT 0
);

CREATE TABLE authority.promotion (
    scope_id text REFERENCES authority.scope,
    candidate authority.digest,
    approver name NOT NULL REFERENCES authority.principal,
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, candidate)
);

-- Exactly one envelope per route in a scope. Slurm has two simultaneous
-- limits. Model sessions and their delegates share the same token envelope.
CREATE TABLE authority.route (
    scope_id text REFERENCES authority.scope,
    route text CHECK (route IN ('slurm', 'batch', 'model')),
    unit text GENERATED ALWAYS AS (CASE route
        WHEN 'slurm' THEN 'cpu_seconds'
        WHEN 'batch' THEN 'usd_micros'
        WHEN 'model' THEN 'tokens' END) STORED,
    ceiling bigint NOT NULL CHECK (ceiling > 0),
    gpu_seconds_ceiling bigint NOT NULL CHECK (gpu_seconds_ceiling >= 0),
    source_id text NOT NULL CHECK (btrim(source_id) <> ''),
    max_age_seconds integer NOT NULL CHECK (max_age_seconds > 0),
    approved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, route),
    CHECK (route = 'slurm' OR gpu_seconds_ceiling = 0)
);

CREATE FUNCTION authority.approve_scope(
    scope_key text, policy text, deadline timestamptz
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
BEGIN
    PERFORM actor('approver');
    INSERT INTO scope (scope_id, policy_version, approver, expires_at)
    VALUES (scope_key, policy, session_user, deadline);
END
$$;

-- Write the parent even when no balance changes. A transaction using an
-- older fixed snapshot must abort rather than read stale child balances.
CREATE FUNCTION authority.lock_scope(scope_key text) RETURNS authority.scope
LANGUAGE plpgsql SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    budget scope;
BEGIN
    UPDATE scope SET revision = revision + 1
    WHERE scope_id = scope_key RETURNING * INTO STRICT budget;
    RETURN budget;
END
$$;

CREATE FUNCTION authority.check_scope(budget authority.scope) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, authority, pg_temp AS $$
BEGIN
    -- Serialize concurrent revocation even under a fixed snapshot.
    PERFORM 1 FROM principal p JOIN pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
    WHERE p.login = budget.approver AND p.duty = 'approver' AND p.enabled
    FOR SHARE OF p;
    IF NOT FOUND OR budget.held OR budget.expires_at <= clock_timestamp() THEN
        RAISE EXCEPTION 'inactive scope';
    END IF;
END
$$;

CREATE FUNCTION authority.allow_route(
    scope_key text, channel text, cap bigint, gpu_cap bigint,
    trusted_source text, max_age_seconds integer
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    budget scope;
BEGIN
    PERFORM actor('approver');
    budget := lock_scope(scope_key);
    PERFORM check_scope(budget);
    IF budget.approver <> session_user THEN
        RAISE EXCEPTION 'wrong approver';
    END IF;
    INSERT INTO route (scope_id, route, ceiling, gpu_seconds_ceiling, source_id, max_age_seconds)
    VALUES (scope_key, channel, cap, gpu_cap, trusted_source, max_age_seconds);
    PERFORM check_scope(budget);
END
$$;

CREATE FUNCTION authority.approve_candidate(
    scope_key text, candidate_digest text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    budget scope;
BEGIN
    PERFORM actor('approver');
    budget := lock_scope(scope_key);
    PERFORM check_scope(budget);
    IF budget.approver <> session_user THEN
        RAISE EXCEPTION 'wrong approver';
    END IF;
    INSERT INTO promotion (scope_id, candidate, approver)
    VALUES (scope_key, candidate_digest, session_user);
    PERFORM check_scope(budget);
END
$$;

CREATE TABLE authority.reservation (
    attempt_id uuid PRIMARY KEY,
    scope_id text NOT NULL,
    route text NOT NULL,
    request_digest authority.digest NOT NULL,
    max_units bigint NOT NULL CHECK (max_units > 0),
    max_gpu_seconds bigint NOT NULL CHECK (max_gpu_seconds >= 0),
    accountant name NOT NULL REFERENCES authority.principal,
    reserved_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY (scope_id, route) REFERENCES authority.route
);
CREATE INDEX reservation_by_route ON authority.reservation (scope_id, route);

-- A final receipt is the usage record. Only a verified cancellation can
-- settle without a charge report. Both replace the outstanding bound once.
CREATE TABLE authority.receipt (
    attempt_id uuid PRIMARY KEY REFERENCES authority.reservation,
    source_id text NOT NULL,
    receipt_id text NOT NULL CHECK (btrim(receipt_id) <> ''),
    observed_at timestamptz NOT NULL CHECK (isfinite(observed_at)),
    used_units bigint NOT NULL CHECK (used_units >= 0),
    used_gpu_seconds bigint NOT NULL CHECK (used_gpu_seconds >= 0),
    cancelled boolean NOT NULL,
    accountant name NOT NULL REFERENCES authority.principal,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (source_id, receipt_id),
    CHECK (NOT cancelled OR (used_units = 0 AND used_gpu_seconds = 0))
);

CREATE VIEW authority.exposure AS
SELECT b.scope_id, b.route, b.unit, b.ceiling, b.gpu_seconds_ceiling,
       coalesce(sum(coalesce(c.used_units, r.max_units)), 0) AS charged,
       coalesce(sum(coalesce(c.used_gpu_seconds, r.max_gpu_seconds)), 0) AS gpu_charged,
       count(r.attempt_id) FILTER (WHERE c.attempt_id IS NULL) AS outstanding
FROM authority.route b
LEFT JOIN authority.reservation r USING (scope_id, route)
LEFT JOIN authority.receipt c USING (attempt_id)
GROUP BY b.scope_id, b.route;

CREATE FUNCTION authority.reserve(
    scope_key text, policy text, attempt uuid, channel text, request_hash text,
    units bigint, gpu_seconds bigint
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    budget scope;
    balance exposure;
    prior reservation;
BEGIN
    PERFORM actor('accountant');
    budget := lock_scope(scope_key);
    IF policy IS DISTINCT FROM budget.policy_version THEN
        RAISE EXCEPTION 'policy mismatch';
    END IF;
    PERFORM check_scope(budget);
    SELECT * INTO prior FROM reservation WHERE attempt_id = attempt;
    IF FOUND THEN
        IF (prior.scope_id, prior.route, prior.request_digest, prior.max_units, prior.max_gpu_seconds)
           IS DISTINCT FROM (scope_key, channel, request_hash, units, gpu_seconds) THEN
            RAISE EXCEPTION 'attempt mismatch';
        END IF;
        PERFORM check_scope(budget);
        RETURN false;
    END IF;

    SELECT * INTO STRICT balance FROM exposure WHERE scope_id = scope_key AND route = channel;
    IF balance.charged + units > balance.ceiling OR
       balance.gpu_charged + gpu_seconds > balance.gpu_seconds_ceiling THEN
        RAISE EXCEPTION 'ceiling exceeded';
    END IF;
    INSERT INTO reservation
        (attempt_id, scope_id, route, request_digest, max_units, max_gpu_seconds, accountant)
    VALUES (attempt, scope_key, channel, request_hash, units, gpu_seconds, session_user);
    PERFORM check_scope(budget);
    RETURN true;
END
$$;

-- Claim the key even when a changed report disputes it before the first
-- valid use. A unique index arbitrates concurrent claims across scopes.
CREATE TABLE authority.receipt_claim (
    source_id text CHECK (btrim(source_id) <> ''),
    receipt_id text CHECK (btrim(receipt_id) <> ''),
    first_attempt uuid NOT NULL REFERENCES authority.reservation,
    disputed boolean NOT NULL,
    PRIMARY KEY (source_id, receipt_id)
);

CREATE FUNCTION authority.settle(
    attempt uuid, source_key text, receipt_key text, observed timestamptz,
    units bigint, gpu_seconds bigint, cancellation boolean
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    pending reservation;
    limits route;
    prior receipt;
    claim receipt_claim;
    seen timestamptz;
    exceeded boolean;
BEGIN
    PERFORM actor('accountant');
    -- Conflict handling must see other scopes' recently committed receipts.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'settlement requires read committed';
    END IF;
    SELECT * INTO STRICT pending FROM reservation WHERE attempt_id = attempt;
    PERFORM lock_scope(pending.scope_id);
    SELECT * INTO prior FROM receipt WHERE attempt_id = attempt;
    IF FOUND AND (prior.source_id, prior.receipt_id, prior.observed_at, prior.used_units,
                  prior.used_gpu_seconds, prior.cancelled)
       IS NOT DISTINCT FROM (source_key, receipt_key, observed, units, gpu_seconds, cancellation) THEN
        RETURN 'replay';
    END IF;

    -- The scope lock rules out another settlement of this attempt. All
    -- remaining key collisions are disputes, including changed reports.
    INSERT INTO receipt_claim (source_id, receipt_id, first_attempt, disputed)
    VALUES (source_key, receipt_key, attempt, prior.attempt_id IS NOT NULL)
    ON CONFLICT (source_id, receipt_id) DO UPDATE SET disputed = true
    RETURNING * INTO claim;
    IF claim.disputed THEN
        UPDATE scope SET held = true
        WHERE scope_id = pending.scope_id OR scope_id = (
            SELECT r.scope_id FROM reservation r WHERE r.attempt_id = claim.first_attempt
        );
        RETURN 'conflict';
    END IF;

    SELECT * INTO STRICT limits FROM route
    WHERE scope_id = pending.scope_id AND route = pending.route;
    seen := clock_timestamp();
    IF source_key IS DISTINCT FROM limits.source_id OR observed < pending.reserved_at
       OR observed > seen THEN
        RAISE EXCEPTION 'untrusted or stale receipt';
    END IF;
    exceeded := units > pending.max_units OR gpu_seconds > pending.max_gpu_seconds;
    BEGIN
        INSERT INTO receipt (attempt_id, source_id, receipt_id, observed_at,
                             used_units, used_gpu_seconds, cancelled, accountant, received_at)
        VALUES (attempt, source_key, receipt_key, observed, units, gpu_seconds,
                cancellation, session_user, seen);
        -- Check freshness after any insert wait. Roll back stale usage
        -- without losing the ability to hold a broken external bound.
        IF clock_timestamp() - observed > make_interval(secs => limits.max_age_seconds) THEN
            RAISE SQLSTATE 'P0101' USING MESSAGE = 'stale final receipt';
        END IF;
    EXCEPTION WHEN SQLSTATE 'P0101' THEN
        IF NOT exceeded THEN
            RAISE EXCEPTION 'untrusted or stale receipt';
        END IF;
        UPDATE receipt_claim SET disputed = true
        WHERE source_id = source_key AND receipt_id = receipt_key;
        UPDATE scope SET held = true WHERE scope_id = pending.scope_id;
        RETURN 'conflict';
    END;
    -- Preserve fresh charges even on a broken external bound and stop new work.
    IF exceeded THEN
        UPDATE scope SET held = true WHERE scope_id = pending.scope_id;
        RETURN 'overrun';
    END IF;
    RETURN 'settled';
END
$$;

-- record_digest pins the complete external review record, including the
-- sample or individual claim, evidence references, reasons and prompt.
CREATE TABLE authority.verdict (
    scope_id text REFERENCES authority.scope,
    subject authority.digest,
    kind text CHECK (kind IN ('batch', 'individual', 'adjudication')),
    producer name NOT NULL REFERENCES authority.principal,
    producer_model text NOT NULL,
    producer_version text NOT NULL,
    reviewer name REFERENCES authority.principal,
    reviewer_model text NOT NULL,
    reviewer_version text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('accept', 'reject', 'quarantine')),
    record_digest authority.digest NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope_id, subject, kind, reviewer),
    CHECK (producer <> reviewer AND producer_model <> reviewer_model)
);

CREATE FUNCTION authority.record_verdict(
    scope_key text, subject_hash text, review_kind text, produced_by text,
    decision text, record_hash text
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    author principal;
    verifier principal;
    budget scope;
BEGIN
    verifier := actor('reviewer');
    budget := lock_scope(scope_key);
    PERFORM check_scope(budget);
    SELECT * INTO STRICT author FROM principal
    WHERE login::text = produced_by AND duty = 'producer' FOR SHARE;
    IF EXISTS (
        SELECT FROM verdict v WHERE v.scope_id = scope_key AND v.subject = subject_hash
          AND v.reviewer_model = verifier.model
          AND (v.kind = 'adjudication') <> (review_kind = 'adjudication')
    ) THEN
        RAISE EXCEPTION 'adjudication requires a separate reviewer model';
    END IF;
    INSERT INTO verdict (scope_id, subject, kind, producer, producer_model, producer_version,
                         reviewer, reviewer_model, reviewer_version, decision, record_digest)
    VALUES (scope_key, subject_hash, review_kind, author.login, author.model, author.model_version,
            verifier.login, verifier.model, verifier.model_version, decision, record_hash);
    PERFORM check_scope(budget);
END
$$;

-- Owner only. Run after checking role memberships and default grants.
CREATE FUNCTION authority.enroll(
    login_name text, duty text, model text DEFAULT NULL, model_version text DEFAULT NULL
) RETURNS void LANGUAGE plpgsql
SET search_path = pg_catalog, authority, pg_temp AS $$
DECLARE
    login_oid oid;
BEGIN
    SELECT oid INTO STRICT login_oid FROM pg_roles
    WHERE rolname::text = login_name AND rolcanlogin AND NOT rolsuper
      AND NOT rolcreaterole AND NOT rolcreatedb AND NOT rolreplication
      AND NOT rolbypassrls AND rolname <> current_user;
    INSERT INTO principal (login, role_id, duty, model, model_version)
    VALUES (login_name, login_oid, duty, model, model_version);
    IF duty = 'producer' THEN
        RETURN;
    END IF;
    EXECUTE format('GRANT USAGE ON SCHEMA authority TO %I', login_name);
    EXECUTE format('GRANT SELECT ON public.alembic_protected TO %I', login_name);
    CASE duty
        WHEN 'approver' THEN
            EXECUTE format('GRANT EXECUTE ON FUNCTION authority.approve_scope,
                authority.allow_route, authority.approve_candidate TO %I', login_name);
        WHEN 'accountant' THEN
            EXECUTE format('GRANT EXECUTE ON FUNCTION authority.reserve,
                authority.settle TO %I', login_name);
            EXECUTE format('GRANT SELECT ON authority.exposure, authority.scope,
                authority.route, authority.reservation, authority.receipt TO %I', login_name);
        WHEN 'reviewer' THEN
            EXECUTE format('GRANT EXECUTE ON FUNCTION authority.record_verdict TO %I', login_name);
    END CASE;
END
$$;

REVOKE ALL ON ALL TABLES IN SCHEMA authority FROM PUBLIC;
REVOKE ALL ON ALL FUNCTIONS IN SCHEMA authority FROM PUBLIC;
