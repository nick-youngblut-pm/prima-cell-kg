-- Only the protected owner can take SHARE on these tables without granting
-- write privileges. The caller acquires no data or authority through the lock.
CREATE FUNCTION authority.lock_admission_inputs() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    LOCK TABLE authority.principal, authority.scope, authority.route,
        authority.verdict IN SHARE MODE;
END;
$$;
REVOKE ALL ON FUNCTION authority.lock_admission_inputs() FROM PUBLIC;
