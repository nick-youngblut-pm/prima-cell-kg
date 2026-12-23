-- Resolve the protected function at execution, so either history can be
-- installed first. A working-only database cannot admit.
CREATE OR REPLACE FUNCTION kg.lock_admission() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM authority.lock_admission_inputs();
    LOCK TABLE kg.admission_batch IN SHARE ROW EXCLUSIVE MODE;
    LOCK TABLE public.terms_observation, public.license_decision,
        kg.experiment_publication, kg.artifact_exclusion, kg.artifact_supersession IN SHARE MODE;
END;
$$;
REVOKE ALL ON FUNCTION kg.lock_admission() FROM PUBLIC;
