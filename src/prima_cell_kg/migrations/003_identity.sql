-- Working revision w003_identity. The schema owner maintains the vocabulary.
CREATE SCHEMA kg;
CREATE DOMAIN kg.label AS text CHECK (VALUE !~ '^[[:space:]]|[[:space:]]$' AND VALUE <> '');
CREATE TYPE kg.kind AS ENUM (
    'gene', 'transcript', 'protein', 'complex', 'module', 'pathway',
    'small_molecule', 'family', 'phenotype', 'reaction', 'condition'
);

CREATE TABLE kg.entity (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    kind kg.kind NOT NULL,
    taxon integer CHECK (taxon > 0),
    taxon_key integer GENERATED ALWAYS AS (coalesce(taxon, 0)) STORED,
    UNIQUE (id, kind, taxon_key),
    display_name kg.label NOT NULL,
    UNIQUE (id, kind),
    CHECK (kind NOT IN ('gene','transcript','protein') OR taxon IS NOT NULL)
);

-- A mapping describes a particular source identifier in a particular release.
-- Unresolved rows retain their source-local identity without a resolved endpoint.
CREATE TABLE kg.identifier (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace kg.label NOT NULL,
    accession kg.label NOT NULL,
    source_release kg.label NOT NULL,
    version kg.label,
    kind kg.kind NOT NULL,
    taxon integer CHECK (taxon > 0),
    taxon_key integer GENERATED ALWAYS AS (coalesce(taxon, 0)) STORED,
    UNIQUE (id, kind, taxon_key),
    UNIQUE NULLS NOT DISTINCT (namespace, accession, source_release, version, kind, taxon),
    UNIQUE (id, kind)
);

-- Corrections to the status of an accession never create a second
-- participant identity. Each crosswalk pins an explicit status revision.
CREATE TABLE kg.identifier_revision (
    identifier_id bigint REFERENCES kg.identifier NOT NULL,
    revision integer NOT NULL CHECK (revision > 0),
    obsolete boolean NOT NULL,
    PRIMARY KEY (identifier_id, revision)
);

CREATE TABLE kg.entity_mapping (
    identifier_id bigint NOT NULL,
    kind kg.kind NOT NULL,
    entity_id bigint,
    taxon_key integer NOT NULL,
    mapping_release kg.label NOT NULL,
    method kg.label NOT NULL,
    origin kg.label NOT NULL,
    status text NOT NULL CHECK (status IN ('resolved','ambiguous','unmapped','unknown')),
    candidate_count integer NOT NULL DEFAULT 0,
    entity_taxon_key integer,
    identifier_revision integer NOT NULL,
    FOREIGN KEY (identifier_id, identifier_revision)
        REFERENCES kg.identifier_revision (identifier_id, revision),
    CHECK ((entity_id IS NULL) = (entity_taxon_key IS NULL)),
    CHECK (taxon_key = 0 OR entity_taxon_key IS NULL OR taxon_key = entity_taxon_key),
    UNIQUE (identifier_id, mapping_release, entity_id),
    CHECK (CASE WHEN status = 'ambiguous' THEN candidate_count >= 2 ELSE candidate_count = 0 END),
    UNIQUE (identifier_id, mapping_release, kind, status),
    CHECK ((status = 'resolved') = (entity_id IS NOT NULL)),
    FOREIGN KEY (identifier_id, kind, taxon_key) REFERENCES kg.identifier (id, kind, taxon_key),
    FOREIGN KEY (entity_id, kind, entity_taxon_key) REFERENCES kg.entity (id, kind, taxon_key),
    PRIMARY KEY (identifier_id, mapping_release),
    UNIQUE (identifier_id, mapping_release, status, kind, taxon_key)
);

CREATE TABLE kg.mapping_candidate (
    identifier_id bigint NOT NULL,
    mapping_release kg.label NOT NULL,
    status text GENERATED ALWAYS AS ('ambiguous'::text) STORED,
    kind kg.kind NOT NULL,
    taxon_key integer NOT NULL,
    entity_id bigint NOT NULL,
    candidate_taxon_key integer NOT NULL,
    CHECK (taxon_key = 0 OR taxon_key = candidate_taxon_key),
    FOREIGN KEY (identifier_id, mapping_release, status, kind, taxon_key)
        REFERENCES kg.entity_mapping (identifier_id, mapping_release, status, kind, taxon_key),
    FOREIGN KEY (entity_id, kind, candidate_taxon_key) REFERENCES kg.entity (id, kind, taxon_key),
    PRIMARY KEY (identifier_id, mapping_release, entity_id)
);

CREATE INDEX mapping_reverse ON kg.entity_mapping (entity_id, mapping_release)
    WHERE entity_id IS NOT NULL;
CREATE INDEX candidate_reverse ON kg.mapping_candidate (entity_id, mapping_release);

-- Store only the canonical predicate. Its inverse is a traversal label.
CREATE TABLE kg.predicate (
    name kg.label PRIMARY KEY,
    inverse kg.label UNIQUE NOT NULL,
    is_symmetric boolean NOT NULL,
    sign_rule text NOT NULL CHECK (sign_rule IN ('none','optional','required')),
    CHECK (is_symmetric = (name = inverse)),
    UNIQUE (name, is_symmetric, sign_rule)
);
-- Both directions share a namespace, including under concurrent inserts.
CREATE TABLE kg.predicate_label (
    label kg.label PRIMARY KEY,
    predicate kg.label NOT NULL REFERENCES kg.predicate
);
CREATE FUNCTION kg.register_labels() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO kg.predicate_label VALUES (NEW.name, NEW.name);
    IF NOT NEW.is_symmetric THEN
        INSERT INTO kg.predicate_label VALUES (NEW.inverse, NEW.name);
    END IF;
    RETURN NULL;
END;
$$;
CREATE TRIGGER predicate_labels AFTER INSERT ON kg.predicate
    FOR EACH ROW EXECUTE FUNCTION kg.register_labels();
INSERT INTO kg.predicate VALUES
    ('co_expressed_with','co_expressed_with',true,'none'),
    ('co_regulated_with','co_regulated_with',true,'none'),
    ('physically_interacts_with','physically_interacts_with',true,'none'),
    ('member_of','has_member',false,'none'),
    ('context_associated_with','associated_module',false,'none'),
    ('modifies','modified_by',false,'none'),
    ('regulates','regulated_by',false,'required'),
    ('inferred_to_regulate','inferred_to_be_regulated_by',false,'optional');

CREATE TABLE kg.endpoint_rule (
    predicate kg.label REFERENCES kg.predicate,
    source_kind kg.kind NOT NULL,
    target_kind kg.kind NOT NULL,
    PRIMARY KEY (predicate, source_kind, target_kind)
);
-- This initial vocabulary keeps nested pathways, complex constituents
-- other than proteins and non-protein modifiers in staging. Extend it
-- through a reviewed revision after the source-specific mapping review.
INSERT INTO kg.endpoint_rule VALUES
    ('co_expressed_with','gene','gene'),
    ('co_regulated_with','gene','gene'),
    ('physically_interacts_with','protein','protein'),
    ('member_of','gene','module'),
    ('member_of','protein','complex'),
    ('member_of','protein','pathway'),
    ('member_of','complex','pathway'),
    ('context_associated_with','module','condition'),
    ('context_associated_with','module','phenotype'),
    ('modifies','protein','protein'),
    ('regulates','protein','protein'),
    ('regulates','protein','gene'),
    ('regulates','small_molecule','protein'),
    ('inferred_to_regulate','gene','gene'),
    ('inferred_to_regulate','protein','gene'),
    ('inferred_to_regulate','small_molecule','protein'),
    ('inferred_to_regulate','protein','protein');
-- Retain family and complex effects as such, without expanding membership.
INSERT INTO kg.endpoint_rule
SELECT p.name, s.kind::kg.kind, t.kind::kg.kind
FROM kg.predicate p
CROSS JOIN (VALUES ('complex'),('family'),('protein'),('small_molecule')) s(kind)
CROSS JOIN (VALUES ('complex'),('family'),('protein'),('gene')) t(kind)
WHERE p.name IN ('regulates','inferred_to_regulate')
  AND (s.kind IN ('complex','family') OR t.kind IN ('complex','family'));

-- Incomplete site records stay in source staging until exact qualifiers are available.
CREATE TABLE kg.assertion (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stable_id kg.label UNIQUE NOT NULL,
    predicate kg.label NOT NULL,
    source_id bigint NOT NULL,
    source_kind kg.kind NOT NULL,
    target_id bigint NOT NULL,
    target_kind kg.kind NOT NULL,
    scope_id kg.label NOT NULL,
    is_symmetric boolean NOT NULL,
    sign_rule text NOT NULL,
    sign smallint CHECK (sign IN (-1, 1)),
    mechanism kg.label,
    source_state kg.label,
    target_state kg.label,
    sequence_ref kg.label,
    residue text CHECK (residue ~ '^[A-Z]$'),
    site integer CHECK (site > 0),
    after_state kg.label,
    FOREIGN KEY (predicate, is_symmetric, sign_rule)
        REFERENCES kg.predicate (name, is_symmetric, sign_rule),
    FOREIGN KEY (predicate, source_kind, target_kind) REFERENCES kg.endpoint_rule,
    FOREIGN KEY (source_id, source_kind) REFERENCES kg.entity (id, kind),
    FOREIGN KEY (target_id, target_kind) REFERENCES kg.entity (id, kind),
    CHECK (NOT is_symmetric OR source_id < target_id OR
        (predicate = 'physically_interacts_with' AND source_id = target_id AND
         coalesce(source_state::text, '') COLLATE "C" <= coalesce(target_state::text, '') COLLATE "C")),
    CHECK (sign_rule <> 'required' OR sign IS NOT NULL),
    CHECK (sign_rule <> 'none' OR sign IS NULL),
    CHECK (CASE WHEN predicate = 'modifies'
        THEN num_nonnulls(sequence_ref, residue, site, after_state, mechanism, target_state) = 6 AND target_state <> after_state
        ELSE num_nonnulls(sequence_ref, residue, site, after_state) = 0 END),
    UNIQUE NULLS NOT DISTINCT (source_id, predicate, target_id, scope_id, sign,
        mechanism, source_state, target_state, sequence_ref, residue, site, after_state)
);
CREATE INDEX assertion_reverse ON kg.assertion (target_id, predicate, source_id);

-- Map an unchanged event in a later release to the same entity through
-- kg.identifier and kg.entity_mapping. Changed content gets a new entity.
CREATE TABLE kg.reaction (
    entity_id bigint PRIMARY KEY,
    kind kg.kind GENERATED ALWAYS AS ('reaction'::kg.kind) STORED,
    FOREIGN KEY (entity_id, kind) REFERENCES kg.entity (id, kind),
    source_release kg.label NOT NULL,
    original_id kg.label NOT NULL,
    event_type kg.label NOT NULL,
    inferred boolean NOT NULL,
    namespace kg.label NOT NULL,
    participant_count integer NOT NULL CHECK (participant_count > 0),
    revision integer NOT NULL DEFAULT 1 CHECK (revision > 0),
    UNIQUE (namespace, source_release, original_id, revision)
);

CREATE TABLE kg.participant (
    reaction_id bigint REFERENCES kg.reaction NOT NULL,
    entity_id bigint,
    kind kg.kind NOT NULL,
    FOREIGN KEY (entity_id, kind) REFERENCES kg.entity (id, kind),
    role text NOT NULL CHECK (role IN ('input','output','catalyst','regulator')),
    stoichiometry numeric CHECK (stoichiometry > 0 AND stoichiometry < 'Infinity'),
    molecular_state kg.label,
    compartment kg.label,
    identifier_id bigint,
    mapping_release kg.label,
    mapping_status text,
    CHECK ((entity_id IS NOT NULL AND num_nonnulls(identifier_id, mapping_release, mapping_status) = 0)
        OR (num_nonnulls(identifier_id, mapping_release, mapping_status) = 3
            AND (mapping_status = 'resolved') = (entity_id IS NOT NULL))),
    FOREIGN KEY (identifier_id, mapping_release, kind, mapping_status)
        REFERENCES kg.entity_mapping (identifier_id, mapping_release, kind, status),
    FOREIGN KEY (identifier_id, mapping_release, entity_id)
        REFERENCES kg.entity_mapping (identifier_id, mapping_release, entity_id),
    CHECK (kind IN ('protein','complex','small_molecule','transcript','family','gene')),
    CHECK (role <> 'catalyst' OR kind IN ('protein','complex','transcript','family'))
);
-- Crosswalk revisions and alias choice must never add participants.
CREATE UNIQUE INDEX participant_entity ON kg.participant
    (reaction_id, entity_id, role, molecular_state, compartment)
    NULLS NOT DISTINCT WHERE entity_id IS NOT NULL;
CREATE UNIQUE INDEX participant_identifier ON kg.participant
    (reaction_id, identifier_id, role, molecular_state, compartment)
    NULLS NOT DISTINCT WHERE identifier_id IS NOT NULL;
CREATE INDEX participant_event ON kg.participant (reaction_id);
CREATE INDEX participant_source ON kg.participant (identifier_id, mapping_release, reaction_id)
    WHERE identifier_id IS NOT NULL;
CREATE INDEX participant_reverse ON kg.participant (entity_id, reaction_id);

-- Correct a proposition by issuing a new stable identity. Display labels may change.
CREATE FUNCTION kg.reject_identity_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'identity is immutable' USING ERRCODE = '23514';
END;
$$;
CREATE TRIGGER immutable_entity BEFORE UPDATE OF id, stable_id, kind, taxon OR DELETE
    ON kg.entity FOR EACH ROW EXECUTE FUNCTION kg.reject_identity_change();
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY[
        'assertion', 'identifier', 'identifier_revision', 'entity_mapping', 'mapping_candidate',
        'reaction', 'participant', 'predicate', 'predicate_label', 'endpoint_rule'
    ] LOOP
        EXECUTE format('CREATE TRIGGER immutable_identity BEFORE UPDATE OR DELETE OR TRUNCATE
            ON kg.%I FOR EACH STATEMENT EXECUTE FUNCTION kg.reject_identity_change()', relation);
    END LOOP;
END;
$$;

-- A committed parent already has its complete set. No member can be
-- removed and any later addition would exceed the declared cardinality.
CREATE FUNCTION kg.check_identity_set() RETURNS trigger LANGUAGE plpgsql SET row_security = off AS $$
DECLARE
    event_id bigint;
BEGIN
    IF TG_TABLE_NAME IN ('reaction','participant') THEN
        IF TG_TABLE_NAME = 'reaction' THEN
            event_id := NEW.entity_id;
        ELSE
            event_id := NEW.reaction_id;
        END IF;
        IF NOT EXISTS (
            SELECT FROM kg.reaction r WHERE r.entity_id = event_id AND
            r.participant_count = (SELECT count(*) FROM kg.participant WHERE reaction_id = event_id)
        ) THEN
            RAISE EXCEPTION 'incomplete or extended participant set' USING ERRCODE = '23514';
        END IF;
        -- A sealed event has a single interpretation of each accession,
        -- even when the same molecule appears in several states or roles.
        IF EXISTS (
            SELECT FROM kg.participant WHERE reaction_id = event_id AND identifier_id IS NOT NULL
            GROUP BY identifier_id HAVING count(DISTINCT mapping_release) > 1
        ) THEN
            RAISE EXCEPTION 'inconsistent participant mapping' USING ERRCODE = '23514';
        END IF;
    ELSIF NOT EXISTS (
        SELECT FROM kg.entity_mapping m
        WHERE m.identifier_id = NEW.identifier_id AND m.mapping_release = NEW.mapping_release AND
            m.candidate_count = (SELECT count(*) FROM kg.mapping_candidate c
                WHERE c.identifier_id = m.identifier_id AND c.mapping_release = m.mapping_release)
    ) THEN
        RAISE EXCEPTION 'incomplete or extended candidate set' USING ERRCODE = '23514';
    END IF;
    RETURN NULL;
END;
$$;
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY['reaction','participant','entity_mapping','mapping_candidate'] LOOP
        EXECUTE format('CREATE CONSTRAINT TRIGGER complete_set AFTER INSERT ON kg.%I
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION kg.check_identity_set()', relation);
    END LOOP;
END;
$$;
