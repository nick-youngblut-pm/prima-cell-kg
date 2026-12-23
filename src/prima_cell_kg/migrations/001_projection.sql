-- Each database serves exactly one snapshot. A separate restricted job
-- controls access and availability. The loader never grants reader access.
CREATE SCHEMA projection;
CREATE SCHEMA serving;
REVOKE ALL ON SCHEMA projection, serving FROM PUBLIC;
CREATE DOMAIN projection.digest AS text CHECK (VALUE ~ '^[0-9a-f]{64}$');

CREATE TABLE projection.snapshot (
    release_id text NOT NULL UNIQUE,
    snapshot_id text PRIMARY KEY,
    source_cutoff bigint NOT NULL CHECK (source_cutoff >= 0),
    working_revision text NOT NULL,
    serving_revision text NOT NULL CHECK (serving_revision = 's001_projection'),
    vocabulary_version text NOT NULL,
    scoring_version text NOT NULL,
    audience text NOT NULL,
    purpose text NOT NULL CHECK (purpose = 'exploration'),
    access_tier text NOT NULL CHECK (access_tier = 'public_sources'),
    policy text NOT NULL,
    policy_sha256 projection.digest NOT NULL
        CHECK (policy_sha256 = encode(sha256(convert_to(policy, 'UTF8')), 'hex')),
    membership_sha256 projection.digest NOT NULL,
    member_count bigint NOT NULL CHECK (member_count >= 0),
    origin_count bigint NOT NULL CHECK (origin_count >= 0),
    reporting_count bigint NOT NULL CHECK (reporting_count >= 0),
    publication_count bigint NOT NULL CHECK (publication_count >= 0),
    UNIQUE (snapshot_id, scoring_version)
);
CREATE UNIQUE INDEX one_snapshot ON projection.snapshot ((true));

CREATE TABLE projection.membership (
    evidence_id projection.digest PRIMARY KEY,
    snapshot_id text NOT NULL REFERENCES projection.snapshot,
    rules_sha256 projection.digest NOT NULL,
    UNIQUE (evidence_id, rules_sha256),
    UNIQUE (snapshot_id, evidence_id)
);
CREATE TABLE projection.source (
    artifact_id text PRIMARY KEY,
    resource text NOT NULL,
    release_version text NOT NULL,
    file_sha256 projection.digest NOT NULL,
    terms_version bigint NOT NULL,
    decision_version bigint NOT NULL,
    terms_sha256 projection.digest NOT NULL,
    notices text[] NOT NULL,
    dataset_id text,
    accession text,
    dataset_version text,
    manifest_sha256 projection.digest,
    run_id text,
    workflow_run text,
    method_version text,
    code_revision text,
    config_sha256 projection.digest,
    container_sha256 projection.digest,
    seed bigint,
    parent_count bigint NOT NULL CHECK (parent_count >= 0),
    experiment_count bigint NOT NULL CHECK (experiment_count >= 0),
    origin_kind text NOT NULL,
    CHECK (CASE origin_kind
        WHEN 'observation' THEN run_id IS NULL AND dataset_id IS NOT NULL AND experiment_count > 0
        WHEN 'derived' THEN run_id IS NOT NULL AND experiment_count = 0
        WHEN 'reference' THEN run_id IS NULL AND experiment_count = 0
        WHEN 'reporting' THEN run_id IS NULL AND dataset_id IS NULL AND experiment_count = 0
        ELSE false
    END),
    UNIQUE (artifact_id, terms_version, decision_version)
);
CREATE TABLE projection.dependency (
    child_id text REFERENCES projection.source,
    parent_id text REFERENCES projection.source,
    PRIMARY KEY (child_id, parent_id),
    CHECK (child_id <> parent_id)
);
CREATE INDEX descendants ON projection.dependency (parent_id, child_id);
CREATE TABLE projection.experiment (
    artifact_id text REFERENCES projection.source,
    experiment_id text,
    study_id text NOT NULL,
    study_accession text NOT NULL,
    assay text NOT NULL,
    publication_status text NOT NULL,
    publications text[] NOT NULL,
    PRIMARY KEY (artifact_id, experiment_id)
);
CREATE TABLE projection.origin (
    evidence_id projection.digest REFERENCES projection.membership,
    artifact_id text,
    terms_version bigint NOT NULL,
    decision_version bigint NOT NULL,
    PRIMARY KEY (evidence_id, artifact_id),
    FOREIGN KEY (artifact_id, terms_version, decision_version)
        REFERENCES projection.source (artifact_id, terms_version, decision_version)
);
CREATE INDEX by_source ON projection.origin (artifact_id, evidence_id);

CREATE TABLE projection.reporting (
    evidence_id projection.digest REFERENCES projection.membership,
    artifact_id text,
    terms_version bigint NOT NULL,
    decision_version bigint NOT NULL,
    PRIMARY KEY (evidence_id, artifact_id),
    FOREIGN KEY (artifact_id, terms_version, decision_version)
        REFERENCES projection.source (artifact_id, terms_version, decision_version)
);
CREATE INDEX by_reporter ON projection.reporting (artifact_id, evidence_id);

CREATE TABLE projection.context (
    scope_id text PRIMARY KEY,
    context_sha256 projection.digest NOT NULL UNIQUE,
    state text NOT NULL,
    design text NOT NULL,
    sample_state text NOT NULL,
    sample_s text
);
CREATE TABLE projection.term (
    scope_id text REFERENCES projection.context,
    dimension text,
    state text NOT NULL,
    normalized text,
    PRIMARY KEY (scope_id, dimension)
);
CREATE TABLE projection.entity (
    entity_id text PRIMARY KEY,
    kind text NOT NULL,
    taxon bigint CHECK (taxon > 0),
    CHECK (kind NOT IN ('gene','transcript','protein') OR taxon IS NOT NULL),
    UNIQUE (entity_id, kind)
);
CREATE TABLE projection.component (
    scope_id text REFERENCES projection.context,
    component_no bigint,
    modality text NOT NULL,
    entity text NOT NULL REFERENCES projection.entity,
    action_state text NOT NULL,
    action text,
    dose_state text NOT NULL,
    dose text,
    unit text,
    onset_state text NOT NULL,
    onset_s text,
    duration_state text NOT NULL,
    duration_s text,
    order_state text NOT NULL,
    step bigint,
    PRIMARY KEY (scope_id, component_no)
);
CREATE TABLE projection.assertion (
    assertion_id text PRIMARY KEY,
    scope_id text NOT NULL REFERENCES projection.context,
    predicate text NOT NULL,
    is_symmetric boolean NOT NULL,
    source_id text NOT NULL,
    source_kind text NOT NULL,
    target_id text NOT NULL,
    target_kind text NOT NULL,
    sign bigint CHECK (sign IN (-1, 1)),
    mechanism text,
    source_state text,
    target_state text,
    sequence_ref text,
    residue text,
    site bigint,
    after_state text,
    FOREIGN KEY (source_id, source_kind) REFERENCES projection.entity (entity_id, kind),
    FOREIGN KEY (target_id, target_kind) REFERENCES projection.entity (entity_id, kind)
);
CREATE INDEX outgoing ON projection.assertion (source_id, predicate, scope_id);
CREATE INDEX incoming ON projection.assertion (target_id, predicate, scope_id);

CREATE TABLE projection.evidence (
    evidence_id projection.digest PRIMARY KEY REFERENCES projection.membership,
    assertion_id text NOT NULL REFERENCES projection.assertion,
    artifact_id text NOT NULL,
    reporting_id text NOT NULL,
    locator text NOT NULL,
    source_form text NOT NULL,
    study_design text NOT NULL,
    method text NOT NULL,
    epistemic_status text NOT NULL,
    quality_rule text NOT NULL,
    quality_assessment text NOT NULL CHECK (quality_assessment IN ('pass','fail','unavailable')),
    sample_size bigint CHECK (sample_size > 0),
    experiment_ids text[] NOT NULL,
    CHECK ((independence = 'traceable') = (cardinality(experiment_ids) > 0)),
    CHECK (cardinality(experiment_ids) <= 1000),
    stance text NOT NULL CHECK (stance IN ('support','opposition','qualified_null','inconclusive')),
    ci_low text,
    ci_high text,
    margin_low text,
    margin_high text,
    readout text NOT NULL,
    conditions text NOT NULL,
    grouping_rule text NOT NULL,
    grouping_reason text NOT NULL,
    independence text NOT NULL CHECK (independence IN ('traceable','publication_only','unknown')),
    publication text,
    mapping_sha256 projection.digest NOT NULL,
    adapter_sha256 projection.digest NOT NULL,
    rules_sha256 projection.digest NOT NULL,
    FOREIGN KEY (evidence_id, rules_sha256) REFERENCES projection.membership (evidence_id, rules_sha256),
    FOREIGN KEY (evidence_id, reporting_id) REFERENCES projection.reporting,
    FOREIGN KEY (evidence_id, artifact_id) REFERENCES projection.origin
);
CREATE INDEX by_assertion ON projection.evidence (assertion_id, evidence_id);

CREATE TABLE projection.consensus (
    snapshot_id text,
    assertion_id text REFERENCES projection.assertion,
    scoring_version text,
    captures_opposition text NOT NULL CHECK (captures_opposition = 'unknown'),
    captures_qualified_null text NOT NULL CHECK (captures_qualified_null = 'unknown'),
    input_sha256 projection.digest NOT NULL,
    input_count bigint NOT NULL CHECK (input_count > 0),
    support bigint NOT NULL CHECK (support >= 0),
    opposition bigint NOT NULL CHECK (opposition >= 0),
    qualified_null bigint NOT NULL CHECK (qualified_null >= 0),
    unresolved bigint NOT NULL CHECK (unresolved >= 0),
    inconclusive bigint NOT NULL CHECK (inconclusive >= 0),
    unknown_origin bigint NOT NULL CHECK (unknown_origin >= 0),
    overlapping bigint NOT NULL CHECK (overlapping >= 0),
    excluded bigint NOT NULL CHECK (excluded >= 0),
    PRIMARY KEY (snapshot_id, assertion_id, scoring_version),
    FOREIGN KEY (snapshot_id, scoring_version) REFERENCES projection.snapshot (snapshot_id, scoring_version),
    CHECK (support + opposition + qualified_null + unresolved + inconclusive
           + unknown_origin + overlapping + excluded <= input_count),
    eligible bigint GENERATED ALWAYS AS
        (support + opposition + qualified_null + unresolved + inconclusive) STORED,
    informative bigint GENERATED ALWAYS AS (support + opposition + qualified_null) STORED,
    voting bigint GENERATED ALWAYS AS (support + opposition + qualified_null + unresolved) STORED,
    status text GENERATED ALWAYS AS ('descriptive'::text) STORED,
    replication text GENERATED ALWAYS AS
        (CASE WHEN support + opposition + qualified_null < 2 THEN 'unassessed'
              ELSE 'multiple_estimates' END) STORED
);
CREATE TABLE projection.consensus_input (
    snapshot_id text,
    assertion_id text,
    scoring_version text,
    evidence_id projection.digest REFERENCES projection.evidence,
    group_id projection.digest,
    stance text CHECK (stance IN ('support','opposition','qualified_null','inconclusive')),
    outcome text NOT NULL CHECK (outcome IN
        ('support','opposition','qualified_null','unresolved','inconclusive',
         'unknown_origin','overlapping','excluded','comparison_only')),
    PRIMARY KEY (snapshot_id, assertion_id, scoring_version, evidence_id),
    FOREIGN KEY (snapshot_id, assertion_id, scoring_version) REFERENCES projection.consensus,
    FOREIGN KEY (snapshot_id, evidence_id) REFERENCES projection.membership (snapshot_id, evidence_id),
    CHECK ((group_id IS NULL) = (outcome IN ('unknown_origin','overlapping','excluded','comparison_only'))),
    CHECK ((stance IS NULL) = (group_id IS NULL)),
    CHECK (stance IS NULL OR stance IN ('inconclusive', outcome) OR outcome = 'unresolved')
);
CREATE INDEX input_by_member ON projection.consensus_input (evidence_id);

-- OFFSET prevents automatic view updates. Consumers receive only selected
-- view grants from the separate provisioner after verification.
CREATE VIEW serving.snapshot AS SELECT * FROM projection.snapshot OFFSET 0;
CREATE VIEW serving.relationship AS
SELECT c.*, a.scope_id, s.state AS scope_state, a.predicate, a.is_symmetric,
       a.source_id, a.source_kind, x.taxon AS source_taxon,
       a.target_id, a.target_kind, y.taxon AS target_taxon,
       a.sign, a.mechanism, a.source_state, a.target_state,
       a.sequence_ref, a.residue, a.site, a.after_state,
       support::numeric / nullif(voting, 0) AS support_fraction,
       opposition::numeric / nullif(voting, 0) AS opposition_fraction,
       qualified_null::numeric / nullif(voting, 0) AS qualified_null_fraction,
       unresolved::numeric / nullif(voting, 0) AS unresolved_fraction
FROM projection.consensus c JOIN projection.assertion a USING (assertion_id)
JOIN projection.context s USING (scope_id)
JOIN projection.entity x ON x.entity_id = a.source_id
JOIN projection.entity y ON y.entity_id = a.target_id;
CREATE VIEW serving.evidence AS
SELECT i.snapshot_id, i.assertion_id AS claim_id, i.group_id, i.stance AS relative_stance,
       i.outcome, e.*
FROM projection.consensus_input i JOIN projection.evidence e USING (evidence_id);
CREATE VIEW serving.reporting AS
SELECT r.evidence_id, s.artifact_id, s.resource, s.release_version, s.file_sha256,
       s.terms_version, s.decision_version, s.terms_sha256, s.notices
FROM projection.reporting r JOIN projection.source s USING (artifact_id);
CREATE VIEW serving.lineage AS
SELECT o.evidence_id, s.*, e.experiment_id, e.study_id, e.study_accession,
       e.assay, e.publication_status, e.publications,
       v.independence = 'traceable' AND e.experiment_id IS NOT NULL AND
       e.experiment_id = ANY(v.experiment_ids)
           AS selected_experiment
FROM projection.origin o JOIN projection.source s USING (artifact_id)
LEFT JOIN projection.experiment e USING (artifact_id)
JOIN projection.evidence v ON v.evidence_id = o.evidence_id;
CREATE VIEW serving.dependency AS SELECT * FROM projection.dependency OFFSET 0;
CREATE VIEW serving.context AS SELECT * FROM projection.context OFFSET 0;
CREATE VIEW serving.term AS SELECT * FROM projection.term OFFSET 0;
CREATE VIEW serving.component AS
SELECT c.*, e.kind AS entity_kind, e.taxon AS entity_taxon
FROM projection.component c JOIN projection.entity e ON e.entity_id = c.entity;
REVOKE ALL ON ALL TABLES IN SCHEMA projection, serving FROM PUBLIC;
