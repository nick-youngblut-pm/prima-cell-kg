"""Fixed export allowlist, in foreign key order. All identifiers are stable."""

from dataclasses import dataclass
from typing import LiteralString

# Only snapshot-bound rows may reach the serving database. Avoid mutable
# aliases and unbound annotations, even on an otherwise eligible entity.
_SELECTION = """
WITH selected AS (SELECT * FROM kg.snapshot WHERE snapshot_id = %s),
members AS (
    SELECT e.* FROM selected JOIN kg.snapshot_membership m USING (snapshot_id)
    JOIN kg.evidence e ON e.stable_id = m.evidence_id
), claims AS (
    SELECT a.* FROM kg.assertion a WHERE a.id IN (SELECT assertion_id FROM members)
), scopes AS (
    SELECT c.* FROM kg.context c WHERE c.stable_id IN (SELECT scope_id FROM claims)
), origins AS (
    SELECT o.* FROM selected JOIN kg.snapshot_origin o USING (snapshot_id)
), reporting AS (
    SELECT r.* FROM selected JOIN kg.snapshot_reporting r USING (snapshot_id)
), pins AS (
    SELECT artifact_id, terms_version, decision_version FROM origins
    UNION
    SELECT artifact_id, terms_version, decision_version FROM reporting
), dependencies AS (
    SELECT DISTINCT s.artifact_id AS child_id, unnest(s.upstream_ids) AS parent_id
    FROM pins JOIN public.source_release s USING (artifact_id)
), sources AS (
    SELECT a.* FROM kg.artifact a WHERE a.stable_id IN (SELECT artifact_id FROM origins)
), papers AS (
    SELECT x.experiment_id, p.identifier FROM selected
    JOIN kg.snapshot_publication x USING (snapshot_id)
    JOIN kg.publication p ON p.id = x.publication_id
)
"""


@dataclass(frozen=True)
class Table:
    name: str
    columns: str
    select: LiteralString

    @property
    def query(self) -> LiteralString:
        return _SELECTION + self.select


# Unconstrained PostgreSQL numerics use lossless decimal strings. Counts,
# flags, ordinals and lists have distinct physical types even on empty sets.
INTEGERS = frozenset(
    [
        "taxon",
        "sample_size",
        "source_cutoff",
        "member_count",
        "origin_count",
        "reporting_count",
        "publication_count",
        "terms_version",
        "decision_version",
        "seed",
        "parent_count",
        "experiment_count",
        "component_no",
        "step",
        "sign",
        "site",
        "input_count",
        "support",
        "opposition",
        "qualified_null",
        "unresolved",
        "inconclusive",
        "unknown_origin",
        "overlapping",
        "excluded",
    ]
)
LISTS = {"notices", "publications", "experiment_ids"}

TABLES = (
    Table(
        "snapshot",
        """release_id snapshot_id source_cutoff working_revision serving_revision
        vocabulary_version scoring_version audience purpose access_tier policy
        policy_sha256 membership_sha256 member_count origin_count reporting_count publication_count""",
        """SELECT s.release_id, s.snapshot_id, r.source_cutoff, r.working_revision,
               %s::text, %s::text, r.scoring_version, s.audience, s.purpose,
               s.access_tier, %s::text, s.policy_sha256, s.membership_sha256,
               s.member_count, s.origin_count, s.reporting_count, s.publication_count
           FROM selected s JOIN kg.release r USING (release_id)
           WHERE r.status = 'unpublished'""",
    ),
    Table(
        "membership",
        "evidence_id snapshot_id rules_sha256",
        """SELECT m.evidence_id, m.snapshot_id, m.rules_sha256
           FROM selected JOIN kg.snapshot_membership m USING (snapshot_id)""",
    ),
    Table(
        "source",
        """artifact_id resource release_version file_sha256 terms_version decision_version
        terms_sha256 notices dataset_id accession dataset_version manifest_sha256 run_id
        workflow_run method_version code_revision config_sha256 container_sha256 seed
        parent_count experiment_count origin_kind""",
        """SELECT s.artifact_id, s.resource, s.release_version, s.file_sha256,
               o.terms_version, o.decision_version, t.terms_sha256, d.notices::text[],
               v.stable_id, v.accession, v.version, v.manifest_sha256, r.stable_id,
               r.workflow_run, r.method_version, r.code_revision, r.config_sha256,
               r.container_sha256, r.seed,
               (SELECT count(*) FROM dependencies WHERE child_id = s.artifact_id),
               coalesce(a.experiment_count, 0), coalesce(a.origin_kind, 'reporting')
           FROM pins o JOIN public.source_release s USING (artifact_id)
           JOIN public.terms_observation t USING (artifact_id, terms_version)
           JOIN public.license_decision d USING (artifact_id, terms_version, decision_version)
           LEFT JOIN sources a ON a.stable_id = o.artifact_id
           LEFT JOIN kg.dataset_version v ON v.id = a.dataset_version_id
           LEFT JOIN kg.analysis_run r ON r.id = a.run_id""",
    ),
    Table(
        "dependency",
        "child_id parent_id",
        "SELECT child_id, parent_id FROM dependencies",
    ),
    Table(
        "experiment",
        """artifact_id experiment_id study_id study_accession assay
        publication_status publications""",
        """SELECT a.stable_id, e.stable_id, s.stable_id, s.accession, e.assay,
               CASE WHEN EXISTS (SELECT FROM papers WHERE experiment_id = e.id)
                   THEN 'linked' ELSE e.initial_publication_status END,
               ARRAY(SELECT identifier::text FROM papers
                     WHERE experiment_id = e.id ORDER BY identifier COLLATE "C")
           FROM sources a JOIN kg.artifact_experiment ae ON ae.artifact_id = a.id
           JOIN kg.experiment e ON e.id = ae.experiment_id
           JOIN kg.study s ON s.id = e.study_id""",
    ),
    Table(
        "origin",
        "evidence_id artifact_id terms_version decision_version",
        "SELECT evidence_id, artifact_id, terms_version, decision_version FROM origins",
    ),
    Table(
        "reporting",
        "evidence_id artifact_id terms_version decision_version",
        "SELECT evidence_id, artifact_id, terms_version, decision_version FROM reporting",
    ),
    Table(
        "context",
        "scope_id context_sha256 state design sample_state sample_s",
        """SELECT stable_id, encode(digest, 'hex'), state, design, sample_state,
                  sample_s::text FROM scopes""",
    ),
    Table(
        "term",
        "scope_id dimension state normalized",
        """SELECT c.stable_id, t.dimension, t.state, t.normalized FROM scopes c
           JOIN kg.context_term t ON t.context_id = c.id""",
    ),
    Table(
        "entity",
        "entity_id kind taxon",
        """SELECT e.stable_id, e.kind, e.taxon FROM kg.entity e
           WHERE e.id IN (SELECT source_id FROM claims UNION SELECT target_id FROM claims)
              OR e.stable_id IN (SELECT x.entity FROM scopes c
                                 JOIN kg.context_component x ON x.context_id = c.id)""",
    ),
    Table(
        "component",
        """scope_id component_no modality entity action_state action dose_state dose unit onset_state
        onset_s duration_state duration_s order_state step""",
        """SELECT c.stable_id, row_number() OVER (PARTITION BY c.id ORDER BY
               (to_jsonb(x) - 'context_id' - 'id')::text COLLATE "C"),
               x.modality, x.entity, x.action_state, x.action, x.dose_state, x.dose::text, x.unit,
               x.onset_state, x.onset_s::text, x.duration_state, x.duration_s::text,
               x.order_state, x.step
           FROM scopes c JOIN kg.context_component x ON x.context_id = c.id""",
    ),
    Table(
        "assertion",
        """assertion_id scope_id predicate is_symmetric source_id source_kind target_id
        target_kind sign mechanism source_state target_state sequence_ref residue site after_state""",
        """SELECT a.stable_id, a.scope_id, a.predicate, a.is_symmetric, x.stable_id,
               a.source_kind, y.stable_id, a.target_kind, a.sign, a.mechanism,
               a.source_state, a.target_state, a.sequence_ref, a.residue, a.site, a.after_state
           FROM claims a JOIN kg.entity x ON x.id = a.source_id
           JOIN kg.entity y ON y.id = a.target_id""",
    ),
    Table(
        "evidence",
        """evidence_id assertion_id artifact_id reporting_id locator source_form study_design method
        epistemic_status quality_rule quality_assessment sample_size experiment_ids stance ci_low ci_high margin_low margin_high readout
        conditions grouping_rule grouping_reason independence publication mapping_sha256
        adapter_sha256 rules_sha256""",
        """SELECT e.stable_id, a.stable_id, f.stable_id, e.reporting_id, e.locator, e.source_form,
               e.study_design, e.method, e.epistemic_status, e.quality_rule,
               e.quality_assessment, e.sample_size, e.experiment_ids, e.stance,
               e.ci_low::text, e.ci_high::text, e.margin_low::text, e.margin_high::text,
               e.readout, e.conditions, e.grouping_rule, e.grouping_reason, e.independence,
               p.identifier, b.mapping_sha256, b.adapter_sha256, b.rules_sha256
           FROM members e JOIN claims a ON a.id = e.assertion_id
           JOIN sources f ON f.id = e.artifact_id
           JOIN kg.admission_change h ON h.evidence_id = e.stable_id
           JOIN kg.admission_batch b ON b.id = h.batch_id
           LEFT JOIN kg.publication p ON p.id = e.publication_id""",
    ),
    Table(
        "consensus",
        """snapshot_id assertion_id scoring_version captures_opposition captures_qualified_null input_sha256 input_count support
        opposition qualified_null unresolved inconclusive unknown_origin overlapping excluded""",
        """SELECT c.snapshot_id, c.assertion_id, c.scoring_version, c.captures_opposition, c.captures_qualified_null, c.input_sha256,
               c.input_count, c.support, c.opposition, c.qualified_null, c.unresolved,
               c.inconclusive, c.unknown_origin, c.overlapping, c.excluded
           FROM selected JOIN kg.consensus_fraction c USING (snapshot_id)""",
    ),
    Table(
        "consensus_input",
        "snapshot_id assertion_id scoring_version evidence_id group_id stance outcome",
        """SELECT i.snapshot_id, i.assertion_id, i.scoring_version, i.evidence_id,
                  i.group_id, i.stance, i.outcome
           FROM selected JOIN kg.consensus_input i USING (snapshot_id)""",
    ),
    # Added in s002. Keep it last so that s001 artifacts use a prefix.
    Table(
        "technical",
        "evidence_id technical_id confounded",
        """SELECT e.stable_id, t.stable_id, t.confounded
           FROM members e JOIN kg.technical_context t ON t.id = e.technical_id""",
    ),
)
