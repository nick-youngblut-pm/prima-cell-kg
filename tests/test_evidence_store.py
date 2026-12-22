import psycopg
import pytest

from prima_cell_kg.context import install_context, store_context
from prima_cell_kg.evidence import Stance, group_reports, install_evidence, load_reports
from prima_cell_kg.identity import install_identity
from prima_cell_kg.lineage import install_lineage
from prima_cell_kg.schema import ensure_working, upgrade, verify_revision
from tests.test_lineage import derived, populate, release

pytestmark = pytest.mark.postgres


def test_observation_units(db: psycopg.Connection[tuple[object, ...]]) -> None:
    db.execute("SET LOCAL statement_timeout = '5s'")
    populate(db)
    with pytest.raises(RuntimeError, match="evidence revision"):
        load_reports(db, frozenset({"absent"}))
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    store_context(db, "rest", terms={"taxon": "toy", "cell_line": "line_one"})
    release(db, "pool", "a", "b")
    derived(db, "pool")
    release(db, "paper-source")
    release(db, "observations")
    db.execute("""
        INSERT INTO kg.artifact(stable_id,origin_kind,experiment_count)
        VALUES ('paper-source','reference',0);
        INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        SELECT 'observations',id,2 FROM kg.dataset_version WHERE stable_id='b';
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='observations' AND e.stable_id IN ('b','c')
    """)
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    install_evidence(db)
    for install in (
        install_identity,
        install_context,
        install_lineage,
        install_evidence,
    ):
        install(db)
    with pytest.raises(RuntimeError, match="downgrade"):
        upgrade(db, "working", "w005_lineage")
    with pytest.raises(RuntimeError, match="minimum"):
        ensure_working(db, "unknown")
    with db.transaction(force_rollback=True):
        db.execute("UPDATE public.alembic_working SET version_num='unpackaged'")
        with pytest.raises(RuntimeError):
            install_evidence(db)
    verify_revision(db, "working", "w006_evidence")
    db.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('alpha','protein',1,'alpha'),('beta','protein',1,'beta');
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,sign)
        VALUES ('up','regulates',1,'protein',2,'protein','rest',false,'required',1);
        INSERT INTO kg.assertion_artifact
        SELECT 1,a.id,report, CASE WHEN report='repeat' THEN 'digest' ELSE 'atlas' END FROM (VALUES
            ('pool','combined'),('a','original'),('mirror','repeat'),('b','second'),('c','contrary'),
            ('paper-source','citation'),('d','precise'),('e','weak')
        ) AS source(origin,report)
        JOIN kg.artifact a ON a.stable_id=origin;
        INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
            source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,stance,
            readout,conditions,grouping_rule,grouping_reason,independence,publication_id,experiment_ids)
        SELECT locator,assertion_id,artifact_id,locator,reporting_id,
            'database','observational','panel','observed','baseline','pass',
            CASE WHEN locator='contrary' THEN 'opposition' ELSE 'support' END,
            'activity','rest','exact-observations-v1','source match',
            CASE WHEN locator='citation' THEN 'publication_only' ELSE 'traceable' END,
            CASE WHEN locator='citation' THEN (SELECT id FROM kg.publication WHERE stable_id='p2') END,
            CASE WHEN locator='combined' THEN ARRAY['a','b'] ELSE '{}' END
        FROM kg.assertion_artifact WHERE locator NOT IN ('precise','weak');
    """)
    assert db.execute("""
        SELECT a.origin_kind,a.experiment_count,e.experiment_ids,p.stable_id
        FROM kg.evidence e JOIN kg.artifact a ON a.id=e.artifact_id
        JOIN kg.publication p ON p.id=e.publication_id WHERE e.stable_id='citation'
    """).fetchone() == ("reference", 0, [], "p2")
    _check_experiment_selection(db)
    second_release = """
        INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
            source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,stance,
            readout,conditions,grouping_rule,grouping_reason,independence)
        SELECT 'reprint',assertion_id,artifact_id,locator,'digest',source_form,
            study_design,method,epistemic_status,quality_rule,quality_assessment,stance,
            readout,conditions,grouping_rule,grouping_reason,independence
        FROM kg.evidence WHERE stable_id='original'
    """
    with pytest.raises(psycopg.errors.ForeignKeyViolation), db.transaction():
        db.execute(second_release)
    db.execute("""
        INSERT INTO kg.assertion_artifact
        SELECT assertion_id,artifact_id,locator,'digest'
        FROM kg.assertion_artifact WHERE locator='original'
    """)
    db.execute(second_release)
    assert db.execute("""
        SELECT reporting_id, stable_id FROM kg.evidence WHERE locator='original'
        ORDER BY reporting_id
    """).fetchall() == [("atlas", "original"), ("digest", "reprint")]
    editions = load_reports(db, frozenset({"original", "reprint"}))
    assert len(group_reports(list(editions.values())).groups) == 1
    null_sql = """
        INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
            source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,stance,
            readout,conditions,grouping_rule,grouping_reason,independence,
            ci_low,ci_high,margin_low,margin_high)
        SELECT locator,assertion_id,artifact_id,locator,reporting_id,
            'database','observational','panel','observed','baseline','pass',%s,
            'activity','rest','exact-observations-v1','source match','traceable',
            %s,%s,-0.1,0.1
        FROM kg.assertion_artifact WHERE locator=%s
    """
    with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
        db.execute(null_sql, ("qualified_null", -0.4, 0.6, "weak"))
    db.execute(null_sql, ("inconclusive", -0.4, 0.6, "weak"))
    db.execute(null_sql, ("qualified_null", -0.04, 0.06, "precise"))
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    ids = frozenset(
        {"original", "repeat", "second", "contrary", "citation", "weak", "precise"}
    )
    reports = load_reports(db, ids)
    result = group_reports(list(reports.values()))
    assert result.unknown == ("citation",)
    assert result.groups[0].reports == ("original", "repeat")
    assert [g.stance for g in result.groups] == [
        Stance.SUPPORT,
        Stance.SUPPORT,
        Stance.OPPOSITION,
        Stance.NULL,
        Stance.INCONCLUSIVE,
    ]
    with_pool = load_reports(db, ids | {"combined"})
    assert with_pool["combined"].units == {"s1", "s2"}
    combined = group_reports(list(with_pool.values()))
    assert combined.groups == result.groups
    assert combined.overlapping == ("combined",)
    with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
        db.execute("DELETE FROM kg.evidence WHERE stable_id='combined'")
    with pytest.raises(ValueError, match="selection exceeds limit"):
        load_reports(db, frozenset(str(i) for i in range(10_001)))
    with pytest.raises(ValueError, match="missing"):
        load_reports(db, ids | {"absent"})

    db.execute("""
        CREATE ROLE evidence_reader NOLOGIN;
        GRANT USAGE ON SCHEMA kg TO evidence_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA kg TO evidence_reader;
        GRANT SELECT ON public.alembic_working TO evidence_reader;
        ALTER TABLE kg.derivation ENABLE ROW LEVEL SECURITY;
        CREATE POLICY partial ON kg.derivation USING (false);
        SET LOCAL ROLE evidence_reader
    """)
    with pytest.raises(ValueError, match="visibility"):
        load_reports(db, ids)


def _check_experiment_selection(db: psycopg.Connection[tuple[object, ...]]) -> None:
    db.execute("""
        INSERT INTO kg.assertion_artifact
        SELECT 1,a.id,locator,'atlas' FROM kg.artifact a,
            unnest(ARRAY['left','right','pooled','rejected','unassessed']) AS locator
        WHERE a.stable_id='observations'
    """)
    statement = """
        INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
            source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,
            stance,readout,conditions,grouping_rule,grouping_reason,independence,
            experiment_ids,sample_size)
        SELECT locator,assertion_id,artifact_id,locator,reporting_id,
            'database','observational','panel','observed','baseline',%s,
            CASE WHEN locator='right' THEN 'opposition' ELSE 'support' END,
            'activity','rest','exact-observations-v1','selected',%s,%s::text[],%s
        FROM kg.assertion_artifact WHERE locator=%s
    """
    for ids in ([], ["a"], ["b", "b"], ["c", "b"], ["b", "x"]):
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute(statement, ("pass", "traceable", ids, 1, "left"))
    for assessment, independence, size in (
        ("unrecognized", "traceable", 1),
        ("pass", "unknown", 1),
        ("pass", "traceable", 0),
    ):
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute(statement, (assessment, independence, ["b"], size, "left"))
    for row in (
        ("pass", "traceable", ["b"], 1, "left"),
        ("pass", "traceable", ["c"], 1, "right"),
        ("pass", "traceable", ["b", "c"], 2, "pooled"),
        ("fail", "traceable", ["b"], 1, "rejected"),
        ("unavailable", "unknown", list[str](), None, "unassessed"),
    ):
        db.execute(statement, row)
    assert db.execute("""
        SELECT stable_id, quality_assessment, sample_size, experiment_ids
        FROM kg.evidence WHERE stable_id IN ('left','rejected','unassessed')
        AND quality_rule='baseline' ORDER BY stable_id
    """).fetchall() == [
        ("left", "pass", 1, ["b"]),
        ("rejected", "fail", 1, ["b"]),
        ("unassessed", "unavailable", None, []),
    ]
    reports = load_reports(db, frozenset({"left", "right", "pooled"}))
    assert reports["pooled"].units == {"s2", "s3"}
    grouped = group_reports(list(reports.values()))
    assert [(g.units, g.stance) for g in grouped.groups] == [
        (("s2",), Stance.SUPPORT),
        (("s3",), Stance.OPPOSITION),
    ]
    assert grouped.overlapping == ("pooled",)
