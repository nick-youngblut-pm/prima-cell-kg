from decimal import Decimal

import psycopg
import pytest

from prima_cell_kg import evidence
from prima_cell_kg.context import install_context, store_context
from prima_cell_kg.evidence import Stance, group_reports, install_evidence, load_reports
from prima_cell_kg.identity import install_identity
from prima_cell_kg.lineage import install_lineage
from prima_cell_kg.schema import Database, ensure_working, upgrade, verify_revision
from tests.test_evidence import ACTIVATION, INHIBITION
from tests.test_lineage import derived, populate, release

pytestmark = pytest.mark.postgres


@pytest.fixture
def prepared(db: Database) -> Database:
    db.execute("SET LOCAL statement_timeout = '5s'")
    populate(db)
    with pytest.raises(RuntimeError, match="evidence revision"):
        load_reports(db, frozenset({"absent"}))
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    store_context(db, "rest", terms={"taxon": "toy", "cell_line": "line_one"})
    store_context(db, "no-dimensions", state="unknown")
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
    db.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('alpha','protein',1,'alpha'),('beta','protein',1,'beta');
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,sign)
        VALUES ('up','regulates',1,'protein',2,'protein','rest',false,'required',1);
    """)
    return db


def test_observation_units(prepared: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    db = prepared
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
    bounds = db.execute("""
        SELECT ci_low,ci_high,margin_low,margin_high FROM kg.evidence WHERE stable_id='precise'
    """).fetchone()
    assert bounds is not None
    low, high, left, right = bounds
    assert isinstance(low, Decimal) and isinstance(high, Decimal)
    assert isinstance(left, Decimal) and isinstance(right, Decimal)
    assert (
        evidence.classify(
            ACTIVATION,
            ACTIVATION,
            exclusive=True,
            null_interval=(low, high),
            equivalence=(left, right),
        )
        == Stance.NULL
    )
    state = db.execute(
        "SELECT state FROM kg.context WHERE stable_id='no-dimensions'"
    ).fetchone()
    assert state is not None
    exclusive = state[0] == "specified"
    assert state == ("unknown",)
    assert evidence.classify(ACTIVATION, INHIBITION, exclusive=exclusive) is None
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
    with monkeypatch.context() as patch:
        patch.setattr(evidence, "_MAX_SAMPLE_ROWS", 2)
        assert load_reports(db, frozenset({"combined"}))["combined"].units == {
            "s1",
            "s2",
        }
        with pytest.raises(ValueError, match="sample rows"):
            load_reports(db, frozenset({"combined", "original"}))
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


def _check_experiment_selection(db: Database) -> None:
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


def _attach(db: Database, name: str) -> None:
    db.execute(
        """INSERT INTO kg.assertion_artifact
           SELECT 1,id,stable_id,'atlas' FROM kg.artifact WHERE stable_id=%s""",
        (name,),
    )


def _pin(db: Database, name: str, *experiments: str) -> None:
    row = db.execute(
        """INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
            source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,
            stance,readout,conditions,grouping_rule,grouping_reason,independence,experiment_ids)
           SELECT locator,assertion_id,artifact_id,locator,reporting_id,
            'database','observational','panel','observed','baseline','pass','support',
            'activity','rest','exact-observations-v1','selected','traceable',%s::text[]
           FROM kg.assertion_artifact WHERE locator=%s RETURNING stable_id""",
        (list(experiments), name),
    ).fetchone()
    assert row == (name,)


def test_deferred_links_are_complete_before_selection(prepared: Database) -> None:
    db = prepared
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    release(db, "unfinished")
    db.execute("""
        INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        SELECT 'unfinished',id,2 FROM kg.dataset_version WHERE stable_id='b';
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='unfinished' AND e.stable_id='b'
    """)
    release(db, "copy", "unfinished")
    derived(db, "copy")
    for name in ("unfinished", "copy"):
        _attach(db, name)
        for selection in ((), ("b",)):
            with (
                pytest.raises(psycopg.errors.CheckViolation, match="incomplete"),
                db.transaction(),
            ):
                _pin(db, name, *selection)
    db.execute("""
        INSERT INTO kg.experiment(stable_id,study_id,assay,sample_count)
        SELECT 'pending',id,'test',1 FROM kg.study WHERE stable_id='two';
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='unfinished' AND e.stable_id='pending'
    """)
    with (
        pytest.raises(psycopg.errors.CheckViolation, match="incomplete"),
        db.transaction(),
    ):
        _pin(db, "copy", "b")
    db.execute("""
        INSERT INTO kg.experiment_sample
        SELECT e.id,s.id,e.study_id FROM kg.experiment e,kg.sample s
        WHERE e.stable_id='pending' AND s.stable_id='s3'
    """)
    with pytest.raises(psycopg.errors.CheckViolation, match="select"), db.transaction():
        _pin(db, "copy")
    _pin(db, "copy", "pending")
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    assert load_reports(db, frozenset({"copy"}))["copy"].units == {"s3"}


def test_ancestry_limits(prepared: Database) -> None:
    db = prepared
    db.execute("""
        INSERT INTO public.source_release
            (artifact_id,resource,release_version,file_sha256,file_url,file_retrieved_at,
             partition_name,upstream_ids,lineage_complete)
        SELECT 'ref-'||i,'ref-'||i,'v1',repeat('a',64),'https://example.org/ref',
               now(),'public','{}',true FROM generate_series(1,999) AS i;
        INSERT INTO kg.artifact(stable_id,experiment_count,origin_kind)
        SELECT 'ref-'||i,0,'reference' FROM generate_series(1,999) AS i
    """)
    for count in (1000, 1001):
        name = f"ancestors-{count}"
        release(db, name, "a", *(f"ref-{i}" for i in range(1, count - 1)))
        derived(db, name)
        _attach(db, name)
    _pin(db, "ancestors-1000")
    with (
        pytest.raises(psycopg.errors.CheckViolation, match="exceeds limit"),
        db.transaction(),
    ):
        _pin(db, "ancestors-1001")
    assert load_reports(db, frozenset({"ancestors-1000"}))["ancestors-1000"].units == {
        "s1"
    }


def test_distinct_experiment_limits(prepared: Database) -> None:
    db = prepared
    db.execute("""
        SET CONSTRAINTS ALL DEFERRED;
        INSERT INTO kg.experiment(stable_id,study_id,assay,sample_count)
        SELECT 'trial-'||i,id,'test',1 FROM kg.study, generate_series(1,1001) AS i
        WHERE stable_id='one';
        INSERT INTO kg.experiment_sample
        SELECT e.id,s.id,e.study_id FROM kg.experiment e, kg.sample s
        WHERE e.stable_id LIKE 'trial-%' AND s.stable_id='s1'
    """)
    for count in (1000, 1001):
        name = f"panel-{count}"
        release(db, name)
        db.execute(
            """INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
                      SELECT %s,id,%s FROM kg.dataset_version WHERE stable_id='a'""",
            (name, count),
        )
        db.execute(
            """INSERT INTO kg.artifact_experiment
                      SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
                      WHERE a.stable_id=%s AND e.stable_id LIKE 'trial-%%'
                      ORDER BY e.id LIMIT %s""",
            (name, count),
        )
        _attach(db, name)
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    _pin(db, "panel-1000", "trial-1")
    with (
        pytest.raises(psycopg.errors.CheckViolation, match="exceeds limit"),
        db.transaction(),
    ):
        _pin(db, "panel-1001", "trial-1")


def test_unresolved_link_inside_one_statement(prepared: Database) -> None:
    db = prepared
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    release(db, "in-flight")
    db.execute("""
        INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        SELECT 'in-flight',id,2 FROM kg.dataset_version WHERE stable_id='b';
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='in-flight' AND e.stable_id='b'
    """)
    _attach(db, "in-flight")
    # The second link exists before evidence insertion. Its target experiment
    # would appear later in the same statement, in time for the FK check.
    for selection in (list[str](), ["b"]):
        with (
            pytest.raises(psycopg.errors.CheckViolation, match="incomplete"),
            db.transaction(),
        ):
            db.execute(
                """
                WITH link AS (
                    INSERT INTO kg.artifact_experiment
                    SELECT id,-1 FROM kg.artifact WHERE stable_id='in-flight'
                    RETURNING artifact_id,experiment_id
                ), pinned AS (
                    INSERT INTO kg.evidence(stable_id,assertion_id,artifact_id,locator,reporting_id,
                        source_form,study_design,method,epistemic_status,quality_rule,quality_assessment,
                        stance,readout,conditions,grouping_rule,grouping_reason,independence,experiment_ids)
                    SELECT locator,assertion_id,artifact_id,locator,reporting_id,
                        'database','observational','panel','observed','baseline','pass','support',
                        'activity','rest','exact-observations-v1','selected','traceable',%s::text[]
                    FROM link JOIN kg.assertion_artifact USING(artifact_id)
                    RETURNING artifact_id
                )
                INSERT INTO kg.experiment(id,stable_id,study_id,assay,sample_count)
                OVERRIDING SYSTEM VALUE
                SELECT l.experiment_id,'late',s.id,'test',1
                FROM pinned JOIN link l USING(artifact_id) CROSS JOIN kg.study s
                WHERE s.stable_id='two'
            """,
                (selection,),
            )
    assert (
        db.execute("SELECT FROM kg.evidence WHERE locator='in-flight'").fetchall() == []
    )
    db.execute("""
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='in-flight' AND e.stable_id='c';
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    _pin(db, "in-flight", "b", "c")
    assert load_reports(db, frozenset({"in-flight"}))["in-flight"].units == {"s2", "s3"}
