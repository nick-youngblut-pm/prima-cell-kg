"""Private builder contract using the hand-counted two-context fixture."""

import os
from hashlib import sha256
from pathlib import Path

import psycopg
import pytest
from psycopg import errors

from prima_cell_kg import snapshot
from prima_cell_kg.admission import cutoff
from prima_cell_kg.context import store_context
from prima_cell_kg.evidence import load_reports
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import (
    Snapshot,
    default_policy,
    freeze_default,
    load_snapshot,
    require_membership,
    verify_origins,
    verify_reporting,
)
from tests import test_authority, test_schema
from tests.test_evidence_fixture import DATA, EXPECTED
from tests.test_evidence_review_postgres import Sessions
from tests.test_fixture_regression import admitted_fixture
from tests.test_lineage import derived, populate, release

empty_db = test_schema.empty_db
database = test_authority.database
logins = test_authority.logins

pytestmark = pytest.mark.postgres
POLICY = sha256(default_policy("team")).hexdigest()


def test_upgrade_preserves_admission(db: Database) -> None:
    upgrade(db, "working", "w007_admission")
    db.execute("""INSERT INTO kg.admission_rejection
                  (staged_sha256,review_sha256,reason)
                  VALUES (repeat('1',64),repeat('2',64),'invalid')""")
    for _ in range(2):
        upgrade(db, "working", "w008_snapshot")
        assert verify_revision(db, "working", "w008_snapshot") == "w008_snapshot"
        assert db.execute("SELECT reason FROM kg.admission_rejection").fetchall() == [
            ("invalid",)
        ]
        for query in (
            "DELETE FROM kg.admission_rejection",
            "TRUNCATE kg.snapshot_origin",
        ):
            with pytest.raises(errors.CheckViolation), db.transaction():
                db.execute(query)


def version(name: str) -> str:
    return sha256(name.encode()).hexdigest()


def seed_report(
    db: Database,
    name: str,
    source: str,
    claim: str,
    *,
    reporter: str = "atlas",
    scope: str = "scope",
    access_policy: str = "7" * 64,
    rules: str = "8" * 64,
    experiment_ids: tuple[str, ...] = (),
    sample_size: int | None = None,
    quality_assessment: str = "pass",
    paper: str | None = None,
    independence: str = "traceable",
    admitted: bool = True,
    audience: str = "team",
) -> None:
    """Stand in for immutable admission receipts. No protected verdicts or approvals."""
    db.execute(
        """INSERT INTO kg.assertion_artifact
           SELECT a.id,f.id,%s,%s FROM kg.assertion a, kg.artifact f
           WHERE a.stable_id = %s AND f.stable_id = %s""",
        (name, reporter, claim, source),
    )
    db.execute(
        """INSERT INTO kg.evidence
            (stable_id,assertion_id,artifact_id,locator,reporting_id,source_form,study_design,
             experiment_ids,sample_size,quality_assessment,
             method,epistemic_status,quality_rule,stance,readout,conditions,
             grouping_rule,grouping_reason,independence,publication_id,
             ci_low,ci_high,margin_low,margin_high)
           SELECT %s,o.assertion_id,o.artifact_id,o.locator,o.reporting_id,
              CASE WHEN o.reporting_id='digest' THEN 'review_database' ELSE 'database' END,'observational',
              %s::text[],%s,%s,'panel','observed','assay-v1',
              CASE o.locator WHEN 'precise' THEN 'qualified_null'
                  WHEN 'weak' THEN 'inconclusive' ELSE 'support' END,
              'activity',a.scope_id,'exact-observations-v1','source match',%s,
              (SELECT id FROM kg.publication WHERE stable_id=%s),
              CASE o.locator WHEN 'precise' THEN -0.04 WHEN 'weak' THEN -0.4 END,
              CASE o.locator WHEN 'precise' THEN 0.06 WHEN 'weak' THEN 0.6 END,
              CASE WHEN o.locator IN ('precise','weak') THEN -0.1 END,
              CASE WHEN o.locator IN ('precise','weak') THEN 0.1 END
           FROM kg.assertion_artifact o JOIN kg.assertion a ON a.id=o.assertion_id
           WHERE o.locator=%s""",
        (
            version(name),
            list(experiment_ids),
            sample_size,
            quality_assessment,
            "publication_only" if paper else independence,
            paper,
            name,
        ),
    )
    if not admitted:
        return
    db.execute(
        """WITH receipt AS (
            INSERT INTO kg.admission_batch
              (batch_sha256, staged_sha256, adapter_sha256, mapping_sha256, diff_sha256,
               code_review_sha256, evidence_review_sha256, policy_sha256, rules_sha256, scope_id,
               run_id, audience, artifact_id, resource, reporting_id)
            SELECT %s,repeat('1',64),repeat('2',64),repeat('3',64),repeat('4',64),
                   repeat('5',64),repeat('6',64),%s,%s,%s,'run',%s,f.id,s.resource,s.artifact_id
            FROM kg.artifact f, public.source_release s
            WHERE f.stable_id=%s AND s.artifact_id=%s RETURNING *
        )
        INSERT INTO kg.admission_change
          (version_sha256,content_sha256,resource,record_id,batch_id,artifact_id,
           assertion_id,locator,evidence_id,coverage,reporting_id)
        SELECT e.stable_id,e.stable_id,r.resource,e.locator,r.id,r.artifact_id,
               e.assertion_id,e.locator,e.stable_id,'individual',e.reporting_id
        FROM receipt r JOIN kg.evidence e ON e.artifact_id=r.artifact_id
        WHERE e.locator=%s""",
        (
            version("batch-" + name),
            access_policy,
            rules,
            scope,
            audience,
            source,
            reporter,
            name,
        ),
    )


def test_upgrade_keeps_reports_and_checks_new_links(empty_db: Database) -> None:
    db = populate(empty_db)
    upgrade(db, "working", "w010_admission_lock")
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    for scope, state in (("rest", "still"), ("pulse", "moving")):
        store_context(db, scope, terms={"taxon": "toy", "cell_state": state})
    db.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('alpha','protein',1,'alpha'),('beta','protein',1,'beta');
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,sign)
        SELECT 'up','regulates',x.id,'protein',y.id,'protein','rest',false,'required',1
        FROM kg.entity x, kg.entity y WHERE x.stable_id='alpha' AND y.stable_id='beta';
        INSERT INTO kg.technical_context(stable_id,context_id,confounded,detail_count)
        SELECT 'record-' || stable_id,id,true,0 FROM kg.context;
    """)
    seed_report(db, "prior", "a", "up")
    db.commit()
    for _ in range(2):
        upgrade(db, "working", "w011_report_coverage")
        assert db.execute(
            "SELECT locator,technical_id FROM kg.admitted_at(%s)", (cutoff(db),)
        ).fetchall() == [("prior", None)]
        db.commit()
    link = """INSERT INTO kg.evidence OVERRIDING SYSTEM VALUE
        SELECT (jsonb_populate_record(e, jsonb_build_object(
            'id', 99, 'stable_id', repeat('9',64), 'technical_id', t.id))).*
        FROM kg.evidence e, kg.technical_context t WHERE t.stable_id=%s"""
    with pytest.raises(errors.CheckViolation, match="scope"), db.transaction():
        db.execute(link, ("record-pulse",))
    db.execute(link, ("record-rest",))
    with pytest.raises(errors.CheckViolation, match="append-only"), db.transaction():
        db.execute("UPDATE kg.evidence SET technical_id=NULL")


@pytest.fixture
def graph(empty_db: Database) -> Database:
    db = populate(empty_db)
    db.execute("SET CONSTRAINTS ALL DEFERRED")
    release(db, "review", "b", "c")
    derived(db, "review")
    release(db, "synthesis", "atlas", "a")
    release(db, "incomplete", complete=False)
    release(db, " legacy ")
    release(db, "archive", " legacy ")
    upgrade(db, "working")
    for name, context in DATA["contexts"].items():
        store_context(
            db, name, terms={"taxon": "toy", "cell_state": context["condition"]}
        )
    db.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('alpha','protein',1,'alpha'),('beta','protein',1,'beta'),('gamma','protein',1,'gamma');
        INSERT INTO terms_observation
          (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
        SELECT artifact_id,1,repeat('e',64),'https://example.org/terms',now() FROM source_release;
        INSERT INTO license_decision
          (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
           cost,permissions,providers,notices,required_controls)
        SELECT artifact_id,1,1,'tester',CASE WHEN artifact_id='x' THEN 'denied' ELSE 'approved' END,
            'team',now(),'free',ARRAY['commercial','storage','retention','adaptation','export'],
            '{}','{}','{}' FROM source_release;
    """)
    for name, claim in DATA["claims"].items():
        if name in ("unclear", "unsigned"):
            continue
        db.execute(
            """INSERT INTO kg.assertion
               (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
                is_symmetric,sign_rule,sign,mechanism,source_state,target_state)
               SELECT %s,'regulates',x.id,'protein',y.id,'protein',%s,false,'required',%s,
                      'direct_binding','native','native'
               FROM kg.entity x,kg.entity y WHERE x.stable_id=%s AND y.stable_id=%s""",
            (
                name,
                claim["context"],
                1 if claim["sign"] == "activate" else -1,
                claim["regulator"],
                claim["target"],
            ),
        )
    for name, report in DATA["reports"].items():
        if name in EXPECTED["rejections"]:
            continue
        # Both experiments in p2 are parents of the reviewed artifact.
        source = report.get("origin", "review" if name == "citation" else "a")
        seed_report(
            db,
            name,
            source,
            report["claim"],
            reporter=report["source"],
            experiment_ids=("e", "x") if source == "mixed" else (),
            paper=report.get("paper"),
        )
    db.execute(
        "INSERT INTO kg.publication(stable_id,identifier) VALUES ('missing','missing')"
    )
    seed_report(db, "partial", "b", "up", paper="p2")
    seed_report(db, "unlinked", "b", "up", paper="missing")
    seed_report(db, "unadmitted", "b", "up", admitted=False)
    seed_report(db, "wrong-scope", "a", "up", audience="other")
    db.commit()
    return db


def freeze(db: Database, name: str) -> Snapshot:
    return freeze_default(
        db,
        release_id="release-" + name,
        snapshot_id=name,
        audience="team",
        policy_sha256=POLICY,
        scoring_version="descriptive-v1",
    )


def excluded(db: Database, name: str) -> dict[object, object]:
    rows = db.execute(
        """SELECT a.stable_id, x.report_count FROM kg.snapshot_exclusion x
           JOIN kg.assertion a ON a.id=x.assertion_id WHERE x.snapshot_id=%s""",
        (name,),
    ).fetchall()
    return {row[0]: row[1] for row in rows}


def test_default_and_downstream_guards(graph: Database) -> None:
    db = graph
    expected = frozenset(
        version(n) for n in EXPECTED["snapshots"]["default"]["authorized"]
    )
    first = freeze(db, "first")
    replay = freeze(db, "second")
    assert first.evidence_ids == replay.evidence_ids == expected
    assert (
        first.membership_sha256
        == replay.membership_sha256
        == sha256("".join(sorted(expected)).encode()).hexdigest()
    )
    # Two reports cite papers outside their lineage and one has a denied parent.
    assert excluded(db, "first") == excluded(db, "second") == {"up": 3, "hidden": 1}
    assert first == load_snapshot(db, "first")
    assert db.execute("SELECT DISTINCT status FROM kg.release").fetchall() == [
        ("unpublished",)
    ]
    assert not db.execute("SELECT FROM snapshot_catalog.manifest").fetchall()
    assert db.execute("""SELECT DISTINCT a.scope_id FROM kg.snapshot_membership m
        JOIN kg.evidence e ON e.stable_id=m.evidence_id JOIN kg.assertion a ON a.id=e.assertion_id
        ORDER BY 1""").fetchall() == [("pulse",), ("rest",)]
    assert (
        db.execute("""SELECT o.artifact_id FROM kg.snapshot_origin o
        JOIN kg.evidence e ON e.stable_id=o.evidence_id
        WHERE snapshot_id='first' AND e.locator='citation' ORDER BY 1""").fetchall()
        == [("b",), ("c",), ("review",)]
    )
    assert not db.execute("""SELECT FROM kg.snapshot_origin
        WHERE artifact_id IN ('x','mixed','analysis')""").fetchall()
    assert not load_reports(db, first.evidence_ids)[version("citation")].units
    assert require_membership(db, "first", [version("repeat")]) == first
    assert require_membership(db, "first", expected, exact=True) == first
    for exact in (True, False):
        with pytest.raises(ValueError):
            require_membership(
                db, "first", expected | {version("derived")}, exact=exact
            )
    with pytest.raises(ValueError):
        require_membership(db, "first", [version("repeat")], exact=True)
    with pytest.raises(LookupError):
        load_snapshot(db, first.release_id)
    with pytest.raises(RuntimeError):
        freeze(db, "nested")
    db.rollback()
    with pytest.raises(errors.UniqueViolation):
        freeze(db, "first")
    for query in (
        "UPDATE kg.release SET status='published'",
        "DELETE FROM kg.snapshot_membership",
        "TRUNCATE kg.snapshot_origin",
        "UPDATE kg.snapshot SET audience='other'",
        """INSERT INTO kg.snapshot_membership SELECT 'first',stable_id,repeat('8',64) FROM kg.evidence
           WHERE locator='derived'""",
        """INSERT INTO kg.snapshot_origin SELECT 'first',stable_id,'x',1,1 FROM kg.evidence
           WHERE locator='original'""",
        "UPDATE kg.snapshot_exclusion SET report_count=1",
        "DELETE FROM kg.snapshot_exclusion",
        "INSERT INTO kg.snapshot_exclusion SELECT 'first',id,1 FROM kg.assertion WHERE stable_id='next'",
    ):
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(query)


def test_current_pins_and_publication_dependencies(graph: Database) -> None:
    db = graph
    original = freeze(db, "original")
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        db.execute("SET LOCAL row_security = off")
        assert (version("repeat"), "a", 1, 1) in verify_origins(db, "original")
    with db.transaction():
        db.execute(
            """INSERT INTO kg.artifact_exclusion (policy_sha256, artifact_id, reason)
               SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id = 'c'""",
            (POLICY,),
        )
        db.execute("""INSERT INTO terms_observation
            (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
            VALUES ('a',2,repeat('9',64),'https://example.org/new',now())""")
    revised = freeze(db, "revised")
    assert original.evidence_ids - revised.evidence_ids == {
        version(name)
        for name in ("mention", "original", "repeat", "link", "citation", "contrary")
    }
    assert load_snapshot(db, "original") == original
    db.execute("SET LOCAL row_security = off")
    with pytest.raises(PermissionError):
        verify_origins(db, "original")


def test_concurrent_commit_during_freeze(
    graph: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = graph

    def interleave(connection: Database) -> int:
        at = cutoff(connection)
        with psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
        ) as other:
            seed_report(other, "later", "e", "up")
            other.execute("""INSERT INTO kg.artifact_exclusion (policy_sha256, artifact_id, reason)
                SELECT repeat('7',64),id,'changed' FROM kg.artifact WHERE stable_id = 'a'""")
        return at

    with monkeypatch.context() as patch:
        patch.setattr(snapshot, "cutoff", interleave)
        first = freeze(db, "before")
    second = freeze(db, "after")
    assert first.source_cutoff < second.source_cutoff
    assert (
        version("later") not in first.evidence_ids
        and version("later") in second.evidence_ids
    )
    assert (
        version("repeat") in first.evidence_ids
        and version("repeat") not in second.evidence_ids
    )
    assert load_snapshot(db, "before") == first


def test_empty_population_and_policy_binding(empty_db: Database) -> None:
    db = empty_db
    upgrade(db, "working")
    db.commit()
    with pytest.raises(ValueError, match="Policy"):
        freeze_default(
            db,
            release_id="reserved",
            snapshot_id="empty",
            audience="other",
            policy_sha256=POLICY,
            scoring_version="descriptive-v1",
        )
    candidate = freeze(db, "empty")
    assert candidate.evidence_ids == frozenset()
    assert candidate.membership_sha256 == sha256(b"").hexdigest()
    assert candidate.source_cutoff == 0
    assert require_membership(db, "empty", [], exact=True) == candidate


def test_recheck_rejects_replaced_decision(graph: Database) -> None:
    db = graph
    previous = freeze(db, "previous")
    db.execute("""INSERT INTO license_decision
          (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
           cost,permissions,providers,notices,required_controls)
        SELECT artifact_id,1,2,evaluator,status,audience,effective_at,
               cost,permissions,providers,notices,required_controls
        FROM license_decision WHERE artifact_id='b'""")
    db.commit()
    replacement = freeze(db, "replacement")
    assert previous.evidence_ids == replacement.evidence_ids
    with pytest.raises(RuntimeError, match="row_security"):
        verify_origins(db, "previous")
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        with pytest.raises(PermissionError):
            verify_origins(db, "previous")
        assert (version("citation"), "b", 1, 2) in verify_origins(db, "replacement")


def test_catalog_is_separate_and_retirement_final(
    graph: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = graph
    original = freeze(db, "candidate")
    db.execute("""INSERT INTO snapshot_catalog.manifest
        VALUES ('candidate','immutable-object',repeat('1',64),repeat('2',64))""")
    generation = """
        INSERT INTO snapshot_catalog.generation
            (snapshot_id,instance_name,database_name,isolation,workload_identity,
             reader_role,serving_revision)
        VALUES ('candidate','fixture','copy','separate_database','worker',
                'reader','s001_projection')
    """
    db.execute(generation)
    ready = "SELECT generation,serving_revision,policy_sha256 FROM snapshot_catalog.ready_generation"
    assert db.execute(ready).fetchall() == []
    with pytest.raises(errors.CheckViolation), db.transaction():
        db.execute("UPDATE snapshot_catalog.generation SET status='ready'")
    db.execute("""UPDATE snapshot_catalog.generation
                  SET status='ready', verified_at=clock_timestamp()-interval '1 minute'""")
    db.execute("UPDATE snapshot_catalog.generation SET verified_at=clock_timestamp()")
    for query in (
        "UPDATE snapshot_catalog.generation SET verified_at=verified_at-interval '1 second'",
        "UPDATE snapshot_catalog.generation SET verified_at=clock_timestamp()+interval '1 day'",
    ):
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(query)
    db.commit()

    # Abort after all writes but before commit. No reservation or inventory change.
    def interrupt(connection: Database, name: str) -> Snapshot:
        raise InterruptedError

    with monkeypatch.context() as patch:
        patch.setattr(snapshot, "load_snapshot", interrupt)
        with pytest.raises(InterruptedError):
            freeze(db, "interrupted")
    assert db.execute("SELECT release_id FROM kg.release").fetchall() == [
        ("release-candidate",)
    ]
    assert db.execute(ready).fetchall() == [(1, "s001_projection", POLICY)]
    db.execute(generation)
    db.execute(
        "UPDATE snapshot_catalog.generation SET status='failed' WHERE generation=2"
    )
    assert db.execute(ready).fetchall() == [(1, "s001_projection", POLICY)]
    db.execute(
        "UPDATE snapshot_catalog.generation SET status='retired' WHERE generation=1"
    )
    assert not db.execute(ready).fetchall()
    for terminal in (1, 2):
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(
                """UPDATE snapshot_catalog.generation SET status='ready',
                verified_at=clock_timestamp() WHERE generation=%s""",
                (terminal,),
            )
        assert not db.execute(ready).fetchall()
    for query in (
        "DELETE FROM snapshot_catalog.generation",
        "UPDATE snapshot_catalog.manifest SET logical_sha256=repeat('a',64)",
    ):
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(query)
    db.execute(generation)
    db.execute("""UPDATE snapshot_catalog.generation
                  SET status='ready',verified_at=clock_timestamp() WHERE generation=3""")
    assert db.execute(ready).fetchall() == [(3, "s001_projection", POLICY)]
    assert load_snapshot(db, "candidate") == original
    with db.transaction(force_rollback=True):
        db.execute("CREATE ROLE inventory_guest NOLOGIN")
        db.execute("SET LOCAL ROLE inventory_guest")
        for query in (
            ready,
            "SELECT FROM snapshot_catalog.manifest",
            "SELECT FROM kg.snapshot_membership",
            "SELECT kg.lock_snapshot_inputs()",
        ):
            with pytest.raises(errors.InsufficientPrivilege), db.transaction():
                db.execute(query)


def test_reporting_lineage_is_independently_required(graph: Database) -> None:
    db = graph
    with db.transaction():
        seed_report(db, "secondary", "f", "reverse", reporter="synthesis")
    first = freeze(db, "both")
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        assert {
            pin[1]
            for pin in verify_reporting(db, "both")
            if pin[0] == version("secondary")
        } == {"synthesis", "atlas", "a"}
        assert {
            pin[1]
            for pin in verify_origins(db, "both")
            if pin[0] == version("secondary")
        } == {"f"}
    with db.transaction():
        db.execute(
            """INSERT INTO kg.artifact_exclusion (policy_sha256,artifact_id,reason)
               SELECT %s,id,'excluded upstream' FROM kg.artifact WHERE stable_id='a'""",
            (POLICY,),
        )
    second = freeze(db, "upstream")
    assert version("secondary") in first.evidence_ids - second.evidence_ids
    assert version("shift") in second.evidence_ids
    with db.transaction():
        db.execute("""INSERT INTO license_decision
          (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
           cost,permissions,providers,notices,required_controls)
        SELECT artifact_id,1,2,evaluator,'denied',audience,effective_at,
               cost,permissions,providers,notices,required_controls
        FROM license_decision WHERE artifact_id='digest'""")
    third = freeze(db, "denied")
    assert version("disagree") in second.evidence_ids - third.evidence_ids
    assert version("agree") in third.evidence_ids
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        with pytest.raises(PermissionError):
            verify_origins(db, "upstream")


def test_late_publication_link_never_extends_a_snapshot(graph: Database) -> None:
    db = graph
    original = freeze(db, "prior")
    with db.transaction():
        db.execute("""INSERT INTO kg.experiment_publication (experiment_id, publication_id)
            SELECT e.id,p.id FROM kg.experiment e,kg.publication p
            WHERE e.stable_id='f' AND p.stable_id='p2'""")
    newer = freeze(db, "later")
    assert original.evidence_ids - newer.evidence_ids == {version("citation")}
    assert db.execute("""SELECT snapshot_id FROM kg.snapshot_publication s
        JOIN kg.experiment e ON s.experiment_id=e.id JOIN kg.publication p ON s.publication_id=p.id
        WHERE e.stable_id='f' AND p.stable_id='p2'""").fetchall() == [("later",)]
    db.execute("SET LOCAL row_security = off")
    with pytest.raises(PermissionError):
        verify_origins(db, "prior")


def test_selected_experiment_does_not_narrow_ancestry(graph: Database) -> None:
    db = graph
    with db.transaction():
        seed_report(
            db, "selected", "review", "up", experiment_ids=("b",), sample_size=3
        )
    candidate = freeze(db, "selected")
    key = version("selected")
    assert key in candidate.evidence_ids
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        assert load_reports(db, frozenset({key}))[key].units == {"s2"}
        assert {pin[1] for pin in verify_origins(db, "selected") if pin[0] == key} == {
            "review",
            "b",
            "c",
        }
    with db.transaction():
        db.execute(
            """INSERT INTO kg.artifact_exclusion (policy_sha256,artifact_id,reason)
               SELECT %s,id,'excluded input' FROM kg.artifact WHERE stable_id='c'""",
            (POLICY,),
        )
    assert key not in freeze(db, "after").evidence_ids


def test_standing_exclusion_spans_scopes_and_both_lineages(graph: Database) -> None:
    db = graph
    with db.transaction():
        seed_report(
            db,
            "cross-scope",
            "f",
            "reverse",
            reporter="synthesis",
            scope="another",
            access_policy="1" * 64,
        )
        seed_report(
            db,
            "other-rules",
            "f",
            "reverse",
            reporter="synthesis",
            scope="unaffected",
            access_policy="2" * 64,
            rules="9" * 64,
        )
    before = freeze(db, "before")
    with db.transaction():
        db.execute("""INSERT INTO kg.artifact_exclusion (policy_sha256,artifact_id,reason)
            SELECT repeat('8',64),id,'standing' FROM kg.artifact WHERE stable_id='a'""")
    after = freeze(db, "after")
    assert {version("cross-scope"), version("repeat"), version("original")} <= (
        before.evidence_ids - after.evidence_ids
    )
    assert version("other-rules") in after.evidence_ids
    assert db.execute(
        """SELECT rules_sha256 FROM kg.snapshot_membership
                      WHERE snapshot_id='after' AND evidence_id=%s""",
        (version("other-rules"),),
    ).fetchone() == ("9" * 64,)
    db.execute("SET LOCAL row_security = off")
    with pytest.raises(PermissionError):
        verify_origins(db, "before")


def test_unknown_independence_preserves_only_authorized_coverage(
    graph: Database,
) -> None:
    db = graph
    with db.transaction():
        seed_report(db, "unknown", "a", "up", independence="unknown")
        seed_report(
            db, "unresolved", "a", "up", independence="unknown", reporter="incomplete"
        )
        seed_report(db, "denied", "x", "up", independence="unknown")
        seed_report(db, "legacy", "b", "up", reporter="archive")
    candidate = freeze(db, "coverage")
    assert version("unknown") in candidate.evidence_ids
    assert not {version("unresolved"), version("denied")} & candidate.evidence_ids
    assert not load_reports(db, candidate.evidence_ids)[version("unknown")].units
    db.execute("SET LOCAL row_security = off")
    assert (version("legacy"), " legacy ", 1, 1) in verify_reporting(db, "coverage")


def test_crossed_rights_windows_abort_even_for_omitted_inputs(
    graph: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = graph

    def cross_windows(connection: Database) -> int:
        # Put both boundaries strictly inside the transaction, with overlapping
        # validity. An exclusion removes a and b has expired by assessment.
        at = cutoff(connection)
        connection.execute("""INSERT INTO kg.artifact_exclusion (policy_sha256,artifact_id,reason)
            SELECT repeat('8',64),id,'excluded' FROM kg.artifact WHERE stable_id='a'""")
        connection.execute("""INSERT INTO license_decision
              (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
               expires_at,cost,permissions,providers,notices,required_controls)
            SELECT artifact_id,1,2,evaluator,status,audience,
                   CASE WHEN artifact_id='a' THEN
                     transaction_timestamp() + (statement_timestamp()-transaction_timestamp())/2
                   ELSE effective_at END,
                   CASE WHEN artifact_id='b' THEN statement_timestamp() END,
                   cost,permissions,providers,notices,required_controls
            FROM license_decision WHERE artifact_id IN ('a','b')""")
        return at

    monkeypatch.setattr(snapshot, "cutoff", cross_windows)
    with pytest.raises(PermissionError, match="Rights boundary"):
        freeze(db, "crossed")
    assert not db.execute("SELECT FROM kg.release").fetchall()


def test_publisher_locks_current_inputs(graph: Database) -> None:
    db = graph
    freeze(db, "checked")
    with (
        db.transaction(),
        psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
        ) as other,
    ):
        db.execute("SET LOCAL row_security = off")
        db.execute("SET LOCAL statement_timeout = 0")
        verify_origins(db, "checked")
        assert db.execute("SHOW statement_timeout").fetchone() == ("30s",)
        other.execute("SET LOCAL lock_timeout = '100ms'")
        for query in (
            "LOCK TABLE kg.admission_batch IN ROW EXCLUSIVE MODE",
            "LOCK TABLE kg.admission_change IN ROW EXCLUSIVE MODE",
            "LOCK TABLE public.license_decision IN ROW EXCLUSIVE MODE",
            """INSERT INTO kg.artifact_exclusion (policy_sha256,artifact_id,reason)
               SELECT repeat('8',64),id,'blocked' FROM kg.artifact WHERE stable_id='a'""",
        ):
            with pytest.raises(errors.LockNotAvailable), other.transaction():
                other.execute(query)


@pytest.mark.parametrize("withdraw", [False, True])
def test_successors_hold_promotion_without_changing_history(
    graph: Database, withdraw: bool
) -> None:
    db = graph
    first = freeze(db, "original")
    with db.transaction():
        if not withdraw:
            seed_report(db, "correction", "a", "up", admitted=False)
        db.execute(
            """WITH next_batch AS (
                INSERT INTO kg.admission_batch
                  (batch_sha256, staged_sha256, adapter_sha256, mapping_sha256, diff_sha256,
                   code_review_sha256, evidence_review_sha256, policy_sha256, rules_sha256,
                   scope_id,run_id,audience,artifact_id,resource,reporting_id)
                SELECT %s,staged_sha256,adapter_sha256,mapping_sha256,diff_sha256,
                       code_review_sha256,evidence_review_sha256,policy_sha256,rules_sha256,
                       scope_id,run_id,audience,artifact_id,resource,reporting_id
                FROM kg.admission_batch WHERE batch_sha256=%s RETURNING id
            )
            INSERT INTO kg.admission_change
              (version_sha256,content_sha256,resource,record_id,batch_id,artifact_id,
               assertion_id,locator,evidence_id,coverage,reporting_id,previous_sha256)
            SELECT %s,content_sha256,resource,record_id,n.id,artifact_id,
                   assertion_id,%s,%s,coverage,reporting_id,version_sha256
            FROM kg.admission_change CROSS JOIN next_batch n WHERE record_id='original'""",
            (
                version("next-batch"),
                version("batch-original"),
                version("correction"),
                "original" if withdraw else "correction",
                None if withdraw else version("correction"),
            ),
        )
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        with pytest.raises(PermissionError, match="corrected or withdrawn"):
            verify_origins(db, "original")
        assert load_snapshot(db, "original") == first
    fresh = freeze(db, "fresh")
    assert version("original") not in fresh.evidence_ids
    assert (version("correction") in fresh.evidence_ids) != withdraw


def test_publisher_lock_wait_honors_short_timeout(graph: Database) -> None:
    db = graph
    freeze(db, "checked")
    with psycopg.connect(
        os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
    ) as other:
        other.execute("LOCK TABLE kg.admission_batch IN ROW EXCLUSIVE MODE")
        with pytest.raises(errors.QueryCanceled), db.transaction():
            db.execute("SET LOCAL row_security = off")
            db.execute("SET LOCAL statement_timeout = '100ms'")
            verify_origins(db, "checked")


@pytest.mark.skipif(os.getenv("GITHUB_ACTIONS") != "true", reason="CI cluster only")
def test_freeze_reviewed_admissions(logins: Sessions, tmp_path: Path) -> None:
    admitted_fixture(logins, tmp_path)
    db = logins["owner"]
    first = freeze(db, "reviewed")
    assert first.membership_sha256 == freeze(db, "replayed").membership_sha256
    assert {
        row[0]
        for row in db.execute(
            """SELECT e.locator FROM kg.snapshot_membership m
               JOIN kg.evidence e ON e.stable_id = m.evidence_id
               WHERE m.snapshot_id='reviewed'"""
        )
    } == set(EXPECTED["snapshots"]["default"]["authorized"])
    with db.transaction():
        db.execute("SET LOCAL row_security = off")
        assert {pin[0] for pin in verify_origins(db, "reviewed")} == first.evidence_ids
    # Study one contributes a single experiment and artifact in the fixture.
    db.execute(
        """INSERT INTO kg.artifact_exclusion (policy_sha256, artifact_id, reason)
           SELECT %s,id,'held out' FROM kg.artifact WHERE stable_id='a'""",
        (POLICY,),
    )
    db.commit()
    freeze(db, "held-out")
    for name, key in (("reviewed", "default"), ("held-out", "holdout")):
        expected = EXPECTED["snapshots"][key]
        counts = excluded(db, name)
        for query in expected["answers"]:
            answer = EXPECTED["answers"][query]
            assert counts.pop(answer["claim"], 0) == answer["excluded"]
        assert counts == {"hidden": 1}  # No answer covers the blocked claim.
