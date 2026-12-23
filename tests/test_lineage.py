"""Synthetic lineage, rights integration and concurrent graph writes."""

import os
import tomllib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier
from time import sleep
from typing import LiteralString
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from prima_cell_kg.context import install_context, store_context
from prima_cell_kg.lineage import install_lineage, trace_artifacts
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import Database, upgrade, verify_ledger, verify_revision

pytestmark = pytest.mark.postgres
DATA = tomllib.loads((Path(__file__).parent / "fixtures/evidence.toml").read_text())


def release(
    db: Database, name: str, *parents: str, complete: bool = True, version: str = "v1"
) -> None:
    db.execute(
        """INSERT INTO source_release
           (artifact_id, resource, release_version, file_sha256, file_url,
            file_retrieved_at, partition_name, upstream_ids, lineage_complete)
           VALUES (%s, %s, %s, repeat('a',64), 'https://example.org/file',
                   now(), 'public', %s, %s)""",
        (name, name, version, list(parents), complete),
    )


def derived(db: Database, name: str) -> None:
    db.execute(
        """INSERT INTO kg.analysis_run
           (stable_id, workflow_run, method_version, code_revision,
            config_sha256, container_sha256, seed)
           VALUES (%s, 'batch', 'v2', 'rev', repeat('b',64), repeat('c',64), 7)""",
        (name,),
    )
    db.execute(
        """INSERT INTO kg.artifact(stable_id, run_id, experiment_count, origin_kind)
           SELECT stable_id, id, 0, 'derived' FROM kg.analysis_run WHERE stable_id = %s""",
        (name,),
    )


@pytest.fixture
def graph(db: Database) -> Database:
    return populate(db)


def populate(db: Database, *, omit_publication_for: str | None = None) -> Database:
    install_lineage(db)
    for name, row in DATA["sources"].items():
        release(db, name, version=row["release"])
    for name, row in DATA["experiments"].items():
        release(db, name)
        db.execute(
            """INSERT INTO kg.study(stable_id,accession) VALUES (%s,%s)
               ON CONFLICT DO NOTHING""",
            (row["study"], row["study"]),
        )
        db.execute(
            """INSERT INTO kg.sample(stable_id,accession,study_id)
               SELECT %s,%s,id FROM kg.study WHERE stable_id = %s""",
            (row["sample"], row["sample"], row["study"]),
        )
        db.execute(
            """INSERT INTO kg.publication(stable_id,identifier) VALUES (%s,%s)
               ON CONFLICT DO NOTHING""",
            (row["paper"], row["paper"]),
        )
        db.execute(
            """INSERT INTO kg.experiment
               (stable_id,study_id,assay,sample_count)
               SELECT %s,id,%s,1 FROM kg.study WHERE stable_id = %s""",
            (name, DATA["predicate"]["assay"], row["study"]),
        )
        db.execute(
            """INSERT INTO kg.experiment_sample
               SELECT e.id,s.id,e.study_id FROM kg.experiment e, kg.sample s
               WHERE e.stable_id = %s AND s.stable_id = %s""",
            (name, row["sample"]),
        )
        if name != omit_publication_for:
            db.execute(
                """INSERT INTO kg.experiment_publication
                   SELECT e.id,p.id FROM kg.experiment e, kg.publication p
                   WHERE e.stable_id = %s AND p.stable_id = %s""",
                (name, row["paper"]),
            )
        db.execute(
            """INSERT INTO kg.dataset_version(stable_id,accession,version,manifest_sha256)
               VALUES (%s,%s,'v1',repeat('d',64))""",
            (name, name),
        )
        db.execute(
            """INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
               SELECT stable_id,id,1 FROM kg.dataset_version WHERE stable_id = %s""",
            (name,),
        )
        db.execute(
            """INSERT INTO kg.artifact_experiment
               SELECT a.id,e.id FROM kg.artifact a JOIN kg.experiment e USING (stable_id)
               WHERE a.stable_id = %s""",
            (name,),
        )
    for name, parents in DATA["derivations"].items():
        release(db, name, *parents)
        derived(db, name)
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    return db


def rejects(db: Database, query: LiteralString) -> None:
    with pytest.raises(psycopg.IntegrityError), db.transaction():
        db.execute(query)


def test_upgrade_preserves_pins_and_constraints(db: Database) -> None:
    assert upgrade(db, "working", "w004_context") == "w004_context"
    release(db, "seed")
    with pytest.raises(RuntimeError, match="lineage revision"):
        trace_artifacts(db, "seed")
    install_lineage(db)
    assert verify_revision(db, "working", "w005_lineage") == "w005_lineage"
    db.execute("""
        INSERT INTO kg.study(stable_id,accession) VALUES ('study','accession')
    """)
    install_lineage(db)
    install_context(db)
    assert verify_revision(db, "working", "w005_lineage") == "w005_lineage"
    assert db.execute("""
        SELECT release_version,file_sha256 FROM public.source_release WHERE artifact_id='seed'
    """).fetchall() == [("v1", "a" * 64)]
    assert db.execute("SELECT stable_id FROM kg.study").fetchall() == [("study",)]
    rejects(db, "DELETE FROM kg.study")
    rejects(db, "INSERT INTO kg.derivation VALUES (1,1)")


def test_trace_assertion_and_exclude_study(graph: Database) -> None:
    context = DATA["contexts"]["rest"]
    graph.execute("SET CONSTRAINTS ALL DEFERRED")
    assert (
        store_context(
            graph,
            "rest",
            terms={
                "taxon": context["taxon"],
                "cell_line": context["line"],
                "cell_state": context["condition"],
            },
        )
        == "rest"
    )
    graph.execute("""
        SET CONSTRAINTS ALL IMMEDIATE;
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('alpha','protein',1,'alpha'), ('beta','protein',1,'beta');
        INSERT INTO kg.assertion
        (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
         is_symmetric,sign_rule,sign)
        VALUES ('up','regulates',1,'protein',2,'protein','rest',false,'required',1);
        INSERT INTO kg.assertion_artifact
        SELECT 1,id,'repeat','digest' FROM kg.artifact WHERE stable_id='mirror'
    """)
    assert graph.execute("""
        SELECT s.stable_id, a.stable_id, r.workflow_run, e.stable_id, t.stable_id, m.stable_id,
               l.locator, f.resource, f.release_version, f.file_sha256
        FROM kg.assertion s JOIN kg.assertion_artifact l ON l.assertion_id=s.id
        JOIN public.source_release f ON f.artifact_id=l.reporting_id
        JOIN kg.artifact a ON a.id=l.artifact_id
        JOIN kg.analysis_run r ON r.id=a.run_id
        JOIN kg.derivation d ON d.child_id=a.id
        JOIN kg.artifact_experiment o ON o.artifact_id=d.parent_id
        JOIN kg.experiment e ON e.id=o.experiment_id
        JOIN kg.study t ON t.id=e.study_id
        JOIN kg.experiment_sample x ON x.experiment_id=e.id
        JOIN kg.sample m ON m.id=x.sample_id
    """).fetchall() == [
        ("up", "mirror", "batch", "a", "one", "s1", "repeat", "digest", "2", "a" * 64)
    ]
    graph.execute("""
        INSERT INTO kg.publication(stable_id,identifier) VALUES ('extra','extra');
        INSERT INTO kg.experiment_publication
        SELECT e.id,p.id FROM kg.experiment e, kg.publication p
        WHERE e.stable_id = 'b' AND p.stable_id = 'extra'
    """)
    assert graph.execute("""
        SELECT e.stable_id,p.stable_id FROM kg.experiment_publication l
        JOIN kg.experiment e ON e.id=l.experiment_id
        JOIN kg.publication p ON p.id=l.publication_id
        WHERE e.stable_id IN ('b','c') ORDER BY 1,2
    """).fetchall() == [("b", "extra"), ("b", "p2"), ("c", "p2")]
    roots = graph.execute(
        """SELECT DISTINCT a.stable_id FROM kg.study t
           JOIN kg.experiment e ON e.study_id=t.id
           JOIN kg.artifact_experiment o ON o.experiment_id=e.id
           JOIN kg.artifact a ON a.id=o.artifact_id
           WHERE t.stable_id = ANY(%s)""",
        (DATA["snapshots"]["holdout"]["exclude_studies"],),
    ).fetchall()
    assert roots == [("a",)]
    assert {
        pin.artifact_id
        for (root,) in roots
        for pin in trace_artifacts(graph, str(root), descendants=True)
    } == {"a", "mirror"}


def test_pooled_inputs_and_rights(
    graph: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    pins = trace_artifacts(graph, "mixed")
    assert pins == tuple(
        Artifact(x, "v1", "a" * 64) for x in ("analysis", "e", "mixed", "x")
    )
    assert [p.artifact_id for p in trace_artifacts(graph, "x", descendants=True)] == [
        "analysis",
        "mixed",
        "x",
    ]
    graph.execute("""
        INSERT INTO terms_observation
        (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
        SELECT artifact_id,1,repeat('e',64),'https://example.org/terms',now() FROM source_release;
        INSERT INTO license_decision
        (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
         cost,permissions,providers,notices,required_controls)
        SELECT artifact_id,1,1,'tester',CASE WHEN artifact_id='x' THEN 'denied' ELSE 'approved' END,
               'team',now(),'free',ARRAY['commercial','storage'],'{}','{}','{}' FROM source_release
    """)
    use = Use("team", frozenset({Operation.STORAGE}))
    result = assess_rights(graph, pins[2], use)
    assert not result.allowed
    assert tuple(f.artifact for f in result.findings) == pins
    assert [f.artifact.artifact_id for f in result.findings if f.reasons] == ["x"]
    assert assess_rights(graph, pins[1], use).allowed
    with pytest.raises(LookupError):
        trace_artifacts(graph, "missing")
    monkeypatch.setattr("prima_cell_kg.lineage.MAX_ARTIFACTS", 3)
    with pytest.raises(ValueError):
        trace_artifacts(graph, "mixed")


def test_no_mutating_or_incomplete_lineage(graph: Database) -> None:
    release(graph, "unmapped")
    release(graph, "child", "unmapped")
    release(graph, "unknown", "a", complete=False)
    for name in ("child", "unknown", "unmapped"):
        with pytest.raises(psycopg.IntegrityError), graph.transaction():
            derived(graph, name)
    with pytest.raises(psycopg.IntegrityError), graph.transaction():
        release(graph, "loop", "loop")
    rejects(graph, "INSERT INTO kg.derivation VALUES (1,1)")
    rejects(graph, "INSERT INTO kg.derivation VALUES (1,2),(2,1)")
    rejects(graph, "INSERT INTO kg.derivation VALUES (2,1)")
    rejects(graph, "DELETE FROM kg.derivation")
    rejects(graph, "UPDATE kg.artifact SET run_id = NULL")
    rejects(graph, "TRUNCATE kg.derivation")
    with pytest.raises(psycopg.errors.ForeignKeyViolation), graph.transaction():
        graph.execute("""
            SET CONSTRAINTS ALL DEFERRED;
            INSERT INTO kg.experiment(stable_id,study_id,assay,sample_count)
            VALUES ('wrong-study',1,'test',1);
            INSERT INTO kg.experiment_sample
            SELECT id,2,study_id FROM kg.experiment WHERE stable_id='wrong-study'
        """)
    # Experiments b and c both belong to study two. Only the seal rejects this.
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""
            INSERT INTO kg.experiment_sample
            SELECT e.id,s.id,e.study_id FROM kg.experiment e,kg.sample s
            WHERE e.stable_id='b' AND s.stable_id='s3'
        """)
    rejects(graph, "DELETE FROM kg.experiment_publication")
    rejects(graph, "INSERT INTO kg.artifact_experiment VALUES (1,2)")
    rejects(
        graph,
        """INSERT INTO kg.experiment
        (stable_id,study_id,assay,sample_count,initial_publication_status)
        VALUES ('incomplete',1,'test',1,'unknown')""",
    )
    graph.execute("""
        SET CONSTRAINTS ALL DEFERRED;
        INSERT INTO kg.experiment
        (stable_id,study_id,assay,sample_count,initial_publication_status)
        VALUES ('unpublished',1,'test',1,'unpublished');
        INSERT INTO kg.experiment_sample
        SELECT id,1,1 FROM kg.experiment WHERE stable_id='unpublished';
        SET CONSTRAINTS ALL IMMEDIATE
    """)


def test_history(graph: Database) -> None:
    before = trace_artifacts(graph, "mixed")
    release(graph, "refit", "e")
    derived(graph, "refit")
    graph.execute("""
        INSERT INTO kg.artifact_exclusion(policy_sha256,artifact_id,reason)
        SELECT repeat('f',64),id,'study excluded' FROM kg.artifact WHERE stable_id='x';
        INSERT INTO kg.artifact_supersession(previous_id,replacement_id,reason)
        SELECT a.id,b.id,'refit' FROM kg.artifact a, kg.artifact b
        WHERE a.stable_id='mixed' AND b.stable_id='refit'
    """)
    rejects(graph, "UPDATE kg.artifact_exclusion SET reason='changed'")
    rejects(graph, "DELETE FROM kg.artifact_supersession")
    rejects(
        graph,
        """INSERT INTO kg.artifact_supersession(previous_id,replacement_id,reason)
        SELECT replacement_id,previous_id,'loop' FROM kg.artifact_supersession""",
    )
    assert graph.execute("""
        SELECT a.stable_id, x.reason FROM kg.artifact_exclusion x
        JOIN kg.artifact a ON a.id=x.artifact_id WHERE x.policy_sha256=repeat('f',64)
    """).fetchall() == [("x", "study excluded")]
    assert trace_artifacts(graph, "mixed") == before
    assert [p.artifact_id for p in trace_artifacts(graph, "refit")] == ["e", "refit"]


@pytest.fixture
def isolated() -> Iterator[Database]:
    # Only the disposable cluster setup role needs database creation rights.
    dsn = os.environ["TEST_DATABASE_URL"]
    name = "lineage_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        try:
            with psycopg.connect(dsn, dbname=name) as setup:
                yield setup
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(sql.Identifier(name)))


@pytest.fixture
def committed(isolated: Database) -> Database:
    install_lineage(isolated)
    assert isolated.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    populate(isolated)
    isolated.commit()
    return isolated


def test_concurrent_cycle(committed: Database) -> None:
    dsn = os.environ["TEST_DATABASE_URL"]
    name = committed.info.dbname
    start = Barrier(2, timeout=10)

    def attempt(pair: tuple[int, int]) -> None:
        with psycopg.connect(dsn, dbname=name) as writer:
            writer.execute("SET LOCAL statement_timeout = '5s'")
            start.wait()
            with pytest.raises(psycopg.errors.CheckViolation), writer.transaction():
                writer.execute("INSERT INTO kg.derivation VALUES (%s,%s)", pair)
            start.wait()
            with (
                pytest.raises(psycopg.errors.ForeignKeyViolation),
                writer.transaction(),
            ):
                release(writer, f"node{pair[0]}", f"node{pair[1]}")

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(attempt, [(1, 2), (2, 1)]))


def test_shared_parent_and_staging_table(graph: Database) -> None:
    release(graph, "shared", "a", "mirror")
    graph.execute(
        "CREATE TEMP TABLE source_release AS SELECT * FROM public.source_release WHERE false"
    )
    derived(graph, "shared")
    assert [p.artifact_id for p in trace_artifacts(graph, "shared")] == [
        "a",
        "mirror",
        "shared",
    ]


def test_primary_input_covers_multiple_experiments(graph: Database) -> None:
    release(graph, "observations")
    graph.execute("""
        SET CONSTRAINTS ALL DEFERRED;
        INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        SELECT 'observations',id,2 FROM kg.dataset_version WHERE stable_id='b';
        INSERT INTO kg.artifact_experiment
        SELECT a.id,e.id FROM kg.artifact a, kg.experiment e
        WHERE a.stable_id='observations' AND e.stable_id IN ('b','c');
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    assert graph.execute("""
        SELECT s.stable_id FROM kg.artifact a
        JOIN kg.artifact_experiment o ON o.artifact_id=a.id
        JOIN kg.experiment_sample l ON l.experiment_id=o.experiment_id
        JOIN kg.sample s ON s.id=l.sample_id
        WHERE a.stable_id='observations' ORDER BY 1
    """).fetchall() == [("s2",), ("s3",)]
    release(graph, "incomplete")
    rejects(
        graph,
        """INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        SELECT 'incomplete',id,1 FROM kg.dataset_version WHERE stable_id='b'""",
    )
    rejects(
        graph,
        """INSERT INTO kg.dataset_version(stable_id,accession,version,manifest_sha256)
        VALUES ('bad','bad','v1','invalid')""",
    )


def test_reference_input_and_declared_order(graph: Database) -> None:
    release(graph, "mapping")
    graph.execute("""
        INSERT INTO kg.artifact(stable_id,origin_kind,experiment_count)
        VALUES ('mapping','reference',0)
    """)
    release(graph, "mapped", "mapping", "a")
    derived(graph, "mapped")
    assert [p.artifact_id for p in trace_artifacts(graph, "mapped")] == [
        "a",
        "mapped",
        "mapping",
    ]
    with pytest.raises(ValueError):
        trace_artifacts(graph, "mapping", descendants=True, descendant_limit=1)
    assert [
        p.artifact_id
        for p in trace_artifacts(graph, "mapping", descendants=True, descendant_limit=2)
    ] == ["mapped", "mapping"]
    assert graph.execute("""
        SELECT count(*) FROM kg.artifact_experiment e JOIN kg.artifact a
        ON a.id=e.artifact_id WHERE a.stable_id='mapping'
    """).fetchone() == (0,)

    release(graph, "out_of_order", "mapped")
    with pytest.raises(psycopg.errors.CheckViolation) as failure, graph.transaction():
        graph.execute("""
            INSERT INTO kg.analysis_run
              (stable_id, workflow_run, method_version, code_revision, config_sha256, container_sha256)
            VALUES ('early','batch','v1','rev',repeat('a',64),repeat('b',64));
            INSERT INTO kg.artifact(id,stable_id,run_id,experiment_count,origin_kind)
            OVERRIDING SYSTEM VALUE
            SELECT 0,'out_of_order',id,0,'derived' FROM kg.analysis_run WHERE stable_id='early'
        """)
    assert failure.value.diag.constraint_name == "input_precedes_output"


def test_late_publication(isolated: Database) -> None:
    populate(isolated, omit_publication_for="a")
    isolated.commit()
    assert isolated.execute("""
        SELECT s.publication_status FROM kg.experiment_publication_status s
        JOIN kg.experiment e ON s.experiment_id=e.id WHERE e.stable_id='a'
    """).fetchone() == ("unknown",)
    isolated.execute("""
        INSERT INTO kg.experiment_publication(experiment_id,publication_id)
        SELECT e.id,p.id FROM kg.experiment e,kg.publication p
        WHERE e.stable_id='a' AND p.stable_id='p1'
    """)
    isolated.commit()
    assert isolated.execute("""
        SELECT a.stable_id, e.initial_publication_status, s.publication_status
        FROM kg.experiment_publication ep
        JOIN kg.experiment_publication_status s USING (experiment_id)
        JOIN kg.experiment e ON e.id=ep.experiment_id
        JOIN kg.publication p ON ep.publication_id=p.id
        JOIN kg.artifact_experiment o ON o.experiment_id=ep.experiment_id
        JOIN kg.artifact a ON o.artifact_id=a.id WHERE p.stable_id='p1'
    """).fetchall() == [("a", "unknown", "linked")]
    assert [
        p.artifact_id for p in trace_artifacts(isolated, "a", descendants=True)
    ] == ["a", "mirror"]


def test_reject_unknown_and_filtered_history(graph: Database) -> None:
    with graph.transaction(force_rollback=True):
        graph.execute("UPDATE public.alembic_working SET version_num='future'")
        with pytest.raises(RuntimeError):
            trace_artifacts(graph, "a")
        with pytest.raises(RuntimeError):
            install_context(graph)
        with pytest.raises(RuntimeError):
            store_context(graph, "invalid", state="unknown")
    graph.execute("""
        CREATE ROLE lineage_reader NOLOGIN;
        GRANT USAGE ON SCHEMA kg TO lineage_reader;
        GRANT SELECT ON public.alembic_working,public.source_release,kg.artifact,kg.derivation TO lineage_reader;
        ALTER TABLE kg.derivation ENABLE ROW LEVEL SECURITY;
        SET LOCAL ROLE lineage_reader
    """)
    with pytest.raises(LookupError):
        trace_artifacts(graph, "mixed")


def test_revision_changes_before_traversal(
    committed: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    def change_after_check(db: Database) -> str:
        checked = verify_ledger(db)
        with psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname
        ) as other:
            other.execute("UPDATE public.alembic_working SET version_num='future'")
        return checked

    monkeypatch.setattr("prima_cell_kg.lineage.verify_ledger", change_after_check)
    with pytest.raises(LookupError):
        trace_artifacts(committed, "mixed")


def test_context_writer_blocks_migration(committed: Database) -> None:
    with committed.transaction():
        store_context(committed, "independent", state="independent")
        with psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=committed.info.dbname
        ) as other:
            other.execute("SET LOCAL lock_timeout='300ms'")
            with pytest.raises(psycopg.errors.LockNotAvailable):
                upgrade(other, "working", "w005_lineage")
    assert verify_revision(committed, "working", "w005_lineage") == "w005_lineage"


def test_context_install_waits_for_lineage_upgrade(isolated: Database) -> None:
    upgrade(isolated, "working", "w003_identity")
    with (
        psycopg.connect(
            os.environ["TEST_DATABASE_URL"], dbname=isolated.info.dbname
        ) as other,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        pid = other.info.backend_pid
        with isolated.transaction():
            install_lineage(isolated)
            future = pool.submit(install_context, other)
            for _ in range(500):
                if isolated.execute(
                    "SELECT pg_backend_pid() = ANY(pg_blocking_pids(%s))", (pid,)
                ).fetchone() == (True,):
                    break
                sleep(0.01)
            else:
                pytest.fail("Context installer did not wait for the migration")
        future.result(timeout=10)
        assert verify_revision(other, "working", "w005_lineage") == "w005_lineage"
