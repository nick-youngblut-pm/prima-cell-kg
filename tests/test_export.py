"""Synthetic release, private reconstruction and failure isolation."""

import json
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg import export, snapshot
from prima_cell_kg._projection import TABLES
from prima_cell_kg.consensus import SCORING_VERSION, build_consensus
from prima_cell_kg.context import Component, store_context
from prima_cell_kg.development import VIEWS
from prima_cell_kg.evidence import group_reports, load_reports
from prima_cell_kg.export import export_release, restore_release, verify_projection
from prima_cell_kg.release_storage import ObjectPin, archive, fetch, verify_object
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import freeze_default
from tests import test_schema, test_snapshot
from tests.fixture_storage import Store
from tests.test_lineage import release
from tests.test_snapshot import POLICY, version

empty_db = test_schema.empty_db
graph = test_snapshot.graph

pytestmark = pytest.mark.postgres


@contextmanager
def _closed_database() -> Iterator[Database]:
    """The disposable cluster setup identity plays the provisioner in CI only."""
    dsn = os.environ["TEST_DATABASE_URL"]
    name = "projection_" + uuid4().hex
    with psycopg.connect(dsn, autocommit=True) as admin:
        identifier = sql.Identifier(name)
        admin.execute(sql.SQL("CREATE DATABASE {}").format(identifier))
        try:
            admin.execute(
                sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(identifier)
            )
            with psycopg.connect(dsn, dbname=name) as connection:
                yield connection
        finally:
            admin.execute(sql.SQL("DROP DATABASE {}").format(identifier))


def _freeze(db: Database) -> None:
    freeze_default(
        db,
        release_id="reserved",
        snapshot_id="example",
        audience="team",
        policy_sha256=POLICY,
        scoring_version=SCORING_VERSION,
    )


def test_upgrade_preserves_baseline(empty_db: Database) -> None:
    db = empty_db
    upgrade(db, "serving", "s000_base")
    db.execute("CREATE TABLE public.seed(id bigint PRIMARY KEY)")
    db.execute("INSERT INTO public.seed VALUES (42)")
    db.commit()
    assert verify_revision(db, "serving", "s000_base") == "s000_base"
    for _ in range(2):
        upgrade(db, "serving", "s001_projection")
        verify_revision(db, "serving", "s001_projection")
        assert db.execute("SELECT id FROM public.seed").fetchall() == [(42,)]
        assert db.execute("SELECT * FROM serving.relationship").fetchall() == []
        with pytest.raises(errors.ForeignKeyViolation), db.transaction():
            db.execute(
                "INSERT INTO projection.membership VALUES (repeat('1',64),'missing',repeat('2',64))"
            )
    db.execute("UPDATE public.alembic_serving SET version_num='future'")
    with pytest.raises(RuntimeError):
        verify_revision(db, "serving", "s001_projection")


def _queries(db: Database, revision: str = export.SERVING) -> list[tuple[object, ...]]:
    verify_revision(db, "serving", revision)
    assert (
        db.execute("""
        SELECT to_regnamespace('kg'), to_regnamespace('authority'),
               to_regnamespace('snapshot_catalog'), to_regclass('public.source_release'),
               to_regclass('public.alembic_working'), to_regclass('public.alembic_protected')
    """).fetchone()
        == (None,) * 6
    )
    assert db.execute("""SELECT release_id, snapshot_id, policy_sha256
                         FROM serving.snapshot""").fetchone() == (
        "reserved",
        "example",
        POLICY,
    )
    assert db.execute("""SELECT source_id, source_kind, source_taxon,
                         target_id, target_kind, target_taxon
        FROM serving.relationship WHERE assertion_id='up'""").fetchone() == (
        "alpha",
        "protein",
        1,
        "beta",
        "protein",
        1,
    )
    assert db.execute("""SELECT support_fraction, opposition_fraction, qualified_null_fraction
        FROM serving.relationship WHERE assertion_id='up'""").fetchone() == (
        Decimal("0.5"),
        Decimal("0.25"),
        Decimal("0.25"),
    )
    assert not db.execute("""SELECT FROM serving.lineage
                             WHERE artifact_id IN ('x','mixed','analysis')""").fetchall()
    assert db.execute(
        """SELECT artifact_id FROM serving.lineage
        WHERE evidence_id=%s ORDER BY 1""",
        (version("citation"),),
    ).fetchall() == [("b",), ("c",), ("review",)]
    assert (
        db.execute("""SELECT e.reporting_id, r.release_version FROM serving.evidence e
        JOIN serving.reporting r ON r.evidence_id=e.evidence_id AND r.artifact_id=e.reporting_id
        WHERE claim_id='up' AND locator IN ('original','repeat') ORDER BY 1""").fetchall()
        == [("atlas", "1"), ("digest", "2")]
    )
    assert db.execute("""SELECT count(DISTINCT group_id) FROM serving.evidence
        WHERE claim_id='up' AND locator IN ('original','repeat')""").fetchone() == (1,)
    assert (
        db.execute("""SELECT locator, group_id, relative_stance FROM serving.evidence
        WHERE claim_id='down' AND outcome='comparison_only' ORDER BY 1""").fetchall()
        == [("precise", None, None), ("weak", None, None)]
    )
    assert not db.execute("""SELECT FROM information_schema.views
        WHERE table_schema='serving' AND is_updatable <> 'NO'""").fetchall()
    assert (
        db.execute("""SELECT count(*) FROM pg_indexes WHERE schemaname='projection'
        AND indexname IN ('incoming','outgoing','by_source','descendants','by_assertion')""").fetchone()
        == (5,)
    )
    return db.execute("""SELECT claim_id, locator, relative_stance, outcome
                         FROM serving.evidence ORDER BY 1,2""").fetchall()


def test_restore_without_upstream(graph: Database, tmp_path: Path) -> None:
    _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as first:
        result = export_release(graph, first, tmp_path, "example")
        path = result.directory
        manifest = (path / "manifest.json").read_bytes()
        assert sha256(manifest).hexdigest() == result.manifest_sha256
        assert json.loads(manifest)["membership_sha256"] == result.membership_sha256
        with pytest.raises(FileExistsError):
            export_release(graph, first, tmp_path, "example")
        expected = _queries(first)
        first.execute("SET LOCAL row_security = off")
        with graph.transaction():
            graph.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            graph.execute("SET LOCAL row_security = off")
            verify_projection(graph, first, result)
            first.execute("UPDATE projection.evidence SET locator='changed'")
            with pytest.raises(ValueError, match="differs"):
                verify_projection(graph, first, result)
            first.rollback()
        with pytest.raises(RuntimeError, match="empty"):
            restore_release(first, path, result.manifest_sha256)
        assert _queries(first) == expected
    graph.close()
    with _closed_database() as restored:
        assert restore_release(restored, path, result.manifest_sha256) == result
        with pytest.raises(RuntimeError, match="caller transaction"):
            export.verify_restore(restored, path, result.manifest_sha256)
        with restored.transaction():
            restored.execute("SET LOCAL row_security = off")
            assert (
                export.verify_restore(restored, path, result.manifest_sha256) == result
            )
            assert _queries(restored) == expected
            restored.execute("DELETE FROM projection.consensus_input")
            with pytest.raises(ValueError, match="closure"):
                export.verify_restore(restored, path, result.manifest_sha256)


def test_prior_sealed_revision(graph: Database, tmp_path: Path) -> None:
    """Artifacts sealed before s002 keep their format, archive and restore."""
    prior = "s001_projection"
    # The digest every s001 manifest carries. It must never change.
    assert export._schema_digest(export.FORMATS[prior][0]) == (
        "5396be5fd03b5019e88862ff286b48e35630864e5f082fcc9fa8a6af2899a4bc"
    )
    _freeze(graph)
    build_consensus(graph, "example")
    with graph.transaction():
        graph.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        graph.execute("SET LOCAL row_security = off")
        rows = export._working(graph, "example", prior)
        answers = export._answers(graph, "example", working=True)
    graph.close()
    # Construct synthetic prior bytes without altering any migration table.
    header = list(rows["snapshot"][0])
    index = TABLES[0].columns.split().index("working_revision")
    # Later snapshots can hold details that the prior format cannot show.
    for unsupported in ("w008_snapshot", export.WORKING):
        header[index] = unsupported
        rows["snapshot"] = [tuple(header)]
        with pytest.raises(ValueError, match="Incompatible"):
            export._stage(tmp_path / "older", rows, answers)
    header[index] = "w009_consensus"
    rows["snapshot"] = [tuple(header)]
    path = tmp_path / "prior"
    manifest = export._stage(path, rows, answers)
    assert json.loads(manifest)["working_revision"] == "w009_consensus"
    (path / "manifest.json").write_bytes(manifest)
    digest = sha256(manifest).hexdigest()
    with _closed_database() as db:
        sealed = restore_release(db, path, digest)
    store = Store()

    def verify(pin: ObjectPin) -> str:
        return verify_object(
            Store(objects=store.objects),
            pin,
            bucket=store.name,
            prefix="closed/",
            release_id=sealed.release_id,
        )

    receipt = archive(store, sealed, bucket=store.name, prefix="closed/", verify=verify)
    root = tmp_path / "fetched"
    root.mkdir()
    path = fetch(
        Store(objects=store.objects),
        receipt,
        root,
        bucket=store.name,
        prefix="closed/",
        manifest_sha256=digest,
    )
    with _closed_database() as db:
        release = restore_release(db, path, digest)
        assert release == replace(sealed, directory=path)
        with db.transaction():
            db.execute("SET LOCAL row_security = off")
            assert export.verify_restore(db, path, digest) == release
            assert export._answers(db, "example", working=False) == answers
            before = _queries(db, prior)
        db.commit()
        for _ in range(2):
            upgrade(db, "serving", export.SERVING)
            assert _queries(db) == before
            assert db.execute("""SELECT DISTINCT serving_revision, technical_id, confounded
                FROM serving.snapshot CROSS JOIN serving.evidence""").fetchall() == [
                (prior, None, None)
            ]
            db.commit()
        # The upgraded copy still answers but no longer matches its release.
        with db.transaction(), pytest.raises(RuntimeError, match="revision"):
            db.execute("SET LOCAL row_security = off")
            export.verify_restore(db, path, digest)


@pytest.mark.parametrize("frozen", ["w009_consensus", "w010_admission_lock"])
def test_prior_snapshot_exports_in_the_current_format(
    graph: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, frozen: str
) -> None:
    """A snapshot reserved before the upgrade needs no fresh freeze."""
    with monkeypatch.context() as patch:
        patch.setattr(snapshot, "verify_revision", lambda *_: frozen)
        _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as db:
        result = export_release(graph, db, tmp_path, "example")
        assert result.serving_revision == export.SERVING
        _queries(db)
        assert db.execute("""SELECT DISTINCT working_revision, serving_revision, technical_id
            FROM serving.snapshot CROSS JOIN serving.evidence""").fetchall() == [
            (frozen, export.SERVING, None)
        ]
    with _closed_database() as db:
        assert restore_release(db, result.directory, result.manifest_sha256) == result


def test_removed_reports_stay_with_the_owner(graph: Database, tmp_path: Path) -> None:
    """One more hidden report changes the owner's count and nothing released."""
    names = ["release_id", "snapshot_id", "source_cutoff"]
    derived = ["logical_sha256", "consensus_sha256", "parent_sha256"]
    released = []
    for name, removed in (("before", 3), ("after", 4)):
        freeze_default(
            graph,
            release_id="release-" + name,
            snapshot_id=name,
            audience="team",
            policy_sha256=POLICY,
            scoring_version=SCORING_VERSION,
        )
        build_consensus(graph, name)
        assert test_snapshot.excluded(graph, name)["up"] == removed
        graph.commit()
        with _closed_database() as db:
            result = export_release(graph, db, tmp_path, name)
            views = {
                view: sorted(
                    json.dumps(row[0], sort_keys=True)
                    for row in db.execute(
                        sql.SQL("SELECT to_jsonb(v) - %s::text[] FROM {} v").format(
                            sql.Identifier("serving", view)
                        ),
                        (names,),
                    )
                )
                for view in VIEWS
            }
        manifest = json.loads((result.directory / "manifest.json").read_bytes())
        for key in names + derived:
            del manifest[key]
        released.append((views, manifest))
        with graph.transaction():
            test_snapshot.seed_report(graph, "concealed-" + name, "x", "up")
    assert released[0] == released[1]


def test_shared_sample_bounds_stay_outside_the_vote(
    graph: Database, tmp_path: Path
) -> None:
    """Two experiments share one of their samples, so neither can vote."""
    db = graph
    with db.transaction():
        db.execute("""
            INSERT INTO kg.study(stable_id,accession) VALUES ('shared','shared');
            INSERT INTO kg.sample(stable_id,accession,study_id)
            SELECT name,name,id FROM kg.study, unnest(ARRAY['n1','n2','n3']) AS name
            WHERE stable_id='shared';
        """)
        for name, samples in (("left", ["n1", "n2"]), ("right", ["n2", "n3"])):
            release(db, name)
            db.execute(
                """INSERT INTO kg.experiment(stable_id,study_id,assay,sample_count)
                   SELECT %s,id,'activity_panel',2 FROM kg.study WHERE stable_id='shared'""",
                (name,),
            )
            db.execute(
                """INSERT INTO kg.experiment_sample
                   SELECT e.id,s.id,e.study_id FROM kg.experiment e, kg.sample s
                   WHERE e.stable_id=%s AND s.stable_id=ANY(%s)""",
                (name, samples),
            )
            db.execute(
                """INSERT INTO kg.dataset_version(stable_id,accession,version,manifest_sha256)
                   VALUES (%s,%s,'v1',repeat('d',64))""",
                (name, name),
            )
            db.execute(
                """INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
                   SELECT stable_id,id,1 FROM kg.dataset_version WHERE stable_id=%s""",
                (name,),
            )
            db.execute(
                """INSERT INTO kg.artifact_experiment
                   SELECT a.id,e.id FROM kg.artifact a JOIN kg.experiment e USING (stable_id)
                   WHERE a.stable_id=%s""",
                (name,),
            )
        db.execute("""
            INSERT INTO terms_observation
              (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
            SELECT artifact_id,1,repeat('e',64),'https://example.org/terms',now()
            FROM source_release WHERE artifact_id IN ('left','right');
            INSERT INTO license_decision
              (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
               cost,permissions,providers,notices,required_controls)
            SELECT s.artifact_id,1,1,d.evaluator,d.status,d.audience,now(),d.cost,d.permissions,
                   d.providers,d.notices,d.required_controls
            FROM license_decision d, source_release s
            WHERE d.artifact_id='atlas' AND s.artifact_id IN ('left','right');
        """)
        for name in ("left", "right"):
            test_snapshot.seed_report(db, name, name, "next")
    _freeze(db)
    build_consensus(db, "example")
    # One vote remains from the original panel. The paper-only citation and
    # both withheld experiments could each add at most one more.
    columns = """SELECT eligible, voting, support_fraction, unknown_origin,
                        overlapping, sensitivity_low, sensitivity_high FROM """
    expected = (1, 1, Decimal(1), 1, 2, 0, 3)
    ids = frozenset(version(n) for n in ("link", "citation", "left", "right"))
    grouping = group_reports(list(load_reports(db, ids).values()))
    assert grouping.sensitivity_bounds == expected[-2:]
    assert (
        db.execute(
            columns + "kg.consensus_fraction WHERE assertion_id='next'"
        ).fetchone()
        == expected
    )
    db.commit()
    with _closed_database() as target:
        export_release(db, target, tmp_path, "example")
        assert (
            target.execute(
                columns + "serving.relationship WHERE assertion_id='next'"
            ).fetchone()
            == expected
        )


def _still_empty(db: Database) -> None:
    with db.transaction():
        assert db.execute("""SELECT to_regnamespace('serving'), to_regnamespace('projection'),
                             to_regclass('public.alembic_serving')""").fetchone() == (
            None,
            None,
            None,
        )


def test_refuse_damaged_or_incompatible_release(
    graph: Database, tmp_path: Path
) -> None:
    _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as first:
        result = export_release(graph, first, tmp_path, "example")
    path = result.directory
    with _closed_database() as db:
        with pytest.raises(ValueError, match="checksum"):
            restore_release(db, path, "0" * 64)
        manifest = path / "manifest.json"
        original = manifest.read_bytes()
        for key in (
            "format",
            "schema_sha256",
            "working_revision",
            "serving_revision",
            "logical_sha256",
        ):
            changed = export._canonical({**json.loads(original), key: "future"})
            manifest.write_bytes(changed)
            with pytest.raises(ValueError):
                restore_release(db, path, sha256(changed).hexdigest())
        manifest.write_bytes(original)
        for file in ("release.json", export._file(TABLES[-1])):
            item = path / file
            saved = item.read_bytes()
            item.write_bytes(saved[:-1])
            with pytest.raises(ValueError, match="checksum"):
                restore_release(db, path, result.manifest_sha256)
            item.unlink()
            with pytest.raises(ValueError, match="Missing"):
                restore_release(db, path, result.manifest_sha256)
            item.write_bytes(saved)
        # Re-pin intentionally inconsistent synthetic inventories to exercise
        # physical schema and count checks independently of outer checksums.
        parent = path / "release.json"
        saved_parent = parent.read_bytes()
        for change in ("path", "rows", "columns"):
            inventory = json.loads(saved_parent)
            entry = inventory["files"][-1]
            data_file = path / entry["path"]
            saved_file = data_file.read_bytes()
            if change == "columns":
                other = (path / inventory["files"][0]["path"]).read_bytes()
                data_file.write_bytes(other)
                entry.update(size=len(other), sha256=sha256(other).hexdigest())
            elif change == "rows":
                entry["rows"] += 1
            else:
                entry["path"] = "../other"
            parent.write_bytes(export._canonical(inventory))
            updated = export._canonical(
                {
                    **json.loads(original),
                    "parent_sha256": sha256(parent.read_bytes()).hexdigest(),
                }
            )
            manifest.write_bytes(updated)
            with pytest.raises(ValueError, match="columns|row count"):
                restore_release(db, path, sha256(updated).hexdigest())
            data_file.write_bytes(saved_file)
        manifest.write_bytes(original)
        parent.write_bytes(saved_parent)
        _still_empty(db)
        upgrade(db, "serving", "s000_base")
        db.execute("UPDATE public.alembic_serving SET version_num='future'")
        db.commit()
        with pytest.raises(RuntimeError):
            restore_release(db, path, result.manifest_sha256)
        assert db.execute("SELECT to_regnamespace('serving')").fetchone() == (None,)


@pytest.mark.parametrize(
    ("table", "reason"),
    [("dependency", "closure"), ("term", "context digest"), ("experiment", "closure")],
)
def test_no_manifest_before_verified_load(
    graph: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    table: str,
    reason: str,
) -> None:
    _freeze(graph)
    with _closed_database() as db:
        with pytest.raises(ValueError, match="consensus"):
            export_release(graph, db, tmp_path, "example")
        build_consensus(graph, "example")
        original = export._working

        def incorrect_detail(working: Database, snapshot_id: str) -> export.Rows:
            rows = original(working, snapshot_id)
            if table == "experiment":
                # Preserve link count and one genuine match for the citation.
                # Its second experiment must still belong to its own lineage.
                swap = {"c": ["p5"], "f": ["p2"]}
                rows[table] = [
                    (*row[:-1], swap.get(str(row[1]), row[-1])) for row in rows[table]
                ]
            else:
                rows[table].pop()
            return rows

        monkeypatch.setattr(export, "_working", incorrect_detail)
        with pytest.raises(ValueError, match=reason):
            export_release(graph, db, tmp_path, "example")
        _still_empty(db)
        assert not list(tmp_path.rglob("manifest.json"))
        assert not graph.execute("SELECT FROM snapshot_catalog.manifest").fetchall()


def test_component_identity_and_context_closure(
    graph: Database, tmp_path: Path
) -> None:
    with graph.transaction():
        graph.execute("""INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
                         VALUES ('edit','gene',2,'edit'), ('unused','gene',3,'unused')""")
        store_context(
            graph,
            "intervention",
            design="interventional",
            components=[Component("genetic", "edit", step=1, onset_s=Decimal("3.10"))],
        )
        graph.execute("""INSERT INTO kg.assertion
            (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
             is_symmetric,sign_rule,sign,mechanism,source_state,target_state)
            SELECT 'treated',predicate,source_id,source_kind,target_id,target_kind,'intervention',
                   is_symmetric,sign_rule,sign,mechanism,source_state,target_state
            FROM kg.assertion WHERE stable_id='up'""")
        test_snapshot.seed_report(graph, "intervention", "a", "treated")
    _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as db:
        export_release(graph, db, tmp_path, "example")
        assert db.execute("""SELECT entity, entity_kind, entity_taxon
                            FROM serving.component""").fetchall() == [
            ("edit", "gene", 2)
        ]
        assert not db.execute(
            "SELECT FROM projection.entity WHERE entity_id='unused'"
        ).fetchall()
    with graph.transaction():
        graph.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        graph.execute("SET LOCAL row_security = off")
        rows = export._working(graph, "example")
    rows["entity"].remove(("edit", "gene", 2))
    directory = tmp_path / "incomplete"
    manifest = export._stage(directory, rows, "0" * 64)
    with _closed_database() as db:
        with pytest.raises(errors.ForeignKeyViolation):
            export._load(db, directory, manifest)
        _still_empty(db)


def test_hidden_peer_session_blocks_nonprivileged_loader() -> None:
    with (
        _closed_database() as db,
        psycopg.connect(os.environ["TEST_DATABASE_URL"], dbname=db.info.dbname),
        db.transaction(force_rollback=True),
    ):
        role = sql.Identifier("loader." + uuid4().hex)
        db.execute(sql.SQL("CREATE ROLE {} NOLOGIN").format(role))
        db.execute(sql.SQL("SET LOCAL ROLE {}").format(role))
        with pytest.raises(RuntimeError, match="closed"):
            export._check_target(db)


def test_no_extra_member_or_changed_scope(graph: Database, tmp_path: Path) -> None:
    _freeze(graph)
    build_consensus(graph, "example")
    with graph.transaction():
        graph.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        graph.execute("SET LOCAL row_security = off")
        rows = export._working(graph, "example")
    with _closed_database() as db:
        rows["origin"].append((version("derived"), "a", 1, 1))
        header = list(rows["snapshot"][0])
        header[TABLES[0].columns.split().index("origin_count")] = len(rows["origin"])
        rows["snapshot"] = [tuple(header)]
        directory = tmp_path / "invalid"
        manifest = export._stage(directory, rows, "0" * 64)
        with pytest.raises(errors.ForeignKeyViolation):
            export._load(db, directory, manifest)
        _still_empty(db)
        graph.execute(
            """INSERT INTO kg.artifact_exclusion (policy_sha256, artifact_id, reason)
                         SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id='a'""",
            (POLICY,),
        )
        graph.commit()
        with pytest.raises(PermissionError):
            export_release(graph, db, tmp_path, "example")
        _still_empty(db)


def test_empty_snapshot_requires_private_database(
    empty_db: Database, tmp_path: Path
) -> None:
    upgrade(empty_db, "working")
    _freeze(empty_db)
    build_consensus(empty_db, "example")
    with _closed_database() as db:
        db.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO PUBLIC").format(
                sql.Identifier(db.info.dbname)
            )
        )
        db.commit()
        root = tmp_path / "failed"
        root.mkdir()
        with pytest.raises(RuntimeError, match="closed"):
            export_release(empty_db, db, root, "example")
        _still_empty(db)
        assert not list(root.rglob("manifest.json"))
    with _closed_database() as db:
        release = export_release(empty_db, db, tmp_path, "example")
        assert release.membership_sha256 == sha256(b"").hexdigest()
        assert db.execute("SELECT * FROM serving.relationship").fetchall() == []


def test_repeated_reporting_parent_is_one_dependency(
    graph: Database, tmp_path: Path
) -> None:
    with graph.transaction():
        release(graph, "summary", "atlas", "atlas")
        graph.execute("""
            INSERT INTO terms_observation
              (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
            VALUES ('summary',1,repeat('e',64),'https://example.org/terms',now());
            INSERT INTO license_decision
              (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
               cost,permissions,providers,notices,required_controls)
            SELECT 'summary',1,1,evaluator,status,audience,now(),cost,permissions,
                   providers,notices,required_controls
            FROM license_decision WHERE artifact_id='atlas'
        """)
        test_snapshot.seed_report(graph, "summary", "f", "reverse", reporter="summary")
    _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as db:
        export_release(graph, db, tmp_path, "example")
        assert db.execute("""SELECT parent_id FROM serving.dependency
                              WHERE child_id='summary'""").fetchall() == [("atlas",)]


def test_denied_reporter_cannot_reuse_allowed_observation(
    graph: Database, tmp_path: Path
) -> None:
    _freeze(graph)
    build_consensus(graph, "example")
    with graph.transaction():
        graph.execute("""
            INSERT INTO public.license_decision (
                artifact_id, terms_version, decision_version, evaluator, status, audience,
                effective_at, cost, permissions, providers, notices, required_controls)
            VALUES ('digest', 1, 2, 'tester', 'denied', 'team', now(), 'free', '{}','{}','{}','{}')
        """)
    with _closed_database() as db:
        with pytest.raises(PermissionError):
            export_release(graph, db, tmp_path, "example")
        _still_empty(db)
        with graph.transaction():
            test_snapshot.seed_report(
                graph, "secondary", "f", "reverse", reporter="synthesis"
            )
        freeze_default(
            graph,
            release_id="next",
            snapshot_id="revised",
            audience="team",
            policy_sha256=POLICY,
            scoring_version=SCORING_VERSION,
        )
        build_consensus(graph, "revised")
        export_release(graph, db, tmp_path, "revised")
        assert db.execute("""SELECT DISTINCT locator FROM serving.evidence
            WHERE locator IN ('original','repeat')""").fetchall() == [("original",)]
        assert not db.execute(
            "SELECT FROM serving.reporting WHERE artifact_id='digest'"
        ).fetchall()
        assert db.execute(
            "SELECT artifact_id FROM serving.reporting WHERE evidence_id=%s ORDER BY 1",
            (version("secondary"),),
        ).fetchall() == [("a",), ("atlas",), ("synthesis",)]
        assert db.execute(
            "SELECT artifact_id FROM serving.lineage WHERE evidence_id=%s",
            (version("secondary"),),
        ).fetchall() == [("f",)]


def test_selected_experiments_are_distinct_from_ancestry(
    graph: Database, tmp_path: Path
) -> None:
    with graph.transaction():
        test_snapshot.seed_report(graph, "unknown", "a", "up", independence="unknown")
        test_snapshot.seed_report(
            graph, "single", "review", "up", experiment_ids=("b",), sample_size=17
        )
    _freeze(graph)
    build_consensus(graph, "example")
    with _closed_database() as db:
        export_release(graph, db, tmp_path, "example")
        assert db.execute("""SELECT DISTINCT experiment_ids, sample_size, quality_assessment
            FROM serving.evidence WHERE locator='single'""").fetchall() == [
            (["b"], 17, "pass")
        ]
        assert db.execute(
            """SELECT artifact_id, selected_experiment FROM serving.lineage
            WHERE evidence_id=%s ORDER BY 1""",
            (version("single"),),
        ).fetchall() == [("b", True), ("c", False), ("review", False)]
        assert not db.execute(
            """SELECT FROM serving.lineage
            WHERE evidence_id=%s AND selected_experiment""",
            (version("citation"),),
        ).fetchall()
        assert db.execute(
            """SELECT experiment_id FROM serving.lineage
            WHERE evidence_id=%s AND selected_experiment""",
            (version("original"),),
        ).fetchall() == [("a",)]
        assert db.execute("""SELECT group_id, relative_stance, experiment_ids, outcome
            FROM serving.evidence WHERE locator='unknown'""").fetchall() == [
            (None, None, [], "unknown_origin")
        ]
        assert not db.execute(
            """SELECT FROM serving.lineage WHERE evidence_id=%s AND selected_experiment""",
            (version("unknown"),),
        ).fetchall()
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(
                "UPDATE projection.evidence SET experiment_ids='{}' WHERE locator='single'"
            )
