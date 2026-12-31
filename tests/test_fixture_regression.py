"""One isolated synthetic release, two restores and two restricted reads."""

import os
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
from fractions import Fraction
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.admission import cutoff
from prima_cell_kg.consensus import SCORING_VERSION, build_consensus
from prima_cell_kg.export import (
    VerifiedRelease,
    export_release,
    restore_release,
    verify_restore,
)
from prima_cell_kg.lineage import trace_artifacts
from prima_cell_kg.promotion import Reviews, requirements
from prima_cell_kg.release_storage import (
    ObjectPin,
    ReleasePin,
    archive,
    fetch,
    verify_object,
)
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import Database
from prima_cell_kg.snapshot import default_policy, freeze_default, verify_lineage
from tests import test_authority
from tests.fixture_ingest import Receipt, ingest, prepare, stage_report
from tests.fixture_reader import RELEASE, SNAPSHOT, Origin, Result, lineage, lookup
from tests.fixture_storage import Store
from tests.test_batch_handoff import verified_probe
from tests.test_evidence_fixture import DATA, EXPECTED
from tests.test_evidence_review_postgres import Sessions

pytestmark = test_authority.pytestmark
database = test_authority.database
logins = test_authority.logins


@contextmanager
def _target() -> Iterator[tuple[Database, str]]:
    database = "projection_" + uuid4().hex
    role = database + "_reader"
    loader = database + "_loader"
    db_name = sql.Identifier(database)
    with (
        psycopg.connect(os.environ["TEST_DATABASE_URL"], autocommit=True) as admin,
        ExitStack() as cleanup,
    ):
        for actor in (loader, role):
            name = sql.Identifier(actor)
            admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(name))
            cleanup.callback(admin.execute, sql.SQL("DROP ROLE {}").format(name))
        admin.execute(
            sql.SQL("CREATE DATABASE {} OWNER {}").format(
                db_name, sql.Identifier(loader)
            )
        )
        cleanup.callback(admin.execute, sql.SQL("DROP DATABASE {}").format(db_name))
        admin.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(db_name))
        with test_authority.connect(database, loader) as owner:
            yield owner, role


def _grant(db: Database, role: str) -> None:
    login = sql.Identifier(role)
    db.execute(sql.SQL("GRANT USAGE ON SCHEMA serving TO {}").format(login))
    db.execute(
        sql.SQL("""
        GRANT SELECT ON public.alembic_serving, serving.snapshot, serving.context,
           serving.relationship, serving.evidence, serving.lineage, serving.reporting TO {}
    """).format(login)
    )
    db.execute(
        sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(
            sql.Identifier(db.info.dbname),
            login,
        )
    )


type Answers = tuple[tuple[Result, tuple[Origin, ...]], ...]


def _restricted_read(
    target: Database,
    role: str,
    working_name: str,
    pins: dict[str, str],
    sealed: VerifiedRelease,
) -> Answers:
    # The disposable loader is the only login with access at this point.
    with target.transaction():
        target.execute("SELECT pg_advisory_xact_lock(735856, 1)")
        target.execute("SET LOCAL row_security = off")
        assert (
            verify_restore(target, sealed.directory, sealed.manifest_sha256) == sealed
        )
        _grant(target, role)
    assert target.execute(
        "SELECT has_database_privilege(%s, %s, 'CONNECT')",
        (role, working_name),
    ).fetchone() == (False,)
    with pytest.raises(psycopg.OperationalError):
        test_authority.connect(working_name, role).close()
    with test_authority.connect(target.info.dbname, role) as reader:
        return _read(reader, pins)


def _expected_interval(locator: str) -> tuple[Decimal | None, ...]:
    report = DATA["reports"][locator]
    if "null_ci95" not in report:
        return (None,) * 4
    return tuple(
        Decimal(str(value))
        for value in report["null_ci95"] + DATA["predicate"]["equivalence"]
    )


def _read(reader: Database, pins: dict[str, str]) -> Answers:
    with pytest.raises(errors.InsufficientPrivilege):
        reader.execute("SELECT * FROM projection.membership")
    with pytest.raises(errors.InsufficientPrivilege):
        reader.execute("UPDATE public.alembic_serving SET version_num='other'")
    with pytest.raises(LookupError):
        lookup(reader, "alpha", "absent")
    assert lookup(reader, "absent", "rest") == ()
    assert reader.execute("""
        SELECT DISTINCT locator FROM serving.evidence ORDER BY locator
    """).fetchall() == [
        (name,) for name in sorted(EXPECTED["snapshots"]["default"]["authorized"])
    ]
    assert (
        reader.execute("""
        SELECT artifact_id FROM serving.lineage
        WHERE artifact_id IN ('x','analysis','mixed','report-blocked','report-derived')
    """).fetchall()
        == []
    )
    assert (
        reader.execute("""
        SELECT artifact_id FROM serving.reporting
        WHERE artifact_id IN ('report-blocked','report-derived')
    """).fetchall()
        == []
    )
    records = []
    observed = set()
    for source, scope in (("alpha", "rest"), ("alpha", "pulse"), ("beta", "rest")):
        results = lookup(reader, source, scope)
        assert results == tuple(
            sorted(results, key=lambda x: (x.target_id, x.sign, x.assertion_id))
        )
        for result in results:
            assert (result.source_id, result.scope_id) == (source, scope)
            original = DATA["claims"][result.assertion_id]
            assert result.source_kind == result.target_kind == "protein"
            assert result.source_taxon == result.target_taxon == 1
            assert result.target_id == original["target"]
            assert result.source_id == original["regulator"]
            assert result.scope_id == original["context"]
            assert result.sign == {"activate": 1, "inhibit": -1}[original["sign"]]
            assert result.status == "descriptive"
            assert (
                result.captures_opposition
                == result.captures_qualified_null
                == "unknown"
            )
            assert result.replication == (
                "unassessed" if result.informative < 2 else "multiple_estimates"
            )
            items = lineage(reader, result)
            assert items
            records.append((result, items))
            for item in items:
                observed.add(item.locator)
                if item.outcome in {"unknown_origin", "comparison_only"}:
                    assert item.group_id is None and item.relative_stance is None
                else:
                    assert (
                        item.group_id is not None and item.relative_stance is not None
                    )
                assert item.artifact_id not in {
                    "x",
                    "analysis",
                    "mixed",
                    "report-blocked",
                    "report-derived",
                }
    default = EXPECTED["snapshots"]["default"]
    assert observed == set(default["authorized"])
    by_claim = {record.assertion_id: (record, items) for record, items in records}
    assert len(records) == len(by_claim)
    rest = {"original", "repeat", "second", "contrary", "weak", "precise"}
    pulse = {"shift", "agree", "disagree"}
    assert {
        claim: {item.locator for item in items}
        for claim, (_, items) in by_claim.items()
    } == {
        "up": rest | {"mention"},
        "down": rest,
        "reverse": pulse,
        "other": pulse,
        "next": {"link", "citation"},
    }
    for claim, agree, disagree in (
        ("reverse", "support", "opposition"),
        ("other", "opposition", "support"),
    ):
        conflict = [item for item in by_claim[claim][1] if item.outcome == "unresolved"]
        assert [(item.locator, item.relative_stance) for item in conflict] == [
            ("agree", agree),
            ("disagree", disagree),
        ]
        assert {item.experiment_id for item in conflict} == {"g"}
        assert conflict[0].group_id == conflict[1].group_id is not None
    # Check the two opposite signed queries as well as the hand-counted
    # fixture answers. Inconclusive-only observations add no unresolved vote.
    assert lineage(reader, replace(by_claim["up"][0], target_taxon=2)) == ()
    for claim in ("up", "down"):
        mirrors = {
            item.locator: item.group_id
            for item in by_claim[claim][1]
            if item.locator in {"original", "repeat"}
        }
        assert mirrors["original"] == mirrors["repeat"] is not None
    assert by_claim["down"][0].counts == (1, 2, 0, 0)
    assert by_claim["other"][0].counts == (0, 1, 0, 1)
    assert {
        (record.assertion_id, item.locator)
        for record, items in records
        for item in items
        if item.outcome == "comparison_only"
    } == {("down", "weak"), ("down", "precise")}
    assert {
        (record.assertion_id, item.locator)
        for record, items in records
        for item in items
        if item.outcome == "unknown_origin"
    } == {("up", "mention"), ("next", "citation")}
    for query in default["answers"]:
        expected = EXPECTED["answers"][query]
        record, items = by_claim[expected["claim"]]
        assert list(record.counts) == expected["counts"]
        assert record.fractions == tuple(
            Fraction(value) for value in expected["fractions"]
        )
        assert sum(record.counts) == record.voting == expected["voting"]
        assert sum(record.counts[:3]) == record.informative == expected["informative"]
        assert (
            record.voting + record.inconclusive
            == record.eligible
            == expected["eligible"]
        )
        assert record.inconclusive == len(expected["inconclusive"])
        withheld = len(expected["publication_only"])
        assert (record.unknown_origin, record.overlapping) == (withheld, 0)
        assert (record.sensitivity_low, record.sensitivity_high) == (0, withheld)
        for outcome in (
            "support",
            "opposition",
            "qualified_null",
            "unresolved",
            "inconclusive",
        ):
            experiments = {
                item.experiment_id
                for item in items
                if item.outcome == outcome and item.selected_experiment
            }
            assert experiments == set(expected[outcome])
    for _, items in records:
        for locator in {item.locator for item in items}:
            paths = [item for item in items if item.locator == locator]
            assert {item.reporting_id for item in paths} == {"report-" + locator}
            source = DATA["reports"][locator]["source"]
            assert {item.resource for item in paths} == {source}
            assert {item.observation_version for item in paths} == {"v1"}
            assert {item.reporting_version for item in paths} == {
                DATA["sources"][source]["release"]
            }
            expected_path = EXPECTED["lineage"][locator]
            assert all(item.quality_assessment == "pass" for item in paths)
            assert {item.file_sha256 for item in paths} == {"a" * 64}
            assert {item.reporting_sha256 for item in paths} == {pins[locator]}
            for item in paths:
                record_id, state = EXPECTED["technical"].get(
                    locator, (None, "unassessed")
                )
                assert item.technical_id == record_id
                assert (
                    item.confounded
                    is {"confounded": True, "unconfounded": False, "unassessed": None}[
                        state
                    ]
                )
                assert (
                    item.ci_low,
                    item.ci_high,
                    item.margin_low,
                    item.margin_high,
                ) == _expected_interval(locator)
                if item.experiment_id is not None:
                    experiment = DATA["experiments"][item.experiment_id]
                    assert item.study_id == experiment["study"]
                    assert item.experiment_publications == [experiment["paper"]]
                else:
                    assert item.experiment_publications is None
            if paths[0].publication is not None:
                paper = paths[0].publication
                assert {item.experiment_id for item in paths if item.experiment_id} == {
                    key
                    for key, row in DATA["experiments"].items()
                    if row["paper"] == paper
                }
                assert not any(item.selected_experiment for item in paths)
                assert all(item.sample_size is None for item in paths)
                assert [paths[0].publication] == expected_path
                assert all(item.outcome == "unknown_origin" for item in paths)
            else:
                assert [item.artifact_id for item in paths] == expected_path
                assert [
                    item.experiment_id for item in paths if item.selected_experiment
                ] == [expected_path[-1]]
                assert all(item.sample_size == 1 for item in paths)
    return tuple(records)


def _check_sources(db: Database, receipts: dict[str, Receipt]) -> None:
    assert db.execute("""
        SELECT e.stable_id, p.stable_id FROM kg.experiment_publication l
        JOIN kg.experiment e ON e.id=l.experiment_id
        JOIN kg.publication p ON p.id=l.publication_id ORDER BY 1
    """).fetchall() == sorted(
        (key, exp["paper"]) for key, exp in DATA["experiments"].items()
    )
    assert db.execute("""
        SELECT i.accession,e.stable_id FROM kg.identifier i
        JOIN kg.entity_mapping m ON m.identifier_id=i.id
        JOIN kg.mapping_candidate c USING(identifier_id,mapping_release)
        JOIN kg.entity e ON e.id=c.entity_id
        WHERE m.status='ambiguous' AND m.entity_id IS NULL ORDER BY 1,2
    """).fetchall() == [
        (alias, key) for alias, keys in EXPECTED["ambiguities"].items() for key in keys
    ]
    baseline = EXPECTED["answers"]["baseline"]
    for name, (_, _, review) in receipts.items():
        report = DATA["reports"][name]
        resource = report["source"]
        origin = (
            report["origin"] if "origin" in report else "citation-" + report["paper"]
        )
        path = EXPECTED["lineage"].get(name)
        if path is None:
            experiments = {"derived": ["e", "x"], "blocked": ["x"]}[name]
        elif "origin" in report:
            experiments = [path[-1]]
            assert origin == path[0]
            assert {pin.artifact_id for pin in trace_artifacts(db, origin)} == set(path)
        else:
            experiments = []
            assert path == [report["paper"]]
        stance = "support"  # Relative to its own signed claim.
        if "null_ci95" in report:
            (stance,) = (
                label
                for label in ("qualified_null", "inconclusive")
                if origin in baseline[label]
            )
        assert db.execute(
            """
            SELECT c.stable_id, a.stable_id, r.resource, r.release_version, r.file_sha256,
                   e.stance, e.ci_low, e.ci_high, e.margin_low, e.margin_high, p.stable_id,
                   e.experiment_ids, e.sample_size
            FROM kg.evidence e JOIN kg.assertion c ON e.assertion_id=c.id
            JOIN kg.artifact a ON a.id=e.artifact_id
            JOIN public.source_release r ON r.artifact_id=e.reporting_id
            LEFT JOIN kg.publication p ON p.id=e.publication_id
            WHERE e.locator=%s
        """,
            (name,),
        ).fetchall() == [
            (
                report["claim"],
                origin,
                resource,
                DATA["sources"][resource]["release"],
                review.batch.source.file_sha256,
                stance,
                *_expected_interval(name),
                report.get("paper"),
                experiments,
                len(experiments) or None,
            )
        ]
    export = Use("team", frozenset({Operation.EXPORT}))
    for key in ("x", "mixed", "a"):
        assessment = assess_rights(db, Artifact(key, "v1", "a" * 64), export)
        assert assessment.allowed == (key == "a")
        assert {
            f.artifact.artifact_id: f.reasons for f in assessment.findings if f.reasons
        } == ({} if key == "a" else {"x": ("forbidden:export",)})
    for name in ("blocked", "derived"):
        assert assess_rights(db, receipts[name][2].batch.source, export).allowed


def admitted_fixture(logins: Sessions, tmp_path: Path) -> dict[str, Receipt]:
    """Attempt every source. Consult the answer key only after interpretation."""
    working = logins["owner"]
    prepare(working)
    probe, _, _, _ = verified_probe(tmp_path)
    receipts = {}
    rejected = {}
    for name in DATA["reports"]:
        try:
            receipts[name] = ingest(logins, name, probe.container)
        except ValueError as error:
            if "Missing canonical assertion" not in str(error):
                raise
            claim = DATA["claims"][DATA["reports"][name]["claim"]]
            if "sign" not in claim:
                rejected[name] = "missing_sign"
            else:
                candidates = [
                    key
                    for key, protein in DATA["proteins"].items()
                    if claim["regulator"] in protein["aliases"]
                ]
                assert len(candidates) > 1
                rejected[name] = "ambiguous_identifier"
    assert rejected == EXPECTED["rejections"]
    assert set(receipts) == set(DATA["reports"]) - set(rejected)
    assert working.execute("""
        SELECT staged_sha256, reason, review_sha256 FROM kg.admission_rejection
        WHERE stage='projection' ORDER BY staged_sha256
    """).fetchall() == sorted(
        (sha256(stage_report(name)).hexdigest(), "invalid", None) for name in rejected
    )
    assert working.execute("""
        SELECT locator,coverage FROM kg.admission_change ORDER BY locator
    """).fetchall() == [
        (
            name,
            "individual" if DATA["reports"][name]["source"] == "digest" else "sample",
        )
        for name in sorted(receipts)
    ]
    rows = working.execute(
        """
        SELECT locator,reporting_id FROM kg.admitted_at(%s) ORDER BY locator
    """,
        (cutoff(working),),
    ).fetchall()
    assert rows == [(name, "report-" + name) for name in sorted(receipts)]
    assert working.execute("SELECT count(*) FROM kg.evidence").fetchone() == (
        len(receipts),
    )
    # The synthetic restrictions for x allow processing but forbid export.
    assert working.execute("""
        SELECT locator FROM kg.evidence WHERE locator IN ('blocked','derived') ORDER BY locator
    """).fetchall() == [("blocked",), ("derived",)]
    assert working.execute("""
        SELECT experiment_ids, sample_size FROM kg.evidence WHERE locator='derived'
    """).fetchone() == (["e", "x"], 2)
    _check_sources(working, receipts)
    return receipts


def _retrieve(sealed: VerifiedRelease, root: Path) -> Path:
    writer = Store()
    reader = Store(objects=writer.objects)
    checked: list[ObjectPin] = []

    def verify(pin: ObjectPin) -> str:
        checked.append(pin)
        return verify_object(
            reader, pin, bucket=writer.name, prefix="closed/", release_id=RELEASE
        )

    receipt = archive(
        writer, sealed, bucket=writer.name, prefix="closed/", verify=verify
    )
    assert receipt == ReleasePin(RELEASE, tuple(checked))
    root.mkdir()
    directory = fetch(
        reader,
        receipt,
        root,
        bucket=writer.name,
        prefix="closed/",
        manifest_sha256=sealed.manifest_sha256,
    )
    assert directory.parent == root and directory != sealed.directory
    return directory


@dataclass(frozen=True)
class Sealed:
    release: VerifiedRelease
    selected: tuple[Reviews, ...]
    required: object
    pins: dict[str, str]
    answers: Answers


def seal(logins: Sessions, scratch: Path, root: Path) -> Sealed:
    """Run the whole pipeline once and keep the sealed release under root."""
    working = logins["owner"]
    receipts = {
        name: Reviews(*receipt)
        for name, receipt in admitted_fixture(logins, scratch).items()
    }
    assert len({record.manifest.run.run_id for record in receipts.values()}) == 14
    assert (
        len({record.manifest.run.require_container() for record in receipts.values()})
        == 1
    )
    selection = freeze_default(
        working,
        release_id=RELEASE,
        snapshot_id=SNAPSHOT,
        audience="team",
        policy_sha256=sha256(default_policy("team")).hexdigest(),
        scoring_version=SCORING_VERSION,
    )
    assert len(selection.evidence_ids) == len(
        EXPECTED["snapshots"]["default"]["authorized"]
    )
    locators = {
        str(row[0])
        for row in working.execute(
            """SELECT e.locator FROM kg.snapshot_membership m
               JOIN kg.evidence e ON e.stable_id = m.evidence_id
               WHERE m.snapshot_id = %s""",
            (SNAPSHOT,),
        )
    }
    assert locators == set(EXPECTED["snapshots"]["default"]["authorized"])
    selected = tuple(receipts[name] for name in sorted(locators))
    with pytest.raises(ValueError, match="reviews"):
        requirements(working, SNAPSHOT, selected[:-1])
    with pytest.raises(ValueError, match="reviews"):
        requirements(working, SNAPSHOT, tuple(receipts.values()))
    required = requirements(working, SNAPSHOT, selected)
    assert {scope for scope, _ in required} == {"report-" + name for name in locators}
    results = build_consensus(working, SNAPSHOT)
    assert results == build_consensus(working, SNAPSHOT)
    working.execute(
        sql.SQL("REVOKE CONNECT ON DATABASE {} FROM PUBLIC").format(
            sql.Identifier(working.info.dbname)
        )
    )
    pins = {name: receipts[name].evidence.batch.source.file_sha256 for name in locators}
    with _target() as (target, role):
        sealed = export_release(working, target, root, SNAPSHOT)
        answers = _restricted_read(target, role, working.info.dbname, pins, sealed)
    return Sealed(sealed, selected, required, pins, answers)


def test_sealed_fixture(logins: Sessions, tmp_path: Path) -> None:
    working = logins["owner"]
    result = seal(logins, tmp_path, tmp_path)
    sealed = result.release
    directory = _retrieve(sealed, tmp_path / "retrieved")
    with _target() as (target, role):
        with working.transaction():
            working.execute("SET LOCAL row_security = off")
            verify_lineage(working, SNAPSHOT)
            assert requirements(working, SNAPSHOT, result.selected) == result.required
            restored = restore_release(target, directory, sealed.manifest_sha256)
            assert restored == replace(sealed, directory=directory)
        assert (
            _restricted_read(target, role, working.info.dbname, result.pins, restored)
            == result.answers
        )
