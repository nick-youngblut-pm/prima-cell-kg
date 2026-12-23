"""Review and replay the two-context fixture with separate disposable logins."""

from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from prima_cell_kg.admission import cutoff
from prima_cell_kg.lineage import trace_artifacts
from prima_cell_kg.rights import Artifact, Operation, Use, assess_rights
from prima_cell_kg.schema import Database
from tests import test_authority
from tests.fixture_ingest import Receipt, ingest, prepare, stage_report
from tests.test_batch_handoff import verified_probe
from tests.test_evidence_fixture import DATA, EXPECTED
from tests.test_evidence_review_postgres import Sessions

pytestmark = test_authority.pytestmark
database = test_authority.database
logins = test_authority.logins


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
        bounds: tuple[Decimal | None, ...] = (None,) * 4
        if "null_ci95" in report:
            (stance,) = (
                label
                for label in ("qualified_null", "inconclusive")
                if origin in baseline[label]
            )
            bounds = tuple(
                Decimal(str(value))
                for value in report["null_ci95"] + DATA["predicate"]["equivalence"]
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
                *bounds,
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


def test_fixture_admission(logins: Sessions, tmp_path: Path) -> None:
    receipts = admitted_fixture(logins, tmp_path)
    assert len({manifest.run.run_id for manifest, _, _ in receipts.values()}) == 14
    assert (
        len({manifest.run.require_container() for manifest, _, _ in receipts.values()})
        == 1
    )
