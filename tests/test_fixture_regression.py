"""Review and replay the two-context fixture with separate disposable logins."""

from hashlib import sha256
from pathlib import Path

from prima_cell_kg.admission import cutoff

from tests import test_authority
from tests.fixture_ingest import Receipt, ingest, prepare, stage_report
from tests.test_batch_handoff import verified_probe
from tests.test_evidence_fixture import DATA, EXPECTED
from tests.test_evidence_review_postgres import Sessions

pytestmark = test_authority.pytestmark
database = test_authority.database
logins = test_authority.logins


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
    return receipts


def test_fixture_admission(logins: Sessions, tmp_path: Path) -> None:
    receipts = admitted_fixture(logins, tmp_path)
    assert len({manifest.run.run_id for manifest, _, _ in receipts.values()}) == 14
    assert (
        len({manifest.run.require_container() for manifest, _, _ in receipts.values()})
        == 1
    )
