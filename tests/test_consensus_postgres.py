"""The builder writes only the selected snapshot and verifies all stored rows."""

from decimal import Decimal
from fractions import Fraction

import pytest
from psycopg import errors
from psycopg.pq import TransactionStatus

from prima_cell_kg.consensus import (
    SCORING_VERSION,
    build_consensus,
    install_consensus,
    verify_consensus,
)
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import freeze_default
from tests import test_schema, test_snapshot
from tests.test_snapshot import POLICY, version

pytestmark = pytest.mark.postgres
empty_db = test_schema.empty_db
graph = test_snapshot.graph


def test_upgrade_preserves_reservation(empty_db: Database) -> None:
    db = empty_db
    upgrade(db, "working", "w008_snapshot")
    db.execute(
        """INSERT INTO kg.release (release_id, source_cutoff, working_revision, scoring_version)
           VALUES ('prior', 0, 'w008_snapshot', %s)""",
        (SCORING_VERSION,),
    )
    for _ in range(2):
        db.commit()
        install_consensus(db)
        assert db.info.transaction_status == TransactionStatus.IDLE
        assert verify_revision(db, "working", "w009_consensus") == "w009_consensus"
        assert db.execute("SELECT release_id, status FROM kg.release").fetchall() == [
            ("prior", "unpublished")
        ]
        for sql in ("DELETE FROM kg.release", "TRUNCATE kg.consensus_input"):
            with pytest.raises(errors.CheckViolation), db.transaction():
                db.execute(sql)
    db.commit()
    for _ in range(2):
        upgrade(db, "working", "w010_admission_lock")
        verify_revision(db, "working", "w010_admission_lock")
        assert db.execute("SELECT release_id, status FROM kg.release").fetchall() == [
            ("prior", "unpublished")
        ]
        db.commit()
    upgrade(db, "working")
    db.commit()
    assert not _freeze(db, "empty")
    assert build_consensus(db, "empty") == verify_consensus(db, "empty") == ()


def _freeze(db: Database, name: str, scoring: str = SCORING_VERSION) -> frozenset[str]:
    return freeze_default(
        db,
        release_id="release-" + name,
        snapshot_id=name,
        audience="team",
        policy_sha256=POLICY,
        scoring_version=scoring,
    ).evidence_ids


def test_freeze_score_exclude_replay(graph: Database) -> None:
    db = graph
    selected = _freeze(db, "first")
    with pytest.raises(ValueError, match="inconsistent"), db.transaction():
        verify_consensus(db, "first")
    first = build_consensus(db, "first")
    assert build_consensus(db, "first") == first
    assert {row.evidence_id for r in first for row in r.inputs} == selected
    assert version("derived") not in selected
    original = {r.assertion_id: r for r in first}
    assert "hidden" not in original
    assert original["up"].fractions == (
        Fraction(1, 2),
        Fraction(1, 4),
        Fraction(1, 4),
        Fraction(0),
    )
    assert original["up"].unknown_origin == original["up"].inconclusive == 1
    down = {row.evidence_id: row for row in original["down"].inputs}
    assert version("mention") not in down
    comparisons = [row for row in down.values() if row.outcome == "comparison_only"]
    assert {row.evidence_id for row in comparisons} == {
        version("precise"),
        version("weak"),
    }
    assert all(row.stance is row.group_id is None for row in comparisons)
    assert original["reverse"].unresolved == 1
    assert original["next"].replication == "unassessed"
    with db.transaction():
        assert db.execute(
            """SELECT eligible, informative, voting, support_fraction, opposition_fraction,
                      qualified_null_fraction, unresolved_fraction, status
               FROM kg.consensus_fraction WHERE snapshot_id='first' AND assertion_id='up'"""
        ).fetchone() == (
            5,
            4,
            4,
            Decimal("0.5"),
            Decimal("0.25"),
            Decimal("0.25"),
            0,
            "descriptive",
        )
        db.execute(
            """INSERT INTO kg.artifact_exclusion (policy_sha256, artifact_id, reason)
               SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id = 'a'""",
            (POLICY,),
        )
    remaining = _freeze(db, "second")
    second = build_consensus(db, "second")
    assert {row.evidence_id for r in second for row in r.inputs} == remaining
    revised = {r.assertion_id: r for r in second}
    assert revised["up"].fractions == (Fraction(1, 3),) * 3 + (Fraction(0),)
    assert revised["next"].unknown_origin == 1
    assert revised["next"].fractions == (None,) * 4
    assert revised["reverse"] == original["reverse"]
    assert revised["up"].input_sha256 != original["up"].input_sha256
    with db.transaction():
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        assert verify_consensus(db, "first") == first
        assert verify_consensus(db, "second") == second
        assert db.execute(
            """SELECT voting, support_fraction, opposition_fraction,
                      qualified_null_fraction, unresolved_fraction
               FROM kg.consensus_fraction WHERE snapshot_id='second' AND assertion_id='next'"""
        ).fetchone() == (0, None, None, None, None)


def test_sealed_inputs_and_version(graph: Database) -> None:
    db = graph
    _freeze(db, "bad", "unsupported")
    with pytest.raises(ValueError, match="version"):
        build_consensus(db, "bad")
    with pytest.raises(LookupError):
        build_consensus(db, "absent")
    _freeze(db, "good")
    results = build_consensus(db, "good")
    for sql in (
        "UPDATE kg.consensus SET support = 0",
        "DELETE FROM kg.consensus_input",
        "TRUNCATE kg.consensus CASCADE",
        """INSERT INTO kg.consensus_input
           SELECT 'good','next',scoring_version,evidence_id,NULL,NULL,'excluded'
           FROM kg.consensus_input WHERE assertion_id='up' LIMIT 1""",
    ):
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute(sql)
    with pytest.raises(errors.ForeignKeyViolation), db.transaction():
        db.execute(
            """INSERT INTO kg.consensus_input
               VALUES ('good','up',%s,%s,NULL,NULL,'excluded')""",
            (SCORING_VERSION, version("derived")),
        )
    assert verify_consensus(db, "good") == results


def test_denied_reporter_cannot_contribute_on_an_allowed_origin(
    graph: Database,
) -> None:
    db = graph
    _freeze(db, "both")
    both = {r.assertion_id: r for r in build_consensus(db, "both")}
    with db.transaction():
        db.execute("""INSERT INTO license_decision
            (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
             cost,permissions,providers,notices,required_controls)
            SELECT artifact_id,1,2,evaluator,'denied',audience,now(),
                   cost,permissions,providers,notices,required_controls
            FROM license_decision WHERE artifact_id='digest'""")
    selected = _freeze(db, "one")
    assert version("repeat") not in selected and version("original") in selected
    one = {r.assertion_id: r for r in build_consensus(db, "one")}
    assert one["up"].support == both["up"].support == 2
    assert one["up"].input_sha256 != both["up"].input_sha256
    assert one["reverse"].support == 2 and not one["reverse"].unresolved
    assert "other" not in one


def test_explicit_experiments_and_quality_precede_grouping(graph: Database) -> None:
    db = graph
    # The same artifact has two separately attributable results and a pool.
    with db.transaction():
        for key, experiments in (
            ("fit-b", ("b",)),
            ("fit-c", ("c",)),
            ("fit-bc", ("b", "c")),
        ):
            test_snapshot.seed_report(
                db, key, "review", "next", experiment_ids=experiments
            )
        test_snapshot.seed_report(db, "failed", "f", "next", quality_assessment="fail")
        test_snapshot.seed_report(db, "unknown", "a", "up", independence="unknown")
    _freeze(db, "estimates")
    results = {r.assertion_id: r for r in build_consensus(db, "estimates")}
    up = results["up"]
    assert up.voting == 4 and up.unknown_origin == 2  # Unknown plus publication-only.
    unknown = next(row for row in up.inputs if row.evidence_id == version("unknown"))
    assert unknown.outcome == "unknown_origin"
    assert unknown.group_id is unknown.stance is None
    result = results["next"]
    rows = {r.evidence_id: r for r in result.inputs}
    assert rows[version("fit-b")].group_id != rows[version("fit-c")].group_id
    assert rows[version("fit-bc")].outcome == "overlapping"
    assert rows[version("failed")].outcome == "excluded"
    assert result.support == result.voting == 3  # Original plus b and c.
    assert result.overlapping == result.excluded == result.unknown_origin == 1


def test_incomplete_or_inconsistent_results_cannot_pass_verification(
    graph: Database,
) -> None:
    db = graph
    _freeze(db, "candidate")
    header = """INSERT INTO kg.consensus
        (snapshot_id, assertion_id, scoring_version, input_sha256, input_count,
         support, opposition, qualified_null, unresolved, inconclusive,
         unknown_origin, overlapping, excluded)
        VALUES ('candidate','up',%s,repeat('0',64),1,1,0,0,0,0,0,0,0)"""
    with pytest.raises(errors.CheckViolation), db.transaction():
        db.execute(header, (SCORING_VERSION,))
        db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    # These counts agree with the inserted group but omit other eligible
    # inputs. A trusted exporter must verify the whole selection.
    with db.transaction(force_rollback=True):
        db.execute(header, (SCORING_VERSION,))
        db.execute(
            """INSERT INTO kg.consensus_input
               VALUES ('candidate','up',%s,%s,repeat('1',64),'support','support')""",
            (SCORING_VERSION, version("original")),
        )
        with pytest.raises(ValueError, match="inconsistent"):
            verify_consensus(db, "candidate")
    assert build_consensus(db, "candidate") == verify_consensus(db, "candidate")


def test_committed_subset_is_never_repaired_by_replay(graph: Database) -> None:
    db = graph
    _freeze(db, "full")
    build_consensus(db, "full")
    _freeze(db, "partial")
    with db.transaction():
        db.execute("""INSERT INTO kg.consensus
              (snapshot_id, assertion_id, scoring_version, input_sha256, input_count,
               support, opposition, qualified_null, unresolved, inconclusive,
               unknown_origin, overlapping, excluded)
            SELECT 'partial', assertion_id, scoring_version, input_sha256, input_count,
                   support, opposition, qualified_null, unresolved, inconclusive,
                   unknown_origin, overlapping, excluded
            FROM kg.consensus WHERE snapshot_id='full' AND assertion_id='up'""")
        db.execute("""INSERT INTO kg.consensus_input
            SELECT 'partial', assertion_id, scoring_version, evidence_id, group_id, stance, outcome
            FROM kg.consensus_input WHERE snapshot_id='full' AND assertion_id='up'""")
    for operation in (verify_consensus, build_consensus):
        with pytest.raises(ValueError, match="inconsistent"):
            operation(db, "partial")
    assert db.execute(
        "SELECT assertion_id FROM kg.consensus WHERE snapshot_id='partial'"
    ).fetchall() == [("up",)]


@pytest.mark.parametrize(
    ("stance", "outcome"), [("inconclusive", "support"), ("support", "unresolved")]
)
def test_group_outcome_must_follow_report_stances(
    graph: Database, stance: str, outcome: str
) -> None:
    db = graph
    _freeze(db, "invalid")
    with (
        pytest.raises(errors.CheckViolation, match="Invalid consensus"),
        db.transaction(),
    ):
        db.execute(
            """INSERT INTO kg.consensus
                (snapshot_id, assertion_id, scoring_version, input_sha256, input_count,
                 support, opposition, qualified_null, unresolved, inconclusive,
                 unknown_origin, overlapping, excluded)
               VALUES ('invalid','up',%s,repeat('0',64),1,%s,0,0,%s,0,0,0,0)""",
            (SCORING_VERSION, int(outcome == "support"), int(outcome == "unresolved")),
        )
        db.execute(
            """INSERT INTO kg.consensus_input
               VALUES ('invalid','up',%s,%s,repeat('1',64),%s,%s)""",
            (
                SCORING_VERSION,
                version("weak" if stance == "inconclusive" else "original"),
                stance,
                outcome,
            ),
        )
        db.execute("SET CONSTRAINTS ALL IMMEDIATE")
