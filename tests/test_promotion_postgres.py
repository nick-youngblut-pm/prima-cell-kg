"""Authenticated, disposable rehearsal with a real isolated restore on every attempt."""

import os
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.admission import admit
from prima_cell_kg.authority import AUTHORITY_REVISION, install_authority
from prima_cell_kg.calibration import (
    DRILL_CHECKS,
    Calibration,
    Drill,
    DrillKind,
    evaluate,
)
from prima_cell_kg.consensus import SCORING_VERSION, build_consensus
from prima_cell_kg.evidence_review import Claim, Problem
from prima_cell_kg.export import VerifiedRelease, export_release
from prima_cell_kg.operations import IntegrityChecks, ReleaseProfile
from prima_cell_kg.promotion import (
    Request,
    Reviews,
    Validation,
    calibration_scopes,
    derive_profile,
    promote,
    requirements,
)
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import freeze_default
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests import test_calibration, test_calibration_review
from tests.test_adapter_validation_postgres import approve_rules
from tests.test_admission import FIRST, REPORT, SECOND, staged
from tests.test_admission_postgres import reconstruct
from tests.test_evidence_review_postgres import Sessions
from tests.test_export import _closed_database
from tests.test_snapshot import POLICY

pytestmark = ledger.pytestmark
database = ledger.database
logins = ledger.logins
graph = admission.graph
HASH = "a" * 64


def test_upgrade_preserves_ledger(db: Database) -> None:
    upgrade(db, "protected", "p001_authority", protected_admin=db.info.user)
    db.execute("""INSERT INTO authority.principal (login,role_id,duty)
                  SELECT rolname,oid,'approver' FROM pg_roles WHERE rolname=current_user""")
    for revision in (
        "p002_promotion",
        "p003_control_lock",
        AUTHORITY_REVISION,
        AUTHORITY_REVISION,
    ):
        upgrade(db, "protected", revision, protected_admin=db.info.user)
        verify_revision(db, "protected", revision)
        assert db.execute("SELECT duty FROM authority.principal").fetchall() == [
            ("approver",)
        ]
        assert db.execute("SELECT * FROM rehearsal.active").fetchall() == []
        with pytest.raises(errors.UniqueViolation), db.transaction():
            db.execute(
                "INSERT INTO authority.principal SELECT * FROM authority.principal"
            )


@pytest.mark.parametrize(
    "installed",
    ["p001_authority", "p002_promotion", "p003_control_lock", AUTHORITY_REVISION],
)
def test_install_authority_upgrades_existing_ledger(
    db: Database, installed: str
) -> None:
    upgrade(db, "protected", installed, protected_admin=db.info.user)
    db.execute("""INSERT INTO authority.principal (login,role_id,duty)
                  SELECT rolname,oid,'approver' FROM pg_roles WHERE rolname=current_user""")
    for _ in range(2):
        install_authority(db, protected_admin=db.info.user)
        verify_revision(db, "protected")
        assert db.execute("SELECT duty FROM authority.principal").fetchall() == [
            ("approver",)
        ]
        assert db.execute("SELECT * FROM rehearsal.active").fetchall() == []


def test_opaque_calibration_never_passes(db: Database) -> None:
    upgrade(db, "protected", "p003_control_lock", protected_admin=db.info.user)
    db.execute("""INSERT INTO authority.principal (login,role_id,duty)
                  SELECT rolname,oid,'approver' FROM pg_roles WHERE rolname=current_user""")
    db.execute("""INSERT INTO authority.scope (scope_id,policy_version,approver,expires_at)
                  VALUES ('old','v1',current_user,now()+interval '1 day')""")
    legacy = "SELECT scope_id FROM rehearsal.calibration"
    db.execute(
        "INSERT INTO rehearsal.calibration VALUES ('old',%s,%s,now()+interval '1 day')",
        (HASH, HASH),
    )
    assert db.execute(legacy).fetchall() == [("old",)]
    for _ in range(2):
        install_authority(db, protected_admin=db.info.user)
        assert db.execute(
            "SELECT challenge_report,passed FROM rehearsal.calibration_outcome"
        ).fetchall() == [(HASH, False)]
        assert db.execute(legacy).fetchall() == []
    # Setting the result alone cannot supply the missing custodian.
    with pytest.raises(errors.CheckViolation), db.transaction():
        db.execute("UPDATE rehearsal.calibration_outcome SET passed=true")
    db.execute("""INSERT INTO authority.principal
                  (login,role_id,duty,model,model_version)
                  VALUES ('one',1,'producer','a','1'), ('two',2,'reviewer','b','1')""")
    change = "UPDATE rehearsal.calibration_outcome SET passed=true,producer='one',custodian=%s"
    limit = """INSERT INTO rehearsal.calibration_limit
               (scope_id,coverage,maximum_false_acceptance,minimum_confidence,approver)
               VALUES ('old',%s,%s,%s,current_user)"""
    for values in ((0, 0.9), (1, 0.9), (0.1, 0), (0.1, 1), (None, 0.9), ("NaN", 0.9)):
        with pytest.raises(errors.IntegrityError), db.transaction():
            db.execute(limit, (HASH, *values))
    db.execute(change, ("outside",))
    assert db.execute(legacy).fetchall() == []
    db.execute(limit, (HASH, 0.1, 0.9))
    assert db.execute(legacy).fetchall() == []
    db.execute("UPDATE rehearsal.calibration_outcome SET recorded_at=clock_timestamp()")
    for custodian, usable in (("two", []), ("outside", [("old",)])):
        db.execute(change, (custodian,))
        assert db.execute(legacy).fetchall() == usable


@pytest.fixture(scope="module")
def publisher(graph: Sessions) -> Iterator[Database]:
    owner = graph["owner"]
    role = "publisher_" + uuid4().hex
    name = sql.Identifier(role)
    with psycopg.connect(
        os.environ["TEST_DATABASE_URL"], autocommit=True, dbname=owner.info.dbname
    ) as admin:
        admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(name))
        try:
            owner.execute(
                "INSERT INTO rehearsal.publisher SELECT rolname,oid FROM pg_roles WHERE rolname=%s",
                (role,),
            )
            owner.execute(
                sql.SQL("""
                GRANT USAGE ON SCHEMA kg, authority, snapshot_catalog, rehearsal TO {p};
                GRANT SELECT ON ALL TABLES IN SCHEMA kg TO {p};
                GRANT SELECT ON public.alembic_working, public.alembic_protected,
                    public.source_release, public.terms_observation, public.license_decision,
                    authority.principal, authority.scope, authority.route, authority.verdict,
                    snapshot_catalog.manifest, rehearsal.validation, rehearsal.requirement,
                    rehearsal.history, rehearsal.calibration, rehearsal.unattended TO {p};
                GRANT EXECUTE ON FUNCTION kg.lock_snapshot_inputs, rehearsal.begin_change,
                    rehearsal.record TO {p};
                GRANT USAGE ON SCHEMA rehearsal TO {a}, {approver}, {alternate};
                GRANT EXECUTE ON FUNCTION rehearsal.authorize, rehearsal.approve_calibration
                    TO {approver}, {alternate};
                GRANT EXECUTE ON FUNCTION rehearsal.confirm TO {a}
                """).format(
                    p=name,
                    a=sql.Identifier(graph["accountant"].info.user),
                    approver=sql.Identifier(graph["approver"].info.user),
                    alternate=sql.Identifier(graph["alternate"].info.user),
                )
            )
            with ledger.connect(owner.info.dbname, role) as db:
                yield db
        finally:
            admin.execute(sql.SQL("DROP OWNED BY {}").format(name))
            admin.execute(sql.SQL("DROP ROLE {}").format(name))


def test_separated_roles(graph: Sessions, publisher: Database) -> None:
    for duty in ("reviewer", "approver", "alternate", "accountant", "producer"):
        db = graph[duty]
        with pytest.raises(errors.InsufficientPrivilege):
            db.execute("SELECT rehearsal.record(%s,%s,now())", (HASH, HASH))
        with pytest.raises(errors.InsufficientPrivilege):
            db.execute(
                sql.SQL("SET ROLE {}").format(sql.Identifier(publisher.info.user))
            )
    for db in (*graph.values(), publisher):
        if db is graph["owner"]:
            continue
        for table in (
            "history",
            "validation",
            "calibration_outcome",
            "calibration_limit",
            "unattended",
            "accounting",
        ):
            with pytest.raises(errors.InsufficientPrivilege):
                db.execute(
                    sql.SQL("DELETE FROM rehearsal.{}").format(sql.Identifier(table))
                )
    with pytest.raises(errors.InsufficientPrivilege):
        publisher.execute(ledger.PROMOTE, ("test", HASH))


def confirm(graph: Sessions, scope: str, request: str) -> None:
    graph["accountant"].execute(
        """SELECT rehearsal.confirm(scope_id, %s, revision, clock_timestamp(),
                                       clock_timestamp()+interval '1 hour', %s)
           FROM authority.scope WHERE scope_id = %s""",
        (request, HASH, scope),
    )


def reserve(graph: Sessions, scope: str, policy: str, units: int) -> UUID:
    attempt = uuid4()
    graph["accountant"].execute(
        ledger.RESERVE, (scope, policy, attempt, "model", HASH, units, 0)
    )
    return attempt


def reserve_before_review(monkeypatch: pytest.MonkeyPatch) -> None:
    """Reserve once each synthetic scope is ready, before projection or review."""

    def approve_and_reserve(sessions: Sessions, adapter: Adapter) -> None:
        approve_rules(sessions, adapter)
        reserve(sessions, adapter.run.scope_id, adapter.run.policy_version, 10)

    monkeypatch.setattr(admission, "approve_rules", approve_and_reserve)


def test_independent_bounds(graph: Sessions, publisher: Database) -> None:
    owner, approver = graph["owner"], graph["approver"]
    scope = uuid4().hex
    approver.execute(ledger.APPROVE, (scope,))
    approver.execute(ledger.PROMOTE, (scope, HASH))
    check = "SELECT rehearsal.check_budget(%s,%s,false)"
    confirm(graph, scope, HASH)
    with pytest.raises(errors.RaiseException):
        owner.execute(check, (scope, HASH))
    approver.execute(ledger.ALLOW, (scope, "model", 10, 0))
    attempt = reserve(graph, scope, "v1", 10)
    with pytest.raises(errors.RaiseException):
        owner.execute(check, (scope, HASH))
    confirm(graph, scope, HASH)
    owner.execute(check, (scope, HASH))
    assert owner.execute(ledger.BALANCE, (scope, "model")).fetchone() == (10, 0, 1)
    owner.execute(
        "UPDATE rehearsal.accounting SET observed_at=now()-interval '2 hours' WHERE scope_id=%s",
        (scope,),
    )
    with pytest.raises(errors.RaiseException):
        owner.execute(check, (scope, HASH))
    confirm(graph, scope, HASH)
    # A recent meter reading is insufficient after its bound lapses.
    owner.execute(
        """UPDATE rehearsal.accounting SET enforced_until=clock_timestamp()
           WHERE scope_id=%s""",
        (scope,),
    )
    with pytest.raises(errors.RaiseException, match="accounting"):
        owner.execute(check, (scope, HASH))
    graph["accountant"].execute(
        "SELECT authority.settle(%s,'meter',%s,clock_timestamp(),3,0,false)",
        (attempt, uuid4().hex),
    )
    delayed = reserve(graph, scope, "v1", 7)
    assert owner.execute(ledger.BALANCE, (scope, "model")).fetchone() == (10, 0, 1)
    confirm(graph, scope, HASH)
    owner.execute(check, (scope, HASH))
    graph["accountant"].execute(
        "SELECT authority.settle(%s,'meter',%s,clock_timestamp(),8,0,false)",
        (delayed, uuid4().hex),
    )
    with pytest.raises(errors.RaiseException, match="inactive"):
        owner.execute(check, (scope, HASH))
    expired = uuid4().hex
    approver.execute(ledger.APPROVE, (expired,))
    owner.execute(
        """UPDATE authority.scope SET approved_at=now()-interval '2 days',
                      expires_at=now()-interval '1 day' WHERE scope_id=%s""",
        (expired,),
    )
    with pytest.raises(errors.RaiseException, match="inactive"):
        owner.execute(check, (expired, HASH))


def test_shared_enforcement_deadline(graph: Sessions, publisher: Database) -> None:
    owner, approver = graph["owner"], graph["approver"]
    scope = uuid4().hex
    other = "b" * 64
    approver.execute(ledger.APPROVE, (scope,))
    approver.execute(ledger.ALLOW, (scope, "model", 10, 0))
    for request in (HASH, other):
        approver.execute(ledger.PROMOTE, (scope, request))
    reserve(graph, scope, "v1", 10)
    confirm(graph, scope, HASH)
    check = "SELECT rehearsal.check_budget(%s,%s,false)"
    owner.execute(check, (scope, HASH))
    graph["accountant"].execute(
        """SELECT rehearsal.confirm(scope_id, %s, revision, clock_timestamp(),
                                       clock_timestamp()+interval '200 ms', %s)
           FROM authority.scope WHERE scope_id = %s""",
        (other, HASH, scope),
    )
    owner.execute(
        "SELECT pg_sleep_until(enforced_until) FROM rehearsal.accounting WHERE scope_id=%s AND request=%s",
        (scope, other),
    )
    assert owner.execute(ledger.BALANCE, (scope, "model")).fetchone() == (10, 0, 1)
    with pytest.raises(errors.RaiseException, match="accounting"):
        owner.execute(check, (scope, HASH))
    confirm(graph, scope, HASH)
    owner.execute(check, (scope, HASH))


def test_retrospective_reservation(graph: Sessions, publisher: Database) -> None:
    owner, approver = graph["owner"], graph["approver"]
    scope = uuid4().hex
    approver.execute(ledger.APPROVE, (scope,))
    approver.execute(ledger.ALLOW, (scope, "model", 10, 0))
    approver.execute(ledger.ALLOW, (scope, "slurm", 10, 0))
    graph["reviewer"].execute(
        ledger.VERDICT, (scope, HASH, graph["producer"].info.user, HASH)
    )
    reserve(graph, scope, "v1", 1)
    approver.execute(ledger.PROMOTE, (scope, HASH))
    confirm(graph, scope, HASH)
    with pytest.raises(errors.RaiseException, match="accounting"):
        owner.execute("SELECT rehearsal.check_budget(%s,%s,false)", (scope, HASH))


@pytest.mark.parametrize(("retries", "concurrency"), [(0, 2), (1, 1)])
def test_automatic_limits(
    graph: Sessions, publisher: Database, retries: int, concurrency: int
) -> None:
    owner, approver = graph["owner"], graph["approver"]
    scope = uuid4().hex
    rule = uuid4().hex
    request = uuid4().hex + uuid4().hex
    approver.execute(ledger.APPROVE, (scope,))
    approver.execute(ledger.APPROVE, (rule,))
    approver.execute(ledger.ALLOW, (scope, "model", 10, 0))
    approver.execute(ledger.ALLOW, (scope, "slurm", 10, 0))
    owner.execute(
        """INSERT INTO rehearsal.validation VALUES
           (%s,'test','test',%s,0,false,true,%s,NULL,%s,now()+interval '1 hour')""",
        (request, HASH, HASH, HASH),
    )
    approver.execute(
        "SELECT rehearsal.authorize(%s,%s,%s,%s,%s,%s,now()+interval '1 hour')",
        (scope, request, retries, concurrency, HASH, HASH),
    )
    graph["reviewer"].execute(
        ledger.VERDICT, (rule, HASH, graph["producer"].info.user, HASH)
    )
    reserve(graph, scope, "v1", 1)
    confirm(graph, scope, request)
    check = "SELECT rehearsal.check_budget(%s,%s,true)"
    owner.execute(check, (scope, request))
    # Only the earlier code verdict predates the model reservation.
    with owner.transaction(force_rollback=True):
        owner.execute(
            "INSERT INTO rehearsal.requirement VALUES (%s,%s,%s,%s)",
            (request, scope, HASH, rule),
        )
        with (
            pytest.raises(errors.RaiseException, match="accounting"),
            owner.transaction(),
        ):
            owner.execute(check, (scope, request))
    for attempt in range(2):
        graph["accountant"].execute(
            ledger.RESERVE, (scope, "v1", uuid4(), "slurm", HASH, 1, 0)
        )
        confirm(graph, scope, request)
        if not attempt:
            owner.execute(check, (scope, request))
        else:
            with pytest.raises(errors.RaiseException, match="accounting"):
                owner.execute(check, (scope, request))


def release(owner: Database, root: Path, label: str) -> VerifiedRelease:
    freeze_default(
        owner,
        release_id="release-" + label,
        snapshot_id=label,
        audience="team",
        policy_sha256=POLICY,
        scoring_version=SCORING_VERSION,
    )
    build_consensus(owner, label)
    with _closed_database() as target:
        verified = export_release(owner, target, root, label)
    owner.execute(
        "INSERT INTO snapshot_catalog.manifest VALUES (%s,%s,%s,%s)",
        (label, "ref-" + label, verified.manifest_sha256, verified.logical_sha256),
    )
    return verified


def register(owner: Database, proof: Validation) -> None:
    """Even an administrator who records a bad report cannot make it pass."""
    owner.execute(
        "UPDATE rehearsal.validation SET report=%s, candidate_profile=%s WHERE request=%s",
        (proof.digest, proof.candidate_profile, proof.request.digest),
    )


def validate(
    owner: Database,
    release: VerifiedRelease,
    reviews: tuple[Reviews, ...],
    request: Request,
    candidate: ReleaseProfile,
    previous: ReleaseProfile | None = None,
) -> Validation:
    checks = IntegrityChecks(
        release=candidate.release,
        row_counts=True,
        keys=True,
        coverage=True,
        dependency_closure=True,
        checksums=True,
        permitted_audiences=True,
        current_rights=True,
        restore=True,
        sdk_results_match=True,
    )
    proof = Validation(request, previous, candidate, checks)
    owner.execute(
        """INSERT INTO rehearsal.validation VALUES
           (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+interval '1 hour')""",
        (
            request.digest,
            release.release_id,
            release.snapshot_id,
            request.manifest_sha256,
            request.expected_generation,
            request.rollback,
            request.automatic,
            proof.digest,
            proof.previous_profile,
            proof.candidate_profile,
        ),
    )
    rules = {r.code.access.scope_id: r.code.adapter.rules_scope for r in reviews}
    for scope, coverage in requirements(owner, release.snapshot_id, reviews):
        owner.execute(
            "INSERT INTO rehearsal.requirement VALUES (%s,%s,%s,%s)",
            (request.digest, scope, coverage, rules[scope]),
        )
    return proof


def publish(
    publisher: Database,
    release: VerifiedRelease,
    validation: Validation,
    reviews: tuple[Reviews, ...],
    reports: tuple[bytes, ...] = (),
) -> int:
    with _closed_database() as target:
        return promote(
            publisher,
            validation.request,
            directory=release.directory,
            target=target,
            validation=validation,
            records=reviews,
            reports=reports,
        )


def calibrate(
    owner: Database, release: VerifiedRelease, reviews: tuple[Reviews, ...]
) -> list[tuple[str, Calibration]]:
    """An independent custodian examines the reviewer on every needed scope."""
    outcomes: list[tuple[str, Calibration]] = []
    for record in reviews:
        batch, adapter = record.evidence.batch, record.code.adapter
        exams = {
            item.plan.scope: item
            for item in (
                test_calibration_review.exam(batch, row.proposal, adapter)
                for row in batch.rows
            )
        }
        outcomes.extend(
            (
                batch.access.scope_id,
                Calibration("custodian", batch.access.producer.login, item.run()),
            )
            for item in exams.values()
        )
    # The challenge and the release must derive exactly the same scopes.
    assert {(key, c.report.plan.scope) for key, c in outcomes} == calibration_scopes(
        owner, release.snapshot_id, reviews
    )
    return outcomes


def limit(signer: Database, scope_id: str, record: Calibration) -> None:
    signer.execute(
        "SELECT rehearsal.approve_calibration(%s,%s,0.5,0.95)",
        (scope_id, record.report.plan.scope.coverage),
    )


def record_calibration(
    owner: Database, scope_id: str, record: Calibration, *, passed: bool = True
) -> None:
    owner.execute(
        """INSERT INTO rehearsal.calibration_outcome
           (scope_id,coverage,challenge_report,expires_at,custodian,producer,passed)
           VALUES (%s,%s,%s,now()+interval '1 day',%s,%s,%s)""",
        (
            scope_id,
            record.report.plan.scope.coverage,
            record.digest,
            record.custodian,
            record.producer,
            passed,
        ),
    )


def drills(record: Reviews) -> tuple[Drill, Drill]:
    access = record.code.access
    recovery, denial = (
        Drill(
            kind,
            access.scope_id,
            access.policy_version,
            "operator",
            tuple((name, True) for name in DRILL_CHECKS[kind]),
        )
        for kind in DrillKind
    )
    return recovery, denial


def refuse_unverified_reports(
    owner: Database,
    attempt: Callable[[tuple[bytes, ...]], int],
    scope_id: str,
    calibration: Calibration,
    drill: Drill,
    reports: tuple[bytes, ...],
) -> None:
    """Protected rows and retained reports must agree and both must pass."""
    for missing in range(len(reports)):
        with pytest.raises(PermissionError, match="Missing retained"):
            attempt(reports[:missing] + reports[missing + 1 :])
    rows = calibration.report.decisions
    failed = replace(
        calibration,
        report=evaluate(
            calibration.report.plan, [replace(r, reviewer_accepts=True) for r in rows]
        ),
    )
    assert not failed.report.within_limit
    other_scope = replace(calibration.report.plan.scope, predicate="other")
    other_plan = replace(calibration.report.plan, scope=other_scope)
    elsewhere = replace(
        calibration,
        report=evaluate(other_plan, test_calibration.rejections(other_plan)),
    )
    key = (scope_id, calibration.report.plan.scope.coverage)
    where = " WHERE scope_id=%s AND coverage=%s"
    # Even an administrator who marks a bad report as passing cannot use it.
    for bad in (failed, elsewhere, replace(calibration, custodian="someone")):
        change = "UPDATE rehearsal.calibration_outcome SET challenge_report=%s" + where
        owner.execute(change, (bad.digest, *key))
        with pytest.raises(PermissionError, match="mismatched calibration"):
            attempt((*reports, bad.encode()))
        owner.execute(change, (calibration.digest, *key))
    # The report cannot choose a looser standard than the approver set.
    limits = "UPDATE rehearsal.calibration_limit SET {}=%s" + where
    for column, stricter, approved in (
        ("maximum_false_acceptance", "0.49", "0.5"),
        ("minimum_confidence", "0.96", "0.95"),
    ):
        change = limits.format(column)
        owner.execute(change, (stricter, *key))
        with pytest.raises(PermissionError, match="looser"):
            attempt(reports)
        owner.execute(change, (approved, *key))
    # A newer failure or an invalidation withdraws an earlier pass.
    record_calibration(owner, scope_id, failed, passed=False)
    with pytest.raises(errors.RaiseException, match="calibration"):
        attempt((*reports, failed.encode()))
    owner.execute(
        "DELETE FROM rehearsal.calibration_outcome" + where + " AND NOT passed", key
    )
    change = "UPDATE rehearsal.calibration_outcome SET invalidated_at=%s" + where
    owner.execute(change, (datetime.now(UTC), *key))
    with pytest.raises(errors.RaiseException, match="calibration"):
        attempt(reports)
    owner.execute(change, (None, *key))
    with pytest.raises(errors.CheckViolation):
        owner.execute(
            "UPDATE rehearsal.calibration_outcome SET custodian=producer" + where, key
        )
    change = "UPDATE rehearsal.unattended SET denial_report=%s WHERE scope_id=%s"
    unheld = replace(drill, checks=((drill.checks[0][0], False), *drill.checks[1:]))
    for wrong in (unheld, replace(drill, scope_id="other")):
        owner.execute(change, (wrong.digest, scope_id))
        with pytest.raises(PermissionError, match="mismatched denial"):
            attempt((*reports, wrong.encode()))
    owner.execute(change, (drill.digest, scope_id))


BINDING_UP = dict(
    FIRST, assertion="binding-up", report=dict(REPORT, stance="inconclusive")
)


def binding(source: Artifact, locator: str) -> Claim:
    # Extend the blind fixture reader with the assay's fixed conditions.
    return replace(
        reconstruct(source, locator),
        mechanism="direct_binding",
        source_state="native",
        target_state="native",
    )


def prepare_pair(
    graph: Sessions, monkeypatch: pytest.MonkeyPatch, producer_login: str | None = None
) -> admission.Attempt:
    """Two signed claims about the same assay, one inconclusive."""
    owner = graph["owner"]
    owner.execute("""
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,sign,mechanism,source_state,target_state)
        SELECT 'binding-' || stable_id,predicate,source_id,source_kind,target_id,target_kind,
               scope_id,is_symmetric,sign_rule,sign,'direct_binding','native','native'
        FROM kg.assertion WHERE stable_id IN ('up','down');
        INSERT INTO kg.assertion_artifact
        SELECT id,1,CASE sign WHEN 1 THEN 'alpha' ELSE 'corrected' END,'atlas'
        FROM kg.assertion WHERE stable_id IN ('binding-up','binding-down');
        INSERT INTO license_decision
        (artifact_id, terms_version, decision_version, evaluator, status, audience,
         effective_at, cost, permissions, providers, notices, required_controls)
        SELECT artifact_id,1,2,'tester','approved','team',now(),'free',
            ARRAY['commercial','storage','retention','adaptation','export','model_use','model_transfer'],
            ARRAY['offline'],'{}','{}'
        FROM source_release WHERE artifact_id IN ('atlas','panel')
    """)
    down = dict(
        SECOND,
        locator="corrected",
        assertion="binding-down",
        report=dict(REPORT, experiment_ids=["shared"]),
    )
    with monkeypatch.context() as fixture:
        fixture.setattr(admission, "reconstruct", binding)
        return admission.prepare(
            graph,
            staged(BINDING_UP, down),
            reader=binding,
            producer_login=producer_login,
        )


def reviewed_pair(graph: Sessions, monkeypatch: pytest.MonkeyPatch) -> Reviews:
    owner = graph["owner"]
    inputs, manifest, code, evidence = prepare_pair(graph, monkeypatch)
    admit(owner, inputs, manifest, code, evidence)
    assert owner.execute(
        "SELECT quality_assessment, sample_size, experiment_ids FROM kg.evidence ORDER BY locator"
    ).fetchall() == [("pass", 1, ["shared"]), ("pass", 1, ["shared"])]
    return Reviews(manifest, code, evidence)


def check_deadlines(
    graph: Sessions,
    publisher: Database,
    proof: Validation,
    scopes: dict[str, Database],
) -> None:
    owner = graph["owner"]
    key = proof.request.digest
    record = "SELECT rehearsal.record(%s,%s,clock_timestamp()+interval '1 hour')"
    args = (key, proof.digest)
    with publisher.transaction():
        publisher.execute("SELECT rehearsal.begin_change()")
        publisher.execute("SELECT kg.lock_snapshot_inputs()")
        for table in ("authority.scope", "public.license_decision"):
            with pytest.raises(errors.LockNotAvailable), owner.transaction():
                owner.execute(
                    sql.SQL("LOCK TABLE {} IN ROW EXCLUSIVE MODE NOWAIT").format(
                        sql.Identifier(*table.split("."))
                    )
                )
    with pytest.raises(errors.RaiseException, match="validation"):
        publisher.execute("SELECT rehearsal.record(%s,%s,now())", args)
    for table in ("validation", "unattended", "calibration_outcome"):
        # Simulate the passage of time in the disposable owner fixture.
        change = sql.SQL(
            "UPDATE rehearsal.{} SET expires_at=now()+%s::interval"
        ).format(sql.Identifier(table))
        owner.execute(change, ("-1 hour",))
        with pytest.raises(errors.RaiseException, match="validation"):
            publisher.execute(record, args)
        owner.execute(change, ("1 hour",))

    # Hold the last approver row until the first scope's independent bound
    # expires. Table-level SHARE is compatible with this row lock.
    first, last = sorted(scopes)
    with ThreadPoolExecutor(1) as pool:
        with owner.transaction():
            owner.execute(
                "SELECT FROM authority.principal WHERE login=%s FOR UPDATE",
                (scopes[last].info.user,),
            )
            # Set the short deadline from a separate committed transaction.
            with ledger.connect(owner.info.dbname, owner.info.user) as admin:
                admin.execute(
                    """UPDATE rehearsal.accounting SET enforced_until=clock_timestamp()+interval '1 second'
                       WHERE request=%s AND scope_id=%s""",
                    (key, first),
                )
            future = pool.submit(publisher.execute, record, args)
            end = monotonic() + 3
            while owner.execute(
                "SELECT pg_backend_pid()=ANY(pg_blocking_pids(%s))",
                (publisher.info.backend_pid,),
            ).fetchone() != (True,):
                assert monotonic() < end and not future.done()
                sleep(0.01)
            owner.execute(
                """SELECT pg_sleep(greatest(0,extract(epoch FROM max(enforced_until)-clock_timestamp())))
                   FROM rehearsal.accounting WHERE request=%s AND scope_id=%s""",
                (key, first),
            )
        with pytest.raises(errors.RaiseException, match="validation"):
            future.result()
    assert owner.execute("SELECT generation FROM rehearsal.active").fetchall() == [(1,)]
    confirm(graph, first, key)


def test_publication_and_recovery(
    graph: Sessions,
    publisher: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner, approver = graph["owner"], graph["approver"]
    reserve_before_review(monkeypatch)
    pair = reviewed_pair(graph, monkeypatch)
    reviews = (pair,)
    code, evidence = pair.code, pair.evidence
    access = evidence.batch.access
    scope = access.scope_id
    first = release(owner, tmp_path, "one")
    assert len(requirements(owner, first.snapshot_id, reviews)) == 2
    with owner.transaction(force_rollback=True):
        # Even a new positive admission decision changes the reviewed pin.
        admission.decision(owner, 3, True, admission.ORIGIN)
        with pytest.raises(PermissionError, match="observation rights"):
            requirements(owner, first.snapshot_id, reviews)
    first_profile = derive_profile(owner, "one", uuid4())
    assert first_profile == ReleaseProfile(
        release=first_profile.release,
        accepted=2,
        rejected=0,
        source={"atlas": 2},
        predicate={"regulates": 2},
        context={"rest": 2},
        support={"support": 1, "inconclusive": 1},
        missingness={"complete": 2},
        disagreement=first_profile.disagreement,
        coverage=first_profile.coverage,
        rights_by_source={"atlas": "atlas@1.2 panel@1.2"},
    )
    manual = validate(
        owner, first, reviews, Request(first.manifest_sha256, 0), first_profile
    )
    active = "SELECT generation, snapshot_id FROM rehearsal.active"
    confirm(graph, scope, manual.request.digest)
    with pytest.raises(errors.RaiseException, match="approval"):
        publish(publisher, first, manual, reviews)
    assert owner.execute(active).fetchall() == []
    approver.execute(ledger.PROMOTE, (scope, manual.request.digest))
    confirm(graph, scope, manual.request.digest)
    for unverified, reason in (
        (
            replace(manual, checks=replace(manual.checks, sdk_results_match=None)),
            "integrity",
        ),
        (
            replace(
                manual, candidate=replace(first_profile, predicate={"invented": 2})
            ),
            "Candidate profile",
        ),
    ):
        register(owner, unverified)
        with pytest.raises(ValueError, match=reason):
            publish(publisher, first, unverified, reviews)
    register(owner, manual)
    with pytest.raises(ValueError, match="run record"):
        publish(
            publisher,
            first,
            manual,
            (replace(pair, code=replace(code, reason="changed")),),
        )
    with pytest.raises(errors.InsufficientPrivilege):
        graph["producer"].execute(
            ledger.VERDICT,
            (scope, evidence.batch.digest, access.producer.login, evidence.digest),
        )
    owner.execute(
        "UPDATE authority.principal SET enabled=false WHERE login=%s",
        (access.reviewer.login,),
    )
    with pytest.raises(PermissionError):
        publish(publisher, first, manual, reviews)
    owner.execute(
        "UPDATE authority.principal SET enabled=true WHERE login=%s",
        (access.reviewer.login,),
    )
    path = first.directory / "manifest.json"
    original = path.read_bytes()
    path.write_bytes(original + b" ")
    with pytest.raises(ValueError, match="checksum"):
        publish(publisher, first, manual, reviews)
    path.write_bytes(original)
    with _closed_database() as target:
        assert (
            promote(
                publisher,
                manual.request,
                directory=first.directory,
                target=target,
                validation=manual,
                records=reviews,
            )
            == 1
        )
        assert target.execute("""
            SELECT claim_id, locator, group_id, relative_stance, rules_sha256
            FROM serving.evidence WHERE outcome='comparison_only'
        """).fetchall() == [
            ("binding-down", "alpha", None, None, code.adapter.rules_sha256)
        ]

    # A rejected interpretation in another scope is corrected and linked
    # before release. It must not retroactively poison the earlier pair.
    other = dict(graph, approver=graph["alternate"])
    row = dict(SECOND, record="c")
    bad = dict(row, report=dict(REPORT, method="interpretation"))
    attempt, _, _, prior = admission.prepare(other, staged(bad))
    assert prior.comparisons[0].differences == ("strength",)
    denials = ((prior, attempt.adapter),)
    inputs, state, accepted, corrected = admission.prepare(
        other, staged(row), denials=denials
    )
    state = admission._link(state, denials)
    admit(owner, inputs, state, accepted, corrected)
    with pytest.raises(PermissionError, match="cross-scope"):
        requirements(owner, first.snapshot_id, reviews)
    reviews = (
        replace(
            pair,
            manifest=admission._link(pair.manifest, denials),
            other_denials=denials,
        ),
    )
    both = (*reviews, Reviews(state, accepted, corrected, other_denials=denials))
    second = release(owner, tmp_path, "two")
    second_profile = derive_profile(owner, "two", uuid4())
    scopes = {scope: approver, corrected.batch.access.scope_id: other["approver"]}
    assert len(requirements(owner, second.snapshot_id, both)) == 3
    with pytest.raises(ValueError, match="reviews"):
        requirements(owner, second.snapshot_id, reviews)

    # Even a manually approved comparison against the wrong baseline cannot
    # replace the active selection.
    wrong = validate(
        owner,
        second,
        both,
        Request(second.manifest_sha256, 1),
        second_profile,
        replace(first_profile, release=uuid4()),
    )
    for key, signer in scopes.items():
        signer.execute(ledger.PROMOTE, (key, wrong.request.digest))
        confirm(graph, key, wrong.request.digest)
    with pytest.raises(errors.RaiseException, match="Stale"):
        publish(publisher, second, wrong, both)
    assert owner.execute(active).fetchall() == [(1, "one")]

    automatic = validate(
        owner,
        second,
        both,
        Request(second.manifest_sha256, 1, automatic=True),
        second_profile,
        first_profile,
    )
    key = automatic.request.digest
    rehearsed = {r.code.access.scope_id: drills(r) for r in both}
    for selected, signer in scopes.items():
        # Missing even one contributing authorization is a hard failure.
        confirm(graph, selected, key)
        with pytest.raises(errors.RaiseException, match="approval"):
            publish(publisher, second, automatic, both)
        signer.execute(ledger.ALLOW, (selected, "slurm", 10, 4))
        signer.execute(
            """SELECT rehearsal.authorize(%s,%s,0,1,%s,%s,now()+interval '1 hour')""",
            (selected, key, *(drill.digest for drill in rehearsed[selected])),
        )
        confirm(graph, selected, key)
    outcomes = calibrate(owner, second, both)
    assert len(outcomes) == 3
    reports = (
        *(record.encode() for _, record in outcomes),
        *(
            drill.encode()
            for both_drills in rehearsed.values()
            for drill in both_drills
        ),
    )

    # Every refusal precedes the restore, so one unused target serves them all.
    with _closed_database() as unused:

        def attempt_with(retained: tuple[bytes, ...]) -> int:
            return promote(
                publisher,
                automatic.request,
                directory=second.directory,
                target=unused,
                validation=automatic,
                records=both,
                reports=retained,
            )

        for selected, calibration in outcomes:
            signer = scopes[selected]
            (peer,) = (db for db in scopes.values() if db is not signer)
            record_calibration(owner, selected, calibration)
            # Without a limit, or with one set after the result, nothing counts.
            with pytest.raises(errors.RaiseException, match="calibration"):
                attempt_with(reports)
            with pytest.raises(errors.RaiseException, match="wrong approver"):
                limit(peer, selected, calibration)
            limit(signer, selected, calibration)
            with pytest.raises(errors.UniqueViolation):
                limit(signer, selected, calibration)
            confirm(graph, selected, key)
            with pytest.raises(errors.RaiseException, match="calibration"):
                attempt_with(reports)
            owner.execute(
                "DELETE FROM rehearsal.calibration_outcome WHERE challenge_report=%s",
                (calibration.digest,),
            )
            record_calibration(owner, selected, calibration)
        selected, calibration = outcomes[0]
        refuse_unverified_reports(
            owner, attempt_with, selected, calibration, rehearsed[selected][1], reports
        )
    assert owner.execute(active).fetchall() == [(1, "one")]
    # Accounting evidence is good for one minute. Renew it before the slow checks.
    for selected in scopes:
        confirm(graph, selected, key)
    with pytest.raises(errors.RaiseException, match="Stale"):
        publisher.execute(
            "SELECT rehearsal.record(%s,%s,now()+interval '1 hour')",
            (manual.request.digest, manual.digest),
        )
    with pytest.raises(ValueError, match="checksum"):
        publish(publisher, first, automatic, both, reports)
    check_deadlines(graph, publisher, automatic, scopes)
    # Fail as late as commit. The first pointer must still be readable.
    owner.execute("""
        CREATE FUNCTION rehearsal.interrupt() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN RAISE EXCEPTION 'interrupted'; END $$;
        CREATE CONSTRAINT TRIGGER interrupt AFTER INSERT ON rehearsal.history
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION rehearsal.interrupt()
    """)
    with pytest.raises(errors.RaiseException, match="interrupted"):
        publish(publisher, second, automatic, both, reports)
    assert owner.execute(active).fetchall() == [(1, "one")]
    owner.execute("DROP TRIGGER interrupt ON rehearsal.history")
    with (
        ledger.connect(owner.info.dbname, publisher.info.user) as concurrent,
        ThreadPoolExecutor(2) as pool,
    ):
        attempts = [
            pool.submit(publish, db, second, automatic, both, reports)
            for db in (publisher, concurrent)
        ]
        assert [f.result() for f in attempts] == [2, 2]
    assert owner.execute(
        "SELECT generation FROM rehearsal.history ORDER BY 1"
    ).fetchall() == [(1,), (2,)]
    assert publish(publisher, first, manual, reviews) == 1
    assert owner.execute(active).fetchall() == [(2, "two")]
    back = validate(
        owner,
        first,
        reviews,
        Request(first.manifest_sha256, 2, rollback=True),
        first_profile,
        second_profile,
    )
    approver.execute(ledger.PROMOTE, (scope, back.request.digest))
    confirm(graph, scope, back.request.digest)
    assert publish(publisher, first, back, reviews) == 3
    denied = validate(
        owner,
        second,
        both,
        Request(second.manifest_sha256, 3, rollback=True),
        second_profile,
        first_profile,
    )
    for selected, signer in scopes.items():
        signer.execute(ledger.PROMOTE, (selected, denied.request.digest))
        confirm(graph, selected, denied.request.digest)
    third = release(owner, tmp_path, "three")
    forward = validate(
        owner,
        third,
        both,
        Request(third.manifest_sha256, 3),
        derive_profile(owner, "three", uuid4()),
        first_profile,
    )
    for selected, signer in scopes.items():
        signer.execute(ledger.PROMOTE, (selected, forward.request.digest))
        confirm(graph, selected, forward.request.digest)
        confirm(graph, selected, denied.request.digest)
    disputed, _, _, rejected = admission.prepare(
        graph,
        staged(row),
        denials=denials,
        problem=Problem("c", "invalid", "Disputed evidence"),
    )
    with pytest.raises(PermissionError, match="cross-scope"):
        publish(publisher, second, denied, both)
    linked = (*denials, (rejected, disputed.adapter))
    current = tuple(
        replace(
            r, manifest=admission._link(r.manifest, linked[1:]), other_denials=linked
        )
        for r in both
    )
    with pytest.raises(ValueError, match="Uncorrected disputed"):
        publish(publisher, second, denied, current)
    # Reject a subset of the original batch as a whole. Its aggregate
    # mapping differs, but the original pair lacks individual comparisons.
    with monkeypatch.context() as fixture:
        fixture.setattr(admission, "reconstruct", binding)
        subset, _, _, systematic = admission.prepare(
            graph,
            staged(BINDING_UP),
            reader=binding,
            denials=linked,
            problem=Problem(None, "systematic", "Disputed mapping", "mapping"),
        )
    assert systematic.batch.mapping_sha256 != pair.evidence.batch.mapping_sha256
    added: admission.Denials = ((systematic, subset.adapter),)
    # Keep every previous denial. Check the newest one first and require
    # its specific reason so earlier blockers cannot mask a missing gate.
    for reason, overlap in (
        ("after systematic rejection", None),
        ("for disputed record", dict(SECOND, record="a")),
        ("for disputed locator", dict(FIRST, record="renamed")),
    ):
        if overlap is not None:
            attempt, _, _, named = admission.prepare(
                graph,
                staged(overlap),
                denials=linked,
                problem=Problem(str(overlap["record"]), "invalid", "Disputed evidence"),
            )
            added = ((named, attempt.adapter), *added)
        disputed_records = tuple(
            replace(
                r,
                manifest=admission._link(r.manifest, added),
                other_denials=(*added, *linked),
            )
            for r in current
        )
        for candidate, proof in ((second, denied), (third, forward)):
            with pytest.raises(
                PermissionError, match="Missing individual review " + reason
            ):
                publish(publisher, candidate, proof, disputed_records)
    owner.execute("""INSERT INTO terms_observation
        (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
        VALUES ('atlas',2,repeat('b',64),'https://example.org/change',now())""")
    # The observation alone remains eligible. The reporting release changed.
    assert owner.execute(
        "SELECT max(terms_version) FROM terms_observation WHERE artifact_id='panel'"
    ).fetchone() == (1,)
    with _closed_database() as target:
        with pytest.raises(PermissionError, match="rights"):
            promote(
                publisher,
                denied.request,
                directory=second.directory,
                target=target,
                validation=denied,
                records=disputed_records,
            )
        assert target.execute("""
            SELECT to_regnamespace('projection'), to_regnamespace('serving'),
                   to_regclass('public.alembic_serving')
        """).fetchone() == (None, None, None)
    assert owner.execute(active).fetchall() == [(3, "one")]
