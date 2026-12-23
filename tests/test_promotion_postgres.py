"""Authenticated, disposable rehearsal with a real isolated restore on every attempt."""

import os
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from uuid import UUID, uuid4

import psycopg
import pytest
from psycopg import errors, sql

from prima_cell_kg.admission import admit
from prima_cell_kg.consensus import SCORING_VERSION, build_consensus
from prima_cell_kg.evidence_review import Claim
from prima_cell_kg.export import VerifiedRelease, export_release
from prima_cell_kg.operations import IntegrityChecks, ReleaseProfile
from prima_cell_kg.promotion import Request, Reviews, Validation, promote, requirements
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import freeze_default
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests.test_admission import FIRST, REPORT, SECOND, staged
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
    for _ in range(2):
        upgrade(db, "protected", "p002_promotion", protected_admin=db.info.user)
        verify_revision(db, "protected", "p002_promotion")
        assert db.execute("SELECT duty FROM authority.principal").fetchall() == [
            ("approver",)
        ]
        assert db.execute("SELECT * FROM rehearsal.active").fetchall() == []
        with pytest.raises(errors.UniqueViolation), db.transaction():
            db.execute(
                "INSERT INTO authority.principal SELECT * FROM authority.principal"
            )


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
                    rehearsal.history TO {p};
                GRANT EXECUTE ON FUNCTION kg.lock_snapshot_inputs, rehearsal.begin_change,
                    rehearsal.record TO {p};
                GRANT USAGE ON SCHEMA rehearsal TO {a}, {approver};
                GRANT EXECUTE ON FUNCTION rehearsal.authorize TO {approver};
                GRANT EXECUTE ON FUNCTION rehearsal.confirm TO {a}
                """).format(
                    p=name,
                    a=sql.Identifier(graph["accountant"].info.user),
                    approver=sql.Identifier(graph["approver"].info.user),
                )
            )
            with ledger.connect(owner.info.dbname, role) as db:
                yield db
        finally:
            admin.execute(sql.SQL("DROP OWNED BY {}").format(name))
            admin.execute(sql.SQL("DROP ROLE {}").format(name))


def test_separated_roles(graph: Sessions, publisher: Database) -> None:
    for duty in ("reviewer", "approver", "accountant", "producer"):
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
            "calibration",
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
        """SELECT rehearsal.confirm(scope_id, %s, revision, clock_timestamp(), %s)
           FROM authority.scope WHERE scope_id = %s""",
        (request, HASH, scope),
    )


def reserve(graph: Sessions, scope: str, policy: str, units: int) -> UUID:
    attempt = uuid4()
    graph["accountant"].execute(
        ledger.RESERVE, (scope, policy, attempt, "model", HASH, units, 0)
    )
    return attempt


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


def profile() -> ReleaseProfile:
    return ReleaseProfile(
        release=uuid4(),
        accepted=2,
        rejected=0,
        source={"atlas": 2},
        predicate={"regulates": 2},
        context={"rest": 2},
        support={"support": 1, "inconclusive": 1},
        missingness={"none": 2},
        disagreement={"none": 2},
        coverage={"sample": 2},
        rights_by_source={"atlas": "1.2"},
    )


def validate(
    owner: Database,
    release: VerifiedRelease,
    reviews: Reviews,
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
    for scope, coverage in requirements(owner, release.snapshot_id, (reviews,)):
        owner.execute(
            "INSERT INTO rehearsal.requirement VALUES (%s,%s,%s)",
            (request.digest, scope, coverage),
        )
    return proof


def publish(
    publisher: Database,
    release: VerifiedRelease,
    validation: Validation,
    reviews: Reviews,
) -> int:
    with _closed_database() as target:
        return promote(
            publisher,
            validation.request,
            directory=release.directory,
            target=target,
            validation=validation,
            records=(reviews,),
        )


def reviewed_pair(graph: Sessions, monkeypatch: pytest.MonkeyPatch) -> Reviews:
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
    # Extend the blind fixture reader with the assay's fixed conditions.
    read = admission.reconstruct

    def binding(source: Artifact, locator: str) -> Claim:
        return replace(
            read(source, locator),
            mechanism="direct_binding",
            source_state="native",
            target_state="native",
        )

    up = dict(FIRST, assertion="binding-up", report=dict(REPORT, stance="inconclusive"))
    down = dict(
        SECOND,
        locator="corrected",
        assertion="binding-down",
        report=dict(REPORT, experiment_ids=["shared"]),
    )
    with monkeypatch.context() as fixture:
        fixture.setattr(admission, "reconstruct", binding)
        inputs, manifest, code, evidence = admission.prepare(
            graph, staged(up, down), reader=binding
        )
    access = evidence.batch.access
    reserve(graph, access.scope_id, access.policy_version, 10)
    admit(owner, inputs, manifest, code, evidence)
    assert owner.execute(
        "SELECT quality_assessment, sample_size, experiment_ids FROM kg.evidence ORDER BY locator"
    ).fetchall() == [("pass", 1, ["shared"]), ("pass", 1, ["shared"])]
    return Reviews(manifest, code, evidence)


def test_publication_and_recovery(
    graph: Sessions,
    publisher: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner, approver = graph["owner"], graph["approver"]
    reviews = reviewed_pair(graph, monkeypatch)
    code, evidence = reviews.code, reviews.evidence
    access = evidence.batch.access
    scope = access.scope_id
    first, second = release(owner, tmp_path, "one"), release(owner, tmp_path, "two")
    assert len(requirements(owner, first.snapshot_id, (reviews,))) == 2
    with owner.transaction(force_rollback=True):
        # Even a new positive admission decision changes the reviewed pin.
        admission.decision(owner, 3, True, admission.ORIGIN)
        with pytest.raises(PermissionError, match="observation rights"):
            requirements(owner, first.snapshot_id, (reviews,))
    first_profile, second_profile = profile(), profile()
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
    with pytest.raises(ValueError, match="integrity"):
        publish(
            publisher,
            first,
            replace(manual, checks=replace(manual.checks, sdk_results_match=None)),
            reviews,
        )
    with pytest.raises(ValueError, match="checksum"):
        publish(publisher, second, manual, reviews)
    with pytest.raises(ValueError, match="run record"):
        publish(
            publisher,
            first,
            manual,
            replace(reviews, code=replace(code, reason="changed")),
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
                records=(reviews,),
            )
            == 1
        )
        assert target.execute("""
            SELECT claim_id, locator, group_id, relative_stance, rules_sha256
            FROM serving.evidence WHERE outcome='comparison_only'
        """).fetchall() == [
            ("binding-down", "alpha", None, None, code.adapter.rules_sha256)
        ]

    # Even a manually approved comparison against the wrong baseline cannot
    # replace the active selection.
    wrong = validate(
        owner,
        second,
        reviews,
        Request(second.manifest_sha256, 1),
        second_profile,
        profile(),
    )
    approver.execute(ledger.PROMOTE, (scope, wrong.request.digest))
    confirm(graph, scope, wrong.request.digest)
    with pytest.raises(errors.RaiseException, match="Stale"):
        publish(publisher, second, wrong, reviews)
    assert owner.execute(active).fetchall() == [(1, "one")]

    automatic = validate(
        owner,
        second,
        reviews,
        Request(second.manifest_sha256, 1, automatic=True),
        second_profile,
        first_profile,
    )
    key = automatic.request.digest
    confirm(graph, scope, key)
    # No manual approval of this digest, even for the successful retry.
    with pytest.raises(errors.RaiseException, match="approval"):
        publish(publisher, second, automatic, reviews)
    approver.execute(ledger.ALLOW, (scope, "slurm", 10, 4))
    approver.execute(
        """SELECT rehearsal.authorize(%s,%s,0,1,%s,%s,now()+interval '1 hour')""",
        (scope, key, HASH, HASH),
    )
    confirm(graph, scope, key)
    owner.execute(
        """INSERT INTO rehearsal.calibration
        SELECT scope_id,coverage,%s,now()+interval '1 day' FROM rehearsal.requirement
        WHERE request=%s ORDER BY coverage LIMIT 1""",
        (HASH, key),
    )
    with pytest.raises(errors.RaiseException, match="calibration"):
        publish(publisher, second, automatic, reviews)
    owner.execute(
        """INSERT INTO rehearsal.calibration
        SELECT scope_id,coverage,%s,now()+interval '1 day' FROM rehearsal.requirement
        WHERE request=%s ORDER BY coverage OFFSET 1""",
        (HASH, key),
    )
    with pytest.raises(errors.RaiseException, match="Stale"):
        publisher.execute(
            "SELECT rehearsal.record(%s,%s,now()+interval '1 hour')",
            (manual.request.digest, manual.digest),
        )
    # Fail as late as commit. The first pointer must still be readable.
    owner.execute("""
        CREATE FUNCTION rehearsal.interrupt() RETURNS trigger LANGUAGE plpgsql
        AS $$ BEGIN RAISE EXCEPTION 'interrupted'; END $$;
        CREATE CONSTRAINT TRIGGER interrupt AFTER INSERT ON rehearsal.history
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION rehearsal.interrupt()
    """)
    with pytest.raises(errors.RaiseException, match="interrupted"):
        publish(publisher, second, automatic, reviews)
    assert owner.execute(active).fetchall() == [(1, "one")]
    owner.execute("DROP TRIGGER interrupt ON rehearsal.history")
    assert publish(publisher, second, automatic, reviews) == 2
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
        reviews,
        Request(second.manifest_sha256, 3, rollback=True),
        second_profile,
        first_profile,
    )
    approver.execute(ledger.PROMOTE, (scope, denied.request.digest))
    confirm(graph, scope, denied.request.digest)
    another = uuid4().hex
    approver.execute(ledger.APPROVE, (another,))
    approver.execute(ledger.ALLOW, (another, "model", 10, 0))
    graph["reviewer"].execute(
        "SELECT authority.record_verdict(%s,%s,'batch',%s,'reject',%s)",
        (another, evidence.batch.digest, access.producer.login, HASH),
    )
    with pytest.raises(PermissionError, match="cross-scope"):
        publish(publisher, second, denied, reviews)
    owner.execute("""INSERT INTO terms_observation
        (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
        VALUES ('atlas',2,repeat('b',64),'https://example.org/change',now())""")
    # The observation alone remains eligible. The reporting release changed.
    assert owner.execute(
        "SELECT max(terms_version) FROM terms_observation WHERE artifact_id='panel'"
    ).fetchone() == (1,)
    with pytest.raises(PermissionError, match="rights"):
        publish(publisher, second, denied, reviews)
    assert owner.execute(active).fetchall() == [(3, "one")]
