"""Authenticated review, transactional failure and reproducible cutoffs."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from uuid import uuid4

import pytest
from psycopg import errors

from prima_cell_kg.adapter_validation import (
    CodeReview,
    record_adapter_evidence,
    record_code_review,
)
from prima_cell_kg.admission import (
    Inputs,
    Observation,
    _lock_ledger,
    admit,
    cutoff,
    project_batch,
    review_strength,
)
from prima_cell_kg.checkpoint import Manifest
from prima_cell_kg.context import store_context
from prima_cell_kg.evidence import Stance, group_reports, load_reports
from prima_cell_kg.evidence_review import (
    Access,
    Agent,
    Batch,
    Claim,
    Database,
    Inspection,
    Readers,
    Review,
    Sample,
    review_rights,
    simulate_review,
)
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import upgrade, verify_revision
from tests import test_authority
from tests.test_adapter_validation import evaluate, implementation
from tests.test_adapter_validation_postgres import approve_rules, checkpoint
from tests.test_admission import FIRST, PRECISION, REPORT, SECOND, staged
from tests.test_evidence_review import BATCH
from tests.test_evidence_review_postgres import Sessions

pytestmark = test_authority.pytestmark
database = test_authority.database
logins = test_authority.logins

ORIGINAL = b"alpha:+ beta:+ corrected:- retired:- mention:+ p1"
SOURCE = Artifact("atlas", "1", sha256(ORIGINAL).hexdigest())
OTHER = Artifact("digest", "1", sha256(ORIGINAL).hexdigest())
ORIGIN = Artifact("panel", "1", sha256(b"one observation").hexdigest())
type Attempt = tuple[Inputs, Manifest, CodeReview, Review]


def test_upgrade_preserves_seed(db: Database) -> None:
    upgrade(db, "working", "w006_evidence")
    db.execute("INSERT INTO kg.study(stable_id,accession) VALUES ('seed','first')")
    for _ in range(2):
        upgrade(db, "working", "w007_admission")
        verify_revision(db, "working", "w007_admission")
        assert db.execute("SELECT stable_id FROM kg.study").fetchall() == [("seed",)]
        with pytest.raises(errors.CheckViolation), db.transaction():
            db.execute("DELETE FROM kg.admission_change")


def test_working_only_cannot_admit(db: Database) -> None:
    upgrade(db, "working")
    verify_revision(db, "working")
    with pytest.raises(RuntimeError, match="revision"):
        _lock_ledger(db)
    assert cutoff(db) == 0


def decision(
    db: Database, version: int, storage: bool, artifact: Artifact = SOURCE
) -> None:
    permissions = ["commercial", "model_use", "model_transfer"]
    if storage:
        permissions += ["storage", "retention", "adaptation"]
    db.execute(
        """
        INSERT INTO license_decision
        (artifact_id, terms_version, decision_version, evaluator, status, audience,
         effective_at, cost, permissions, providers, notices, required_controls)
        VALUES (%s, 1, %s, 'tester', 'approved', 'team', now(), 'free',
                %s, ARRAY['offline'], '{}', '{}')
    """,
        (artifact.artifact_id, version, permissions),
    )


@pytest.fixture(scope="module")
def graph(logins: Sessions) -> Sessions:
    db = logins["owner"]
    upgrade(db, "protected", protected_admin=db.info.user)
    upgrade(db, "working", "w004_context")
    store_context(db, "rest", terms={"taxon": "toy"}, design="observational")
    store_context(
        db,
        "partial",
        terms={"taxon": "toy"},
        missing={"cell_line": "unknown"},
        design="observational",
    )
    upgrade(db, "working")
    for pin in (SOURCE, OTHER, ORIGIN):
        db.execute(
            """
            INSERT INTO source_release
            (artifact_id, resource, release_version, file_sha256, file_url,
             file_retrieved_at, partition_name, upstream_ids, lineage_complete)
            VALUES (%s,%s,'1',%s,'https://example.org/panel',now(),'public','{}',true)
            """,
            (pin.artifact_id, pin.artifact_id, pin.file_sha256),
        )
        db.execute(
            """
            INSERT INTO terms_observation
            (artifact_id, terms_version, terms_sha256, terms_url, terms_retrieved_at)
            VALUES (%s,1,repeat('a',64),'https://example.org/terms',now())
        """,
            (pin.artifact_id,),
        )
        decision(db, 1, True, pin)
    db.execute("""
        INSERT INTO kg.study(stable_id,accession) VALUES ('one','one');
        INSERT INTO kg.sample(stable_id,study_id,accession) VALUES ('sample',1,'sample');
        INSERT INTO kg.publication(stable_id,identifier) VALUES ('p1','one'),('p2','two');
        INSERT INTO kg.experiment
          (stable_id,study_id,assay,sample_count)
        VALUES ('shared',1,'panel',1), ('outside',1,'panel',1);
        INSERT INTO kg.experiment_sample VALUES (1,1,1),(2,1,1);
        INSERT INTO kg.experiment_publication(experiment_id, publication_id) VALUES (1,1),(2,2);
        INSERT INTO kg.dataset_version(stable_id,accession,version,manifest_sha256)
        VALUES ('panel','panel','1',repeat('a',64));
        INSERT INTO kg.artifact(stable_id,dataset_version_id,experiment_count)
        VALUES ('panel',1,1);
        INSERT INTO kg.artifact_experiment VALUES (1,1);
        INSERT INTO kg.artifact(stable_id, experiment_count, origin_kind)
        VALUES ('atlas',0,'reference'),('digest',0,'reference');
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
        VALUES ('x','protein',1,'x'), ('y','protein',1,'y');
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,sign)
        VALUES ('up','regulates',1,'protein',2,'protein','rest',false,'required',1),
               ('down','regulates',1,'protein',2,'protein','rest',false,'required',-1);
        INSERT INTO kg.assertion
          (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
           is_symmetric,sign_rule,mechanism,source_state,target_state,sequence_ref,residue,site,after_state)
        VALUES ('modified','modifies',1,'protein',2,'protein','partial',false,'none',
                'transfer','active','native','ref','S',7,'modified');
        INSERT INTO kg.assertion_artifact
        VALUES (1,1,'alpha','atlas'),(1,1,'beta','atlas'),(2,1,'corrected','atlas'),
               (2,1,'retired','atlas'),(1,1,'mention','atlas'),(3,1,'site','atlas'),
               (1,1,'beta','digest');
    """)
    return logins


def reconstruct(source: Artifact, locator: str) -> Claim:
    assert source in (SOURCE, OTHER) and locator.encode() in ORIGINAL
    sign = 1 if locator.encode() + b":+" in ORIGINAL else -1
    citation = locator == "mention"
    caveats = "activity/rest" + ("/publication_only/p1" if citation else "")
    strength = review_strength(
        Observation(
            source_form="study",
            study_design="observational",
            method="direct",
            epistemic_status="observed",
            quality_rule="assay-v1",
            quality_assessment="pass",
            sample_size=1,
            experiment_ids=() if citation else ("shared",),
            readout="activity",
            conditions="rest",
            independence="publication_only" if citation else "traceable",
            publication="p1" if citation else None,
            stance=Stance.INCONCLUSIVE if locator == "alpha" else Stance.SUPPORT,
            ci_low=None,
            ci_high=None,
            margin_low=None,
            margin_high=None,
        )
    )
    if locator == "retired":
        caveats = strength = "withdrawal"
    return Claim(
        "x",
        "y",
        "regulates",
        sign,
        "rest",
        locator,
        caveats,
        strength,
        None,
        None,
        None,
    )


def inspect(batch: Batch, sample: Sample) -> Inspection:
    # The panel reports only sign and endpoint identity. Compare these on
    # every sampled row, then check interpretations through blind review.
    for row in batch.rows:
        if row.row_id in sample.selected:
            expected = reconstruct(batch.source, row.locator)
            assert (
                replace(
                    row.proposal, caveats=expected.caveats, strength=expected.strength
                )
                == expected
            )
    return Inspection(
        batch.adapter_sha256,
        batch.mapping_sha256,
        batch.release_diff_sha256,
        sample.selected,
        (),
    )


def prepare(
    graph: Sessions,
    payload: bytes,
    *,
    persist: bool = True,
    source: Artifact = SOURCE,
    reader: Callable[[Artifact, str], Claim] = reconstruct,
    rules: str | None = None,
) -> Attempt:
    db, reviewer = graph["owner"], graph["reviewer"]
    access = Access(
        uuid4().hex,
        Agent(graph["producer"].info.user, "original", "1", "a" * 64),
        Agent(reviewer.info.user, "independent", "1", "b" * 64),
        "team",
        "offline",
        "synthetic",
        review_rights(db, source, "team", "offline")[0],
        "seed",
    )
    verify_revision(graph["approver"], "protected")
    graph["approver"].execute(
        "SELECT authority.approve_scope(%s, %s, clock_timestamp() + interval '1 day')",
        (access.scope_id, access.policy_version),
    )
    graph["approver"].execute(
        "SELECT authority.allow_route(%s,'model',10,0,'meter',60)", (access.scope_id,)
    )
    adapter = implementation(replace(BATCH, access=access, source=source))
    if rules is not None:
        adapter = replace(adapter, rules_sha256=rules)
    approve_rules(graph, adapter)
    inputs = Inputs(access, source, ORIGINAL, payload, adapter, origin=ORIGIN)
    batch = project_batch(db, inputs)
    code = evaluate(adapter, batch)
    review = simulate_review(batch, reader, inspect)
    if persist:
        record_code_review(reviewer, Readers(db, db), batch, code)
        record_adapter_evidence(reviewer, Readers(db, db), adapter, review, code=code)
    return inputs, checkpoint(code, review), code, review


def population(db: Database, at: int) -> dict[str, str]:
    return {
        str(k): str(v)
        for k, v in db.execute(
            "SELECT locator,stable_id FROM kg.admitted_at(%s)", (at,)
        )
    }


def test_atomic_lifecycle(graph: Sessions) -> None:
    db = graph["owner"]
    payload = staged(FIRST, SECOND)
    unsigned = prepare(graph, payload, persist=False)
    with pytest.raises(PermissionError):
        admit(db, *unsigned)
    first = prepare(graph, payload)
    inputs, manifest, code, review = first
    modification = staged(dict(FIRST, assertion="modified", locator="site"))
    row = project_batch(db, replace(inputs, staged=modification)).rows[0]
    assert row.missing_context
    assert row.proposal == Claim(
        "x",
        "y",
        "modifies",
        None,
        "partial",
        "site",
        "activity/rest",
        reconstruct(SOURCE, "beta").strength,
        "transfer",
        "active",
        "native",
        "ref",
        "S",
        7,
        "modified",
    )
    for invalid in (
        staged(FIRST, dict(SECOND, report=dict(REPORT, cells=[1]))),
        staged(FIRST, dict(SECOND, assertion="absent")),
    ):
        with pytest.raises(ValueError):
            project_batch(db, replace(inputs, staged=invalid))
        assert db.execute(
            """
            SELECT review_sha256, reason FROM kg.admission_rejection
            WHERE staged_sha256 = %s AND stage = 'projection'
        """,
            (sha256(invalid).hexdigest(),),
        ).fetchall() == [(None, "invalid")]
    for bad in (
        replace(inputs, staged=staged(FIRST, dict(SECOND, cells=[1]))),
        replace(inputs, staged=staged(FIRST, dict(SECOND, assertion="absent"))),
        replace(inputs, staged=payload + b" "),
        replace(inputs, source_bytes=b"changed"),
    ):
        with pytest.raises(ValueError):
            admit(db, bad, manifest, code, review)
    for pin in (SOURCE, ORIGIN):
        excluded = prepare(graph, payload)
        db.execute(
            """
            INSERT INTO kg.artifact_exclusion(policy_sha256,artifact_id,reason)
            SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id = %s
        """,
            (excluded[0].access.policy_version, pin.artifact_id),
        )
        with pytest.raises(PermissionError, match="Excluded"):
            admit(db, *excluded)
    for field in (
        {"quality_assessment": "fail"},
        {"sample_size": 2},
        {"experiment_ids": ["shared"]},
    ):
        edited = staged(FIRST, dict(SECOND, report=REPORT | field))
        with pytest.raises(ValueError, match="staging"):
            admit(db, replace(inputs, staged=edited), manifest, code, review)
    # A conflict on the second insert must roll back even the first report.
    duplicate = prepare(graph, staged(FIRST, dict(SECOND, locator="alpha")))
    with pytest.raises(errors.UniqueViolation):
        admit(db, *duplicate)
    assert cutoff(db) == 0
    assert db.execute("SELECT * FROM kg.evidence").fetchall() == []
    assert db.execute(
        "SELECT count(*) FROM kg.admission_rejection WHERE stage='admission'"
    ).fetchone() == (11,)
    standing = sha256(b"excluded rules").hexdigest()
    db.execute(
        """
        INSERT INTO kg.artifact_exclusion(policy_sha256,artifact_id,reason)
        SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id = 'panel'
    """,
        (standing,),
    )
    for _ in range(2):
        excluded = prepare(graph, payload, rules=standing)
        with pytest.raises(PermissionError, match="Excluded"):
            admit(db, *excluded)

    with (
        test_authority.connect(db.info.dbname, db.info.user) as other,
        ThreadPoolExecutor(2) as pool,
    ):
        futures = [pool.submit(admit, writer, *first) for writer in (db, other)]
        at, replay = (future.result() for future in futures)
    assert replay == at == admit(db, *first)
    assert db.execute(
        """
        SELECT DISTINCT quality_assessment, sample_size, experiment_ids
        FROM kg.admitted_at(%s)
    """,
        (at,),
    ).fetchall() == [("pass", 1, ["shared"])]
    original = population(db, at)
    assert set(original) == {"alpha", "beta"}
    reports = load_reports(db, frozenset(original.values()))
    assert len(group_reports(list(reports.values())).groups) == 1
    explicit = dict(SECOND, report=dict(REPORT, experiment_ids=["shared"]))
    noop = prepare(graph, staged(explicit))
    assert admit(db, *noop) == at
    with pytest.raises(ValueError, match="contributing"):
        prepare(
            graph, staged(dict(SECOND, report=dict(REPORT, experiment_ids=["outside"])))
        )
    duplicate_id = prepare(graph, staged(dict(FIRST, record="alias")))
    with pytest.raises(errors.UniqueViolation, match="already active"):
        admit(db, *duplicate_id)
    assert cutoff(db) == at

    amended = dict(
        FIRST, previous=original["alpha"], report=dict(REPORT, stance="inconclusive")
    )
    amended_at = admit(db, *prepare(graph, staged(amended)))
    revised = population(db, amended_at)
    assert revised["alpha"] != original["alpha"]
    assert revised["beta"] == original["beta"]
    assert db.execute(
        """
        SELECT stance FROM kg.admitted_at(%s) WHERE locator = 'alpha'
    """,
        (amended_at,),
    ).fetchall() == [("inconclusive",)]
    assert population(db, at) == original
    corrected = dict(
        FIRST, previous=revised["alpha"], locator="corrected", assertion="down"
    )
    second = admit(db, *prepare(graph, staged(corrected)))
    assert second > at
    assert admit(db, *first) == second
    assert population(db, at) == original
    current = population(db, second)
    assert set(current) == {"corrected", "beta"}
    assert db.execute(
        """
        SELECT assertion_id FROM kg.changed_assertion WHERE batch_id = %s ORDER BY 1
    """,
        (second,),
    ).fetchall() == [(1,), (2,)]
    assert db.execute(
        """
        SELECT previous_sha256,coverage FROM kg.admission_change WHERE batch_id = %s
    """,
        (second,),
    ).fetchone() == (revised["alpha"], "individual")
    with pytest.raises(ValueError, match="Stale predecessor"):
        admit(db, *prepare(graph, staged(dict(corrected, previous="a" * 64))))
    withdrawal = dict(
        corrected, locator="retired", report=None, previous=current["corrected"]
    )
    end = admit(db, *prepare(graph, staged(withdrawal)))
    assert population(db, end) == {"beta": original["beta"]}
    assert population(db, second) == current
    assert db.execute("SELECT count(*) FROM kg.evidence").fetchone() == (4,)
    with pytest.raises(errors.CheckViolation):
        db.execute("DELETE FROM kg.admission_change")
    with pytest.raises(errors.InsufficientPrivilege):
        graph["producer"].execute("SELECT kg.lock_admission()")

    citation = dict(REPORT, independence="publication_only", publication="p1")
    mention = dict(FIRST, record="c", locator="mention", report=citation)
    with pytest.raises(ValueError, match="publication"):
        prepare(
            graph, staged(dict(mention, report=dict(citation, publication="absent")))
        )
    outside = prepare(
        graph, staged(dict(mention, report=dict(citation, publication="p2")))
    )
    with pytest.raises(PermissionError, match="lineage"):
        admit(db, *outside)
    valid = prepare(graph, staged(mention))
    assert valid[-1].batch.rows[0].proposal.caveats.endswith("/publication_only/p1")
    end = admit(db, *valid)
    members = population(db, end)
    reports = load_reports(db, frozenset(members.values()))
    result = group_reports(list(reports.values()))
    assert result.unknown == (members["mention"],)
    assert len(result.groups) == 1
    assert db.execute(
        """
        SELECT p.stable_id FROM kg.admitted_at(%s) e
        JOIN kg.publication p ON p.id = e.publication_id
        WHERE e.independence = 'publication_only'
    """,
        (end,),
    ).fetchall() == [("p1",)]

    def retiring(source: Artifact, locator: str) -> Claim:
        return replace(
            reconstruct(source, locator), caveats="withdrawal", strength="withdrawal"
        )

    renumbered = staged(
        dict(SECOND, previous=original["beta"], report=None),
        dict(SECOND, record="d"),
    )
    moved = admit(db, *prepare(graph, renumbered, reader=retiring))
    assert moved > end and admit(db, *noop) == moved
    assert db.execute(
        "SELECT stable_id FROM kg.admitted_at(%s) WHERE locator = 'beta'", (moved,)
    ).fetchall() == [(population(db, moved)["beta"],)]
    assert population(db, moved)["beta"] != original["beta"]

    mirror = prepare(graph, staged(SECOND), source=OTHER)
    end = admit(db, *mirror)
    ids = frozenset(
        str(r[0])
        for r in db.execute(
            "SELECT stable_id FROM kg.admitted_at(%s) WHERE locator = 'beta'", (end,)
        )
    )
    assert len(ids) == 2
    assert len(group_reports(list(load_reports(db, ids).values())).groups) == 1

    # A reporting-only change invalidates replay even with a cleared origin.
    decision(db, 2, False)
    with pytest.raises(PermissionError):
        admit(db, *first)
    with pytest.raises(PermissionError, match="admission rights"):
        admit(db, *prepare(graph, payload))
    assert admit(db, *mirror) == end
    # A change in the observation ledger invalidates independent reporters.
    decision(db, 2, False, ORIGIN)
    with pytest.raises(ValueError, match="staging"):
        admit(db, *mirror)
    with pytest.raises(PermissionError, match="admission rights"):
        admit(db, *prepare(graph, staged(SECOND), source=OTHER))
    assert cutoff(db) == end

    decision(db, 3, True)
    decision(db, 3, True, ORIGIN)
    _check_quarantine_and_retry(graph, end)


def _check_quarantine_and_retry(graph: Sessions, before: int) -> None:
    db = graph["owner"]
    head = db.execute("""
        SELECT version_sha256 FROM kg.admission_change
        WHERE record_id='a' AND evidence_id IS NULL
    """).fetchone()
    assert head is not None
    row = dict(FIRST, previous=head[0], locator="corrected", assertion="down")
    wrong = staged(dict(row, report=dict(REPORT, quality_assessment="fail")))
    inputs, manifest, code, quarantine = prepare(graph, wrong)
    assert quarantine.comparisons[0].differences == ("strength",)
    with pytest.raises(PermissionError):
        admit(db, inputs, manifest, code, quarantine)

    # A separately approved scope cannot silently drop or override the dispute.
    def disagree(source: Artifact, locator: str) -> Claim:
        claim = reconstruct(source, locator)
        return replace(claim, strength=claim.strength.replace('"pass"', '"fail"'))

    other, record, accepted, evidence = prepare(graph, wrong, reader=disagree)
    assert not evidence.comparisons[0].differences
    with pytest.raises(PermissionError, match="cross-scope"):
        admit(db, other, record, accepted, evidence)
    other = replace(other, other_denials=((quarantine, inputs.adapter),))
    with pytest.raises(ValueError, match="Uncorrected disputed"):
        admit(db, other, record, accepted, evidence)
    assert cutoff(db) == before

    for changes in (
        {"sample_size": 2},
        {"independence": "unknown"},
        {"precision": PRECISION},
    ):
        altered = replace(inputs, staged=staged(dict(row, report=REPORT | changes)))
        comparison = simulate_review(project_batch(db, altered), reconstruct, inspect)
        assert comparison.comparisons[0].differences == ("strength",)
    retry = replace(
        inputs,
        staged=staged(row),
        previous_reviews=(quarantine,),
        previous_adapters=(inputs.adapter,),
    )
    batch = project_batch(db, retry)
    fixed = simulate_review(batch, reconstruct, inspect)
    record_adapter_evidence(
        graph["reviewer"],
        Readers(db, db),
        retry.adapter,
        fixed,
        code=code,
        previous=retry.previous_reviews,
        previous_adapters=retry.previous_adapters,
    )
    history = replace(manifest.notes, reviews=(*manifest.notes.reviews, fixed.digest))
    after = admit(db, retry, replace(manifest, notes=history), code, fixed)
    assert after > before and "corrected" in population(db, after)
