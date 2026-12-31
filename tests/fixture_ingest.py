"""Reproduce the two-context source records under disposable test logins."""

import json
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
from uuid import uuid4

import pytest
from psycopg.errors import CheckViolation

from prima_cell_kg.adapter_validation import (
    CodeReview,
    record_adapter_evidence,
    record_code_review,
)
from prima_cell_kg.admission import (
    Inputs,
    Observation,
    admit,
    project_batch,
    review_strength,
)
from prima_cell_kg.checkpoint import Hold, Manifest
from prima_cell_kg.context import store_context
from prima_cell_kg.evidence import Stance
from prima_cell_kg.evidence_review import (
    Access,
    Agent,
    Batch,
    Claim,
    Inspection,
    Problem,
    Readers,
    Review,
    Sample,
    check_access,
    record_review,
    review_rights,
    simulate_review,
)
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import Database, upgrade, verify_revision
from tests.test_adapter_validation import adapt, evaluate, implementation
from tests.test_adapter_validation_postgres import approve_rules, checkpoint
from tests.test_admission import REPORT, staged
from tests.test_authority import BALANCE, RESERVE
from tests.test_evidence_fixture import DATA, lineage
from tests.test_evidence_review import BATCH
from tests.test_evidence_review_postgres import Sessions
from tests.test_lineage import derived, populate, release

type Receipt = tuple[Manifest, CodeReview, Review]


def _source(name: str) -> bytes:
    report = DATA["reports"][name]
    claim = DATA["claims"][report["claim"]]
    # Each synthetic experiment is a single sample. Keep measurements
    # specific to this source, without attributing a paper-only mention.
    samples = {}
    pending = [report["origin"]] if "origin" in report else []
    while pending:
        item = pending.pop()
        if item in DATA["experiments"]:
            samples[item] = DATA["experiments"][item]["sample"]
        else:
            pending.extend(DATA["derivations"][item])
    return json.dumps(
        [
            report,
            claim,
            DATA["contexts"][claim["context"]],
            DATA["predicate"],
            DATA["proteins"].get(claim["regulator"]),
            DATA["proteins"][claim["target"]],
            DATA["sources"][report["source"]]["form"],
            samples,
            {"rule": "assay-v1", "assessment": "pass"},
            DATA["technical"].get(report.get("technical")),
        ],
        sort_keys=True,
    ).encode()


def _pin(name: str) -> Artifact:
    edition = DATA["sources"][DATA["reports"][name]["source"]]["release"]
    return Artifact("report-" + name, edition, sha256(_source(name)).hexdigest())


def _origin(name: str) -> Artifact:
    row = DATA["reports"][name]
    key = row["origin"] if "origin" in row else "citation-" + row["paper"]
    return Artifact(key, "v1", "a" * 64)


def _reconstruct(source: Artifact, locator: str) -> Claim:
    assert source == _pin(locator)
    (
        report,
        claim,
        context,
        predicate,
        regulator,
        target,
        form,
        samples,
        quality,
        technical,
    ) = json.loads(_source(locator))
    caveats = f"{predicate['readout']}/{context['condition']}"
    if "paper" in report:
        caveats += "/publication_only/" + report["paper"]
    if technical is not None:
        assert technical["context"] == claim["context"]
        state = {True: "confounded", False: "unconfounded", None: "unassessed"}[
            technical.get("confounded")
        ]
        caveats += f"/technical/{report['technical']}/{state}"
    # Independent reading of the recorded interval against the assay bounds.
    stance = Stance.SUPPORT
    lo = hi = left = right = None
    if "null_ci95" in report:
        lo, hi = (Decimal(str(n)) for n in report["null_ci95"])
        left, right = (Decimal(str(n)) for n in predicate["equivalence"])
        stance = Stance.NULL if left <= lo <= hi <= right else Stance.INCONCLUSIVE
    details = Observation(
        source_form="curated",
        study_design="observational",
        method="interpretation" if form == "review_database" else "direct",
        epistemic_status="observed",
        quality_rule=quality["rule"],
        quality_assessment=quality["assessment"],
        sample_size=len(set(samples.values())) or None,
        experiment_ids=tuple(sorted(samples)),
        readout=predicate["readout"],
        conditions=context["condition"],
        independence="publication_only" if "paper" in report else "traceable",
        publication=report.get("paper"),
        stance=stance,
        ci_low=lo,
        ci_high=hi,
        margin_low=left,
        margin_high=right,
        technical=report.get("technical"),
    )
    return Claim(
        claim["regulator"],
        claim["target"],
        predicate["id"],
        {"activate": 1, "inhibit": -1}[claim["sign"]],
        claim["context"],
        locator,
        caveats,
        review_strength(details),
        predicate["mechanism"],
        regulator["state"],
        target["state"],
    )


def _inspect(batch: Batch, sample: Sample) -> Inspection:
    # Each reporting file has one record. Verify every sampled claim against its source.
    assert len(batch.rows) == 1 and sample.selected == (batch.rows[0].row_id,)
    row = batch.rows[0]
    expected = _reconstruct(batch.source, row.locator)
    problems = (
        ()
        if row.proposal == expected
        else (
            Problem(
                row.row_id,
                "systematic",
                "Fixture interpretation differs from source",
                "mapping",
            ),
        )
    )
    return Inspection(
        batch.adapter_sha256,
        batch.mapping_sha256,
        batch.release_diff_sha256,
        sample.selected,
        problems,
    )


def stage_report(name: str) -> bytes:
    row = DATA["reports"][name]
    claim = DATA["claims"][row["claim"]]
    experiments = (
        sorted({path[-1] for path in lineage(row["origin"])}) if "origin" in row else []
    )
    report = dict(
        REPORT,
        method="interpretation"
        if DATA["sources"][row["source"]]["form"] == "review_database"
        else "direct",
        experiment_ids=experiments,
        sample_size=len(experiments) or None,
        quality_assessment="pass",
        source_form="curated",
        conditions=DATA["contexts"][claim["context"]]["condition"],
    )
    if "paper" in row:
        report.update(independence="publication_only", publication=row["paper"])
    if "technical" in row:
        report.update(technical=row["technical"])
    if "null_ci95" in row:
        low, high = row["null_ci95"]
        left, right = DATA["predicate"]["equivalence"]
        report.update(
            stance="qualified_null"
            if low >= left and high <= right
            else "inconclusive",
            precision={
                "ci_low": str(low),
                "ci_high": str(high),
                "margin_low": str(left),
                "margin_high": str(right),
            },
        )
    return staged(
        {
            "record": name,
            "previous": None,
            "locator": name,
            "assertion": row["claim"],
            "report": report,
        }
    )


def _identities(db: Database) -> None:
    for protein in DATA["proteins"]:
        db.execute(
            """INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
               VALUES (%s,'protein',1,%s)""",
            (protein, protein),
        )
    for key, context in DATA["contexts"].items():
        store_context(
            db,
            key,
            terms={
                "taxon": context["taxon"],
                "cell_line": context["line"],
                "cell_state": context["condition"],
            },
            design="observational",
        )
    for key, record in DATA["technical"].items():
        db.execute(
            """INSERT INTO kg.technical_context(stable_id,context_id,confounded,detail_count)
               SELECT %s,id,%s,0 FROM kg.context WHERE stable_id=%s""",
            (key, record.get("confounded"), record["context"]),
        )
    for key, claim in DATA["claims"].items():
        if claim["regulator"] not in DATA["proteins"]:
            alias = claim["regulator"]
            candidates = [
                entity
                for entity, item in DATA["proteins"].items()
                if alias in item["aliases"]
            ]
            row = db.execute(
                """INSERT INTO kg.identifier(namespace, accession, source_release, kind, taxon)
                   VALUES ('alias',%s,'r1','protein',1) RETURNING id""",
                (alias,),
            ).fetchone()
            assert row is not None
            db.execute("INSERT INTO kg.identifier_revision VALUES (%s,1,false)", row)
            db.execute(
                """INSERT INTO kg.entity_mapping VALUES
                   (%s,'protein',NULL,1,'v1','crosswalk','r1','ambiguous',%s,NULL,1)""",
                (row[0], len(candidates)),
            )
            db.execute(
                """INSERT INTO kg.mapping_candidate
                   (identifier_id,mapping_release,kind,taxon_key,entity_id,candidate_taxon_key)
                   SELECT %s,'v1','protein',1,id,1 FROM kg.entity WHERE stable_id=ANY(%s)""",
                (row[0], candidates),
            )
            continue
        assertion = (
            """INSERT INTO kg.assertion
               (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
                is_symmetric,sign_rule,sign,mechanism,source_state,target_state)
               SELECT %s,'regulates',x.id,'protein',y.id,'protein',%s,false,'required',%s,
                      %s,%s,%s FROM kg.entity x, kg.entity y
               WHERE x.stable_id=%s AND y.stable_id=%s""",
            (
                key,
                claim["context"],
                int(adapt(claim["sign"].encode())) if "sign" in claim else None,
                DATA["predicate"]["mechanism"],
                DATA["proteins"][claim["regulator"]]["state"],
                DATA["proteins"][claim["target"]]["state"],
                claim["regulator"],
                claim["target"],
            ),
        )
        if "sign" not in claim:
            with pytest.raises(CheckViolation), db.transaction():
                db.execute(*assertion)
        else:
            db.execute(*assertion)


def prepare(db: Database) -> None:
    """Bind a pinned report to its full ancestry before attempting review."""
    with db.transaction():
        populate(db)
        db.execute("SET CONSTRAINTS ALL DEFERRED")
        _identities(db)
        for name, row in DATA["reports"].items():
            source = _pin(name)
            origin = _origin(name)
            if "paper" in row:
                parents = [
                    key
                    for key, exp in DATA["experiments"].items()
                    if exp["paper"] == row["paper"]
                ]
                release(db, origin.artifact_id, *parents)
                derived(db, origin.artifact_id)
            # Model the reporting file as a separate original so its own
            # export permission can never stand in for the observation's.
            db.execute(
                """INSERT INTO public.source_release
                   (artifact_id,resource,release_version,file_sha256,file_url,file_retrieved_at,
                    partition_name,upstream_ids,lineage_complete)
                   VALUES (%s,%s,%s,%s,'https://example.org/report',now(),'public','{}',true)""",
                (
                    source.artifact_id,
                    row["source"],
                    source.release_version,
                    source.file_sha256,
                ),
            )
            db.execute(
                """INSERT INTO kg.assertion_artifact
                   SELECT c.id, a.id, %s, %s FROM kg.assertion c, kg.artifact a
                   WHERE c.stable_id=%s AND a.stable_id=%s""",
                (name, source.artifact_id, row["claim"], origin.artifact_id),
            )
        db.execute("""
            INSERT INTO public.terms_observation
                (artifact_id,terms_version,terms_sha256,terms_url,terms_retrieved_at)
            SELECT artifact_id,1,repeat('b',64),'https://example.org/terms',now()
            FROM public.source_release
        """)
        restricted = [
            key
            for key, experiment in DATA["experiments"].items()
            if not experiment["allowed"]
        ]
        db.execute(
            """
            INSERT INTO public.license_decision
                (artifact_id,terms_version,decision_version,evaluator,status,audience,effective_at,
                 cost,permissions,providers,notices,required_controls)
            SELECT artifact_id,1,1,'tester','approved','team',now(),'free',
                   ARRAY['commercial','model_use','model_transfer','retention','storage','adaptation']
                   || CASE WHEN artifact_id=ANY(%s::text[]) THEN '{}'::text[] ELSE ARRAY['export'] END,
                   ARRAY['offline'],'{}','{}' FROM public.source_release
        """,
            (restricted,),
        )
    upgrade(db, "working")
    upgrade(db, "protected", protected_admin=db.info.user)


def ingest(sessions: Sessions, name: str, image: ContainerImage) -> Receipt:
    db, reviewer = sessions["owner"], sessions["reviewer"]
    source = _pin(name)
    access = Access(
        source.artifact_id,
        Agent(sessions["producer"].info.user, "original", "1", "a" * 64),
        Agent(reviewer.info.user, "independent", "1", "b" * 64),
        "team",
        "offline",
        "synthetic",
        review_rights(db, source, "team", "offline")[0],
        "seed",
    )
    verify_revision(sessions["approver"], "protected")
    sessions["approver"].execute(
        "SELECT authority.approve_scope(%s, %s, clock_timestamp() + interval '1 day')",
        (access.scope_id, access.policy_version),
    )
    sessions["approver"].execute(
        "SELECT authority.allow_route(%s,'model',10,0,'meter',60)", (access.scope_id,)
    )
    adapter = implementation(replace(BATCH, access=access, source=source))
    run = replace(
        adapter.run,
        image_digest=image.oci_manifest.removeprefix("sha256:"),
        container=image,
    )
    adapter = replace(adapter, run=run)
    if name == "original":
        with pytest.raises(Hold, match="container pin"):
            replace(adapter, run=replace(run, image_digest="0" * 64))
    approve_rules(sessions, adapter)
    inputs = Inputs(
        access, source, _source(name), stage_report(name), adapter, origin=_origin(name)
    )
    batch = project_batch(db, inputs)
    check_access(Readers(db, db), batch)
    # Reserve both synthetic reviews on the model route. The separate
    # standing-rules scope carries no spending authority.
    accountant = sessions["accountant"]
    verify_revision(accountant, "protected")
    attempts = (uuid4(), uuid4())
    for attempt, digest in zip(attempts, (adapter.digest, batch.digest), strict=True):
        args = (access.scope_id, access.policy_version, attempt, "model", digest, 5, 0)
        assert accountant.execute(RESERVE, args).fetchone() == (True,)
        assert accountant.execute(RESERVE, args).fetchone() == (False,)
    route = (access.scope_id, "model")
    assert db.execute(BALANCE, route).fetchone() == (10, 0, 2)
    code = evaluate(adapter, batch)
    (row,) = batch.rows
    assert row.proposal.sign in (-1, 1)
    inverted = replace(row, proposal=replace(row.proposal, sign=-row.proposal.sign))
    negative = simulate_review(replace(batch, rows=(inverted,)), _reconstruct, _inspect)
    assert negative.inspection.problems
    review = simulate_review(batch, _reconstruct, _inspect)
    assert not review.inspection.problems
    if DATA["reports"][name]["source"] == "digest":
        assert review.sample.individual == (name,)
        assert negative.comparisons[0].differences
        assert not review.comparisons[0].differences
        altered = json.loads(inputs.staged)
        altered["rows"][0]["report"]["quality_assessment"] = "fail"
        changed = project_batch(
            db, replace(inputs, staged=json.dumps(altered).encode())
        )
        mismatch = simulate_review(changed, _reconstruct, _inspect)
        assert mismatch.inspection.problems
        assert mismatch.comparisons[0].differences == ("strength",)
    manifest = checkpoint(code, review)
    assert manifest.run.require_container() == image
    if name == "original":
        # Neither the local reconstruction nor the producer login is a trusted verdict.
        with pytest.raises(ValueError, match="synthetic"):
            replace(access, data_class="live")
        with pytest.raises(PermissionError, match="reviewer login"):
            record_review(sessions["producer"], Readers(db, db), review)
        with pytest.raises(PermissionError):
            admit(db, inputs, manifest, code, review)
        assert not db.execute(
            "SELECT FROM kg.evidence WHERE locator='original'"
        ).fetchall()
    record_code_review(reviewer, Readers(db, db), batch, code)
    record_adapter_evidence(reviewer, Readers(db, db), adapter, review, code=code)
    for attempt in attempts:
        assert accountant.execute(
            "SELECT authority.settle(%s, 'meter', %s, clock_timestamp(), 1, 0, false)",
            (attempt, uuid4().hex),
        ).fetchone() == ("settled",)
    assert db.execute(BALANCE, route).fetchone() == (2, 0, 0)
    assert db.execute(
        """
        SELECT max(r.reserved_at) <= min(v.recorded_at),
               max(v.recorded_at) <= min(c.observed_at)
        FROM authority.reservation r JOIN authority.receipt c USING (attempt_id)
        CROSS JOIN authority.verdict v
        WHERE r.scope_id = %s AND v.scope_id IN (%s, %s)
        """,
        (access.scope_id, access.scope_id, adapter.rules_scope),
    ).fetchone() == (True, True)
    at = admit(db, inputs, manifest, code, review)
    assert admit(db, inputs, manifest, code, review) == at
    return manifest, code, review
