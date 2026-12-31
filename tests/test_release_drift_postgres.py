"""A published record can only disappear for a reason the history records."""

from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.admission import admit, withdrawal_strength
from prima_cell_kg.evidence_review import Claim
from prima_cell_kg.operations import Removal
from prima_cell_kg.promotion import (
    Request,
    Reviews,
    derive_profile,
    removals,
)
from prima_cell_kg.rights import Artifact
from prima_cell_kg.schema import Database
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests import test_promotion_postgres as promotion
from tests.test_adapter_validation_postgres import approve_rules
from tests.test_admission import SECOND, staged
from tests.test_evidence_review_postgres import Sessions

pytestmark = ledger.pytestmark
database = ledger.database
logins = ledger.logins
graph = admission.graph
publisher = promotion.publisher


def test_unexplained_loss_blocks_publication(
    graph: Sessions,
    publisher: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner, approver = graph["owner"], graph["approver"]

    def reserve(sessions: Sessions, adapter: Adapter) -> None:
        approve_rules(sessions, adapter)
        promotion.reserve(
            sessions, adapter.run.scope_id, adapter.run.policy_version, 10
        )

    monkeypatch.setattr(admission, "approve_rules", reserve)
    pair = promotion.reviewed_pair(graph, monkeypatch)
    early = promotion.release(owner, tmp_path, "early")
    row = dict(SECOND, record="c")
    inputs, manifest, code, evidence = admission.prepare(graph, staged(row))
    admit(owner, inputs, manifest, code, evidence)
    single = Reviews(manifest, code, evidence)
    full = promotion.release(owner, tmp_path, "full")
    profiles = {
        name: derive_profile(owner, name, uuid4()) for name in ("early", "full")
    }
    assert {k: p.accepted for k, p in profiles.items()} == {"early": 2, "full": 3}

    def approve(request: Request, *records: Reviews) -> None:
        for record in records:
            scope = record.code.access.scope_id
            approver.execute(ledger.PROMOTE, (scope, request.digest))
            promotion.confirm(graph, scope, request.digest)

    first = Request(full.manifest_sha256, 0)
    proof = promotion.validate(owner, full, (pair, single), first, profiles["full"])
    approve(first, pair, single)
    assert promotion.publish(publisher, full, proof, (pair, single)) == 1

    # The candidate predates the third record. Every integrity check passes.
    stale = Request(early.manifest_sha256, 1)
    proof = promotion.validate(
        owner, early, (pair,), stale, profiles["early"], profiles["full"]
    )
    approve(stale, pair)
    assert removals(owner, "full", "early") == {Removal.UNEXPLAINED: 1}
    assert removals(owner, "full", "early", rollback=True) == {Removal.ROLLBACK: 1}
    with pytest.raises(ValueError, match="integrity"):
        promotion.publish(publisher, early, proof, (pair,))

    policy = inputs.access.policy_version
    for reason, change in (
        (
            Removal.EXCLUSION,
            """INSERT INTO kg.artifact_exclusion(policy_sha256,artifact_id,reason)
               SELECT %s,id,'excluded' FROM kg.artifact WHERE stable_id='panel'""",
        ),
        (
            Removal.SUPERSESSION,
            """INSERT INTO kg.artifact_supersession(previous_id,replacement_id,reason)
               SELECT p.id,r.id,%s FROM kg.artifact p, kg.artifact r
               WHERE p.stable_id='panel' AND r.stable_id='atlas'""",
        ),
    ):
        with owner.transaction(force_rollback=True):
            owner.execute(change, (policy,))
            assert removals(owner, "full", "early") == {reason: 1}
    # A new decision explains the loss only when it stops permitting export.
    for dropped, reason in (
        ("nothing", Removal.UNEXPLAINED),
        ("export", Removal.RIGHTS),
    ):
        with owner.transaction(force_rollback=True):
            owner.execute(
                """INSERT INTO license_decision
                (artifact_id,terms_version,decision_version,evaluator,status,audience,
                 effective_at,cost,permissions,providers,notices,required_controls)
                SELECT artifact_id,terms_version,3,evaluator,status,audience,now(),cost,
                       array_remove(permissions::text[],%s),providers,notices,required_controls
                FROM license_decision WHERE artifact_id='panel' AND decision_version=2""",
                (dropped,),
            )
            assert removals(owner, "full", "early") == {reason: 1}

    # Withdraw the record for real. Only a candidate frozen afterward explains it.
    version = str(
        owner.execute(
            "SELECT version_sha256 FROM kg.admission_change WHERE record_id='c'"
        ).fetchall()[0][0]
    )

    def notice(source: Artifact, locator: str) -> Claim:
        return replace(
            admission.reconstruct(source, locator),
            caveats="withdrawal",
            strength=withdrawal_strength("c", version, "beta"),
        )

    withdrawal = staged(dict(row, previous=version, report=None))
    admit(owner, *admission.prepare(graph, withdrawal, reader=notice))
    after = promotion.release(owner, tmp_path, "after")
    assert removals(owner, "full", "early") == {Removal.UNEXPLAINED: 1}
    assert removals(owner, "full", "after") == {Removal.CORRECTION: 1}
    request = Request(after.manifest_sha256, 1)
    proof = promotion.validate(
        owner,
        after,
        (pair,),
        request,
        derive_profile(owner, "after", uuid4()),
        profiles["full"],
    )
    approve(request, pair)
    assert promotion.publish(publisher, after, proof, (pair,)) == 2
