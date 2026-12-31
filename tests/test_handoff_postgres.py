"""Carry one scheduled export from its release request to the active pointer."""

import logging
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from time import time

import pytest
from psycopg import errors

from prima_cell_kg.promotion import Request, derive_profile
from prima_cell_kg.schema import Database
from prima_cell_kg.unattended import Schedule, request_publication
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests import test_promotion_postgres as promotion
from tests import test_telemetry
from tests import test_unattended_postgres as scheduled
from tests.test_evidence_review_postgres import Sessions
from tests.test_operations import PASSED
from tests.test_unattended import EXPORT, PUBLISH
from tools.batch_handoff import Probe

pytestmark = ledger.pytestmark
database = ledger.database
logins = ledger.logins
graph = admission.graph
publisher = promotion.publisher
settings = scheduled.settings
pin = scheduled.pin
example = scheduled.example
evidence = scheduled.evidence


def test_request_reaches_the_active_pointer(
    graph: Sessions,
    publisher: Database,
    example: tuple[Schedule, Probe],
    evidence: scheduled.BatchEvidence,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.DEBUG)
    owner = graph["owner"]
    promotion.reserve_before_review(monkeypatch)
    pair = promotion.reviewed_pair(graph, monkeypatch)
    candidate = promotion.release(owner, tmp_path, "one")

    publication = replace(PUBLISH, expected_generation=0)
    accounting = scheduled.approved(
        replace(example[0], publication=publication), graph, evidence
    )
    store, backend, current = scheduled.begin(accounting)
    current = store.dispatch(current, EXPORT)
    # The export task's recorded output is the release manifest itself.
    output = (candidate.directory / "manifest.json").read_bytes()
    scheduled.finish(backend, output)
    current = store.recover(current)
    profile = derive_profile(owner, "one", publication.release)
    handoff = request_publication(
        store,
        store.read(current.lease),
        accounting,
        now=int(time()),
        publication=publication,
        manifest_sha256=sha256(output).hexdigest(),
        previous=None,
        profile=profile,
        checks=PASSED,
    )

    request = Request(**handoff)
    proof = promotion.validate(owner, candidate, (pair,), request, profile)
    assert proof.checks == PASSED
    scope = pair.code.access.scope_id
    promotion.confirm(graph, scope, request.digest)
    active = "SELECT generation, snapshot_id, manifest FROM rehearsal.active"
    # The request reached the publisher but conveys no approval.
    with pytest.raises(errors.RaiseException, match="approval"):
        promotion.publish(publisher, candidate, proof, (pair,))
    assert owner.execute(active).fetchall() == []
    graph["approver"].execute(ledger.PROMOTE, (scope, request.digest))
    promotion.confirm(graph, scope, request.digest)
    assert promotion.publish(publisher, candidate, proof, (pair,)) == 1
    assert owner.execute(active).fetchall() == [(1, "one", request.manifest_sha256)]
    # A replay reports the original release again.
    assert promotion.publish(publisher, candidate, proof, (pair,)) == 1

    logged = test_telemetry.records(caplog)
    assert [(r["stage"], r["error_class"]) for r in logged] == [
        ("export", None),
        ("promotion", "denied"),
        ("restore", None),
        ("promotion", None),
        ("promotion", None),
    ]
    # Every attempt, including the refused one, names the same two-record release.
    for field in ("release", "snapshot", "policy", "software", "result_count"):
        assert len({r[field] for r in logged}) == 1
    assert logged[0]["result_count"] == 2
    assert logged[2]["run"] == logged[3]["run"] != logged[1]["run"]
    claim = pair.evidence.batch.rows[0].proposal
    for secret in (
        claim.strength,
        claim.locator,
        pair.evidence.batch.access.producer.login,
        request.manifest_sha256,
        str(tmp_path),
    ):
        assert secret not in caplog.text
