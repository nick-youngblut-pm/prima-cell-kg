"""Only a published release with a ready serving copy resolves."""

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from psycopg import errors

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.consensus import SCORING_VERSION
from prima_cell_kg.promotion import Request
from prima_cell_kg.resolver import Location, resolve
from prima_cell_kg.schema import Database
from prima_cell_kg.snapshot import freeze_default
from tests import test_admission_postgres as admission
from tests import test_authority as ledger
from tests import test_promotion_postgres as promotion
from tests.test_adapter_validation_postgres import approve_rules
from tests.test_evidence_review_postgres import Sessions
from tests.test_snapshot import POLICY

pytestmark = ledger.pytestmark
database = ledger.database
logins = ledger.logins
graph = admission.graph
publisher = promotion.publisher


def _serve(db: Database, snapshot_id: str) -> int:
    """Stand in for the restricted job that verifies and registers a copy."""
    row = db.execute(
        """INSERT INTO snapshot_catalog.generation
             (snapshot_id,instance_name,database_name,isolation,workload_identity,
              reader_role,serving_revision)
           VALUES (%s,'fixture','copy','separate_database','worker','reader','s001_projection')
           RETURNING generation""",
        (snapshot_id,),
    ).fetchone()
    assert row is not None and type(row[0]) is int
    db.execute(
        """UPDATE snapshot_catalog.generation
           SET status='ready', verified_at=clock_timestamp() WHERE generation=%s""",
        row,
    )
    return row[0]


def test_only_published_and_ready_releases_resolve(
    graph: Sessions,
    publisher: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner = graph["owner"]

    def reserve(sessions: Sessions, adapter: Adapter) -> None:
        approve_rules(sessions, adapter)
        promotion.reserve(
            sessions, adapter.run.scope_id, adapter.run.policy_version, 10
        )

    monkeypatch.setattr(admission, "approve_rules", reserve)
    reviews = (promotion.reviewed_pair(graph, monkeypatch),)
    freeze_default(
        owner,
        release_id="release-draft",
        snapshot_id="draft",
        audience="team",
        policy_sha256=POLICY,
        scoring_version=SCORING_VERSION,
    )
    release = promotion.release(owner, tmp_path, "one")
    first = _serve(owner, "one")
    lookups: tuple[Callable[[], Location], ...] = (
        lambda: resolve(owner, release_id="release-one"),
        lambda: resolve(owner, snapshot_id="one"),
    )

    def refused(*queries: Callable[[], Location]) -> None:
        for query in queries:
            with pytest.raises(LookupError, match="No available"):
                query()

    draft = (
        lambda: resolve(owner, release_id="release-draft"),
        lambda: resolve(owner, snapshot_id="draft"),
        lambda: resolve(owner, snapshot_id="absent"),
    )
    # The copy for "one" is ready but nothing has approved its release.
    refused(*draft, *lookups)
    proof = promotion.validate(
        owner,
        release,
        reviews,
        Request(release.manifest_sha256, 0),
        promotion.profile(),
    )
    scope = reviews[0].evidence.batch.access.scope_id
    promotion.confirm(graph, scope, proof.request.digest)
    with pytest.raises(errors.RaiseException, match="approval"):
        promotion.publish(publisher, release, proof, reviews)
    refused(*lookups)

    graph["approver"].execute(ledger.PROMOTE, (scope, proof.request.digest))
    promotion.confirm(graph, scope, proof.request.digest)
    assert promotion.publish(publisher, release, proof, reviews) == 1
    location, same = (query() for query in lookups)
    assert location == same
    assert (location.release_id, location.snapshot_id) == ("release-one", "one")
    assert location.manifest_sha256 == release.manifest_sha256
    assert (location.audience, location.purpose) == ("team", "exploration")
    assert (location.generation, location.database_name) == (first, "copy")
    refused(*draft)
    # A release ID never works as a snapshot ID, or the reverse.
    refused(
        lambda: resolve(owner, snapshot_id="release-one"),
        lambda: resolve(owner, release_id="one"),
    )
    with pytest.raises(ValueError, match="one release"):
        resolve(owner, release_id="release-one", snapshot_id="one")
    with pytest.raises(errors.InsufficientPrivilege):
        resolve(graph["producer"], release_id="release-one")

    owner.execute(
        "UPDATE snapshot_catalog.generation SET status='retired' WHERE generation=%s",
        (first,),
    )
    refused(*lookups)
    replacement = _serve(owner, "one")
    renewed = lookups[0]()
    assert replacement > first
    assert renewed == replace(
        location, generation=replacement, verified_at=renewed.verified_at
    )
