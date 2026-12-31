"""Only a published release with a ready serving copy resolves."""

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest
from psycopg import errors

from prima_cell_kg.adapter_validation import Adapter
from prima_cell_kg.consensus import SCORING_VERSION
from prima_cell_kg.promotion import Request, derive_profile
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
    profile = derive_profile(owner, "one", uuid4())
    proof = promotion.validate(
        owner, release, reviews, Request(release.manifest_sha256, 0), profile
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

    with owner.transaction(), pytest.raises(RuntimeError, match="idle"):
        owner.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        resolve(owner, release_id="release-one")

    # A newer publication moves the pointer. The earlier release still resolves.
    newer = promotion.release(owner, tmp_path, "two")
    proof = promotion.validate(
        owner,
        newer,
        reviews,
        Request(newer.manifest_sha256, 1),
        derive_profile(owner, "two", uuid4()),
        profile,
    )
    graph["approver"].execute(ledger.PROMOTE, (scope, proof.request.digest))
    promotion.confirm(graph, scope, proof.request.digest)
    assert promotion.publish(publisher, newer, proof, reviews) == 2
    assert owner.execute("SELECT snapshot_id FROM rehearsal.active").fetchall() == [
        ("two",)
    ]
    assert [query() for query in lookups] == [location, location]

    # The draft gets a ready copy and a publication of other content. Only the
    # manifest differs, so nothing else can refuse it.
    owner.execute(
        """INSERT INTO snapshot_catalog.manifest
           VALUES ('draft','ref-draft',repeat('a',64),repeat('b',64))"""
    )
    _serve(owner, "draft")
    owner.execute(
        """INSERT INTO rehearsal.validation VALUES
           (repeat('c',64),'release-draft','draft',repeat('f',64),2,false,false,
            repeat('d',64),repeat('8',64),repeat('9',64),
            clock_timestamp()+interval '1 hour')"""
    )
    owner.execute(
        """INSERT INTO rehearsal.history
             (generation,request,release_id,snapshot_id,manifest,profile,rollback,automatic)
           VALUES (3,repeat('c',64),'release-draft','draft',repeat('f',64),
                   repeat('9',64),false,false)"""
    )
    refused(*draft)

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
