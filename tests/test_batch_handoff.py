"""One synthetic attempt and independent records. No backend or account."""

import json
import subprocess
import sys
from dataclasses import asdict, replace
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from prima_cell_kg.checkpoint import (
    Attempt,
    BatchTarget,
    Hold,
    Intent,
    Work,
    reconcile,
    run_name,
)
from prima_cell_kg.images import ContainerImage
from tools.batch_handoff import (
    Inspection,
    Job,
    Observation,
    Probe,
    ProbeEvidence,
    Receipt,
    Recorded,
    Site,
    inspect,
    plan_probe,
)

PROJECT = "example-test"
REGION = "test-region"
SITE = Site("test-org", "test-jobs", "test-domain", "test-queue", "test-cluster")
OCI = "sha256:" + "a" * 64
SQUASHFS = "sha256:" + "b" * 64


def development(registry: str = "test-registry", digest: str = OCI) -> dict[str, Any]:
    repository = f"{REGION}-docker.pkg.dev/{PROJECT}/{registry}"
    return {
        "environment": "development",
        "project": PROJECT,
        "region": REGION,
        "registry": repository,
        "gar": {
            "format": "DOCKER",
            "private": True,
            "image": f"{repository}/probe@{digest}",
        },
        "union": asdict(SITE),
        "proposed_routes": {"batch": {"unit": "usd_micros", "ceiling": 1990}},
    }


def plan(**changes: Any) -> Probe:
    target = changes.get("development", development())
    reference = f"{target['registry']}/probe@{OCI}"
    fields: dict[str, Any] = {
        "development": target,
        "owner_project": PROJECT,
        "approved_reference": reference,
        "container": ContainerImage(reference),
        "micros_per_second": 3,
        "fixed_micros": 10,
        "maximum_usd_micros": 1990,
    }
    return plan_probe(**(fields | changes))


PROBE = plan()
ATTEMPT = uuid4()
SAVED = Recorded(
    PROJECT,
    REGION,
    ATTEMPT,
    run_name(ATTEMPT),
    PROBE.request_digest,
    "batch",
    "unknown",
    None,
    PROBE.container,
)
JOB = Job(
    f"test-org/test-jobs/test-domain/{run_name(ATTEMPT)}",
    ATTEMPT,
    PROBE.request_digest,
    f"{development()['registry']}/probe@{OCI}",
)
DONE = Observation(JOB, "succeeded", "test-log", b"sum=55")
FINAL = Receipt(JOB, 30)
CHARGE = 30 * 3 + 10


def test_recover_after_fixture_writer_exits(tmp_path: Path) -> None:
    # Separate synthetic checkpoint and scheduler records, no acknowledgement.
    writer = """
from dataclasses import asdict
import json
from pathlib import Path
import sys
from tests.test_batch_handoff import SAVED, JOB
directory = Path(sys.argv[1])
for name, record in [("attempt", SAVED), ("backend", JOB)]:
    (directory / name).write_text(json.dumps(asdict(record), default=str))
"""
    subprocess.run(
        [sys.executable, "-c", writer, str(tmp_path)],
        cwd=Path(__file__).resolve().parents[1],
        check=True,
        capture_output=True,
    )

    def load(name: str) -> dict[str, Any]:
        fields: dict[str, Any] = json.loads((tmp_path / name).read_text())
        fields["attempt_id"] = UUID(fields["attempt_id"])
        return fields

    saved = load("attempt")
    saved["container"] = ContainerImage(**saved["container"])
    restored = Recorded(**saved)
    backend = Job(**load("backend"))
    assert backend.attempt_id != ATTEMPT
    result = inspect(plan(), restored, (replace(DONE, job=backend),))
    assert result == Inspection("succeeded", sha256(b"sum=55").hexdigest(), 1990, True)


def test_lost_ack_and_delayed_billing() -> None:
    assert SAVED.bind(PROBE) == JOB
    # Reconstruct the projection without an acknowledgement from submission.
    restored = replace(SAVED)
    for state in ("pending", "running", "failed"):
        job = Observation(JOB, state, "test-log")
        assert inspect(plan(), restored, (job,)) == Inspection(state, None, 1990, True)
    digest = sha256(b"sum=55").hexdigest()
    assert inspect(plan(), restored, (DONE,)) == Inspection(
        "succeeded", digest, 1990, True
    )
    saved = replace(restored, state="succeeded", output_digest=digest)
    for _ in range(2):
        assert inspect(plan(), saved, (DONE,), receipt=FINAL) == Inspection(
            "succeeded", digest, CHARGE, False
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"owner_project": "other-project"},
        {"development": development() | {"environment": "production"}},
        {"development": development() | {"region": ""}},
        {"development": development() | {"union": asdict(SITE) | {"queue": ""}}},
        {"development": development() | {"union": {"queue": "test-queue"}}},
        {"development": development() | {"union": asdict(SITE) | {"other": "x"}}},
        {"approved_reference": JOB.image.replace(OCI, SQUASHFS)},
        {"approved_reference": JOB.image.replace("probe@", "other@")},
        {"approved_reference": "latest"},
        {"container": None},
        {"maximum_usd_micros": 0},
        {"maximum_usd_micros": 1991},
        # Less than the whole time limit at the approved rate.
        {"maximum_usd_micros": 1809},
        {"micros_per_second": 0},
        {"micros_per_second": 3.0},
        {"fixed_micros": -1},
        {"maximum_usd_micros": True},
    ],
)
def test_bad_proposal(changes: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        plan(**changes)


@pytest.mark.parametrize(
    "recorded",
    [
        replace(SAVED, project="other-project"),
        replace(SAVED, region="other-region"),
        replace(SAVED, route="slurm"),
        replace(SAVED, attempt_id=uuid4()),
        replace(SAVED, job_id=None),
        replace(SAVED, job_id="other"),
        replace(SAVED, request_digest=plan(maximum_usd_micros=1989).request_digest),
        replace(SAVED, state="failed"),
        replace(SAVED, output_digest="0" * 64),
    ],
)
def test_checkpoint_drift(recorded: Recorded) -> None:
    with pytest.raises(ValueError):
        inspect(PROBE, recorded, (DONE,))


@pytest.mark.parametrize(
    "matches",
    [
        (),
        (DONE, DONE),
        (replace(DONE, state="unknown"),),
        (replace(DONE, log_ref=""),),
        (replace(DONE, state="running"),),
        (replace(DONE, staged=None),),
        (replace(DONE, staged=b"sum=54"),),
        *(
            (replace(DONE, job=job),)
            for job in [
                replace(JOB, resource="other"),
                replace(JOB, attempt_id=uuid4()),
                replace(JOB, image="other"),
                replace(JOB, request_digest="0" * 64),
            ]
        ),
    ],
)
def test_ambiguous_or_conflicting_records(matches: tuple[Observation, ...]) -> None:
    with pytest.raises(ValueError):
        inspect(PROBE, SAVED, matches)


@pytest.mark.parametrize(
    "receipt",
    [
        replace(FINAL, job=replace(JOB, resource="other")),
        # 661 seconds at the approved rate exceed the reservation.
        Receipt(JOB, 661),
        Receipt(JOB, -1),
        Receipt(JOB, True),
    ],
)
def test_conflicting_accounting(receipt: Receipt) -> None:
    with pytest.raises(ValueError):
        inspect(PROBE, SAVED, (DONE,), receipt=receipt)


def test_charge_covers_every_recorded_second() -> None:
    for seconds, charge in ((0, 10), (1, 13), (660, 1990)):
        result = inspect(PROBE, SAVED, (DONE,), receipt=Receipt(JOB, seconds))
        assert (result.charged_usd_micros, result.outstanding) == (charge, False)


def test_rate_is_part_of_the_approved_request() -> None:
    digests = {
        plan(**changes).request_digest
        for changes in ({}, {"micros_per_second": 2}, {"fixed_micros": 9})
    }
    assert len(digests) == 3


def test_no_settlement_while_running() -> None:
    with pytest.raises(ValueError):
        inspect(PROBE, SAVED, (Observation(JOB, "running", "test-log"),), receipt=FINAL)


def test_running_cannot_return_to_pending() -> None:
    with pytest.raises(ValueError):
        inspect(
            PROBE,
            replace(SAVED, state="running"),
            (Observation(JOB, "pending", "test-log"),),
        )


def test_v6_request_digest() -> None:
    assert PROBE.request_digest == (
        "02d6540dcc322b77dfdd2488c379a65402e8f5405a48502183d24486ee8c8baf"
    )


@pytest.mark.parametrize(
    "probe",
    [
        *(
            plan(development=development() | {"union": asdict(SITE) | {key: "other"}})
            for key in asdict(SITE)
        ),
        plan(development=development(registry="other-registry")),
        plan(container=replace(PROBE.container, recipe=OCI, squashfs=SQUASHFS)),
        plan(
            development=development(digest=SQUASHFS),
            approved_reference=JOB.image.replace(OCI, SQUASHFS),
            container=replace(
                PROBE.container, reference=JOB.image.replace(OCI, SQUASHFS)
            ),
        ),
        plan(maximum_usd_micros=1989),
    ],
)
def test_request_drift(probe: Probe) -> None:
    with pytest.raises(ValueError, match="checkpoint mismatch"):
        SAVED.bind(probe)


@pytest.mark.parametrize("recorded", [SAVED, replace(SAVED, state="failed")])
def test_failed_job_still_costs_money(recorded: Recorded) -> None:
    failed = Observation(JOB, "failed", "test-log")
    assert inspect(PROBE, recorded, (failed,), receipt=FINAL) == Inspection(
        "failed", None, CHARGE, False
    )


@pytest.mark.parametrize(
    "registry",
    [
        f"{REGION}-docker.pkg.dev/other-project/test-registry",
        f"other-region-docker.pkg.dev/{PROJECT}/test-registry",
    ],
)
def test_registry_must_match_project_and_region(registry: str) -> None:
    with pytest.raises(ValueError, match="development target mismatch"):
        plan(development=development() | {"registry": registry})


def test_valid_image_in_another_repository_is_rejected() -> None:
    other = JOB.image.replace("test-registry/", "other-registry/")
    with pytest.raises(ValueError, match="image mismatch"):
        plan(
            approved_reference=other,
            container=replace(PROBE.container, reference=other),
        )


def test_image_to_job_and_resume() -> None:
    digest = sha256(b"sum=55").hexdigest()
    assert inspect(PROBE, SAVED, (DONE,)).output_digest == digest
    image = PROBE.container
    for wrong in (
        replace(image, reference=image.reference.replace("probe@", "other@")),
        replace(image, reference=image.reference.replace(OCI, SQUASHFS)),
        # Batch runs the registry image itself, never a converted copy.
        replace(image, recipe=OCI, squashfs=SQUASHFS),
    ):
        with pytest.raises(ValueError, match="checkpoint mismatch"):
            replace(SAVED, container=wrong).bind(PROBE)
        if wrong.reference != image.reference:
            job = replace(JOB, image=wrong.reference)
            with pytest.raises(ValueError, match="job identity"):
                inspect(PROBE, SAVED, (replace(DONE, job=job),))


@pytest.mark.parametrize(
    "digests", [{"recipe": OCI}, {"squashfs": OCI}, {"recipe": OCI, "squashfs": ""}]
)
def test_conversion_digests_come_together(digests: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="conversion digest"):
        replace(PROBE.container, **digests)


@pytest.mark.parametrize(
    "reference",
    [
        "image:latest",
        "registry/probe@" + OCI,
        JOB.image + ":tag",
        JOB.image.replace("probe@", "probe:latest@"),
        JOB.image.replace(OCI, OCI.upper()),
    ],
)
def test_unpinned_or_ambiguous_image(reference: str) -> None:
    with pytest.raises(ValueError):
        replace(PROBE.container, reference=reference)


@pytest.mark.parametrize(
    "change",
    [
        {"gar": None},
        {"gar": {}},
        {"gar": development()["gar"] | {"private": False}},
        {"gar": development()["gar"] | {"format": "other"}},
        {
            "gar": development()["gar"]
            | {"image": JOB.image.replace("probe@", "other@")}
        },
        {"gar": development()["gar"] | {"image": JOB.image.replace(OCI, SQUASHFS)}},
    ],
)
def test_require_planned_platform_image(change: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="image mismatch"):
        plan(development=development() | change)


def test_checkpoint_and_accountant_share_one_probe_snapshot() -> None:
    target = BatchTarget(PROJECT, REGION)
    work = Work("probe", "batch", PROBE.request_digest, target)
    intent = Intent(work, ATTEMPT)
    attempt = Attempt(intent, SAVED.job_id)
    evidence = ProbeEvidence(PROBE, PROBE.container, 660, (DONE,))
    checked = reconcile(attempt, evidence)
    assert evidence(checked) == ("succeeded", sha256(b"sum=55").hexdigest())
    assert evidence.binding()[-1] == 660
    with pytest.raises(Hold):
        replace(evidence, max_seconds=599).binding()
    with pytest.raises(Hold):
        reconcile(replace(attempt, job_id=None), evidence)
    for conflict in (
        replace(evidence, matches=()),
        replace(evidence, matches=(DONE, DONE)),
        replace(evidence, matches=(replace(DONE, staged=None),)),
        replace(evidence, nonexecution=JOB),
        replace(
            evidence,
            saved_container=replace(PROBE.container, recipe=OCI, squashfs=OCI),
        ),
    ):
        with pytest.raises(Hold):
            reconcile(attempt, conflict)


def test_nonexecution_is_inspectable_but_needs_accounting() -> None:
    target = BatchTarget(PROJECT, REGION)
    intent = Intent(Work("probe", "batch", PROBE.request_digest, target), ATTEMPT)
    attempt = Attempt(intent, SAVED.job_id)
    evidence = ProbeEvidence(PROBE, PROBE.container, 660, nonexecution=JOB)
    assert evidence.lookup(intent, SAVED.job_id)[0].state == "cancelled"
    assert evidence(replace(attempt, state="cancelled")) == ("cancelled", None)
    with pytest.raises(Hold, match="independent cancellation"):
        reconcile(attempt, evidence)
    with pytest.raises(Hold):
        replace(evidence, nonexecution=replace(JOB, resource="other")).lookup(
            intent, SAVED.job_id
        )


def test_configuration_conflict_keeps_authenticated_execution() -> None:
    target = BatchTarget(PROJECT, REGION)
    intent = Intent(Work("probe", "batch", PROBE.request_digest, target), ATTEMPT)
    attempt = Attempt(intent, SAVED.job_id)
    for conflict in (
        replace(JOB, image=JOB.image.replace(OCI, SQUASHFS)),
        replace(JOB, request_digest="0" * 64),
    ):
        observed = Observation(conflict, "running", "example-log")
        evidence = ProbeEvidence(PROBE, PROBE.container, 660, (observed,))
        (transition,) = evidence.lookup(intent, SAVED.job_id)
        assert transition.state == "running" and not transition.evidence_complete
        with pytest.raises(Hold, match="incomplete job evidence"):
            reconcile(attempt, evidence)
    for wrong in (replace(JOB, resource="other"), replace(JOB, attempt_id=uuid4())):
        mismatch = replace(DONE, job=wrong)
        with pytest.raises(Hold):
            ProbeEvidence(PROBE, PROBE.container, 660, (mismatch,)).lookup(
                intent, SAVED.job_id
            )
