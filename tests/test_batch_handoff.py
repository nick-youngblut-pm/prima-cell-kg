"""One synthetic attempt and independent records. No backend or account."""

import json
import subprocess
import sys
from dataclasses import replace
from hashlib import sha256
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from prima_cell_kg.checkpoint import Attempt, BatchTarget, Hold, Intent, Work, reconcile
from prima_cell_kg.images import ContainerImage
from tools.batch_handoff import (
    Inspection,
    Job,
    Observation,
    Probe,
    ProbeEvidence,
    Receipt,
    Recorded,
    inspect,
    plan_probe,
)

PROJECT = "example-test"
REGION = "test-region"
WORKER = f"probe-worker@{PROJECT}.iam.gserviceaccount.com"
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
        "network": f"projects/{PROJECT}/global/networks/test-network",
        "batch": {
            "subnetwork": f"projects/{PROJECT}/regions/{REGION}/subnetworks/test-subnet",
            "machine_type": "test-machine",
            "billing_tolerance_usd_micros": 0,
        },
        "service_accounts": {
            "reader": WORKER.replace("worker", "reader"),
            "batch_pull": WORKER,
        },
        "proposed_routes": {"batch": {"unit": "usd_micros", "ceiling": 100}},
    }


def plan(**changes: Any) -> Probe:
    target = changes.get("development", development())
    reference = f"{target['registry']}/probe@{OCI}"
    fields: dict[str, Any] = {
        "development": target,
        "owner_project": PROJECT,
        "worker": target["service_accounts"]["batch_pull"],
        "approved_reference": reference,
        "container": ContainerImage(reference),
        "maximum_usd_micros": 100,
    }
    return plan_probe(**(fields | changes))


PROBE = plan()
ATTEMPT = uuid4()
SAVED = Recorded(
    PROJECT,
    REGION,
    ATTEMPT,
    f"job-{ATTEMPT.hex}",
    PROBE.request_digest,
    "batch",
    "unknown",
    None,
    PROBE.container,
)
JOB = Job(
    f"projects/{PROJECT}/locations/{REGION}/jobs/job-{ATTEMPT.hex}",
    ATTEMPT,
    PROBE.request_digest,
    WORKER,
    f"{development()['registry']}/probe@{OCI}",
)
DONE = Observation(JOB, "succeeded", "test-log", b"sum=55")
FINAL = Receipt(JOB, 30, 30)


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
    assert result == Inspection("succeeded", sha256(b"sum=55").hexdigest(), 100, True)


def test_lost_ack_and_delayed_billing() -> None:
    assert SAVED.bind(PROBE) == JOB
    # Reconstruct the projection without an acknowledgement from submission.
    restored = replace(SAVED)
    for state in ("pending", "running", "failed"):
        job = Observation(JOB, state, "test-log")
        assert inspect(plan(), restored, (job,)) == Inspection(state, None, 100, True)
    digest = sha256(b"sum=55").hexdigest()
    assert inspect(plan(), restored, (DONE,)) == Inspection(
        "succeeded", digest, 100, True
    )
    saved = replace(restored, state="succeeded", output_digest=digest)
    for _ in range(2):
        assert inspect(plan(), saved, (DONE,), receipt=FINAL) == Inspection(
            "succeeded", digest, 30, False
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"owner_project": "other-project"},
        {"development": development() | {"environment": "production"}},
        {"development": development() | {"region": ""}},
        {"development": development() | {"network": "other-network"}},
        {
            "development": development()
            | {"batch": {"subnetwork": "other", "machine_type": "test-machine"}}
        },
        {"worker": WORKER.replace("worker", "reader")},
        {"worker": WORKER.replace("worker", "second")},
        {"worker": WORKER.replace(PROJECT, "other-project")},
        {"approved_reference": JOB.image.replace(OCI, SQUASHFS)},
        {"approved_reference": JOB.image.replace("probe@", "other@")},
        {"approved_reference": "latest"},
        {"container": None},
        {"maximum_usd_micros": 0},
        {"maximum_usd_micros": 101},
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
        replace(SAVED, request_digest=plan(maximum_usd_micros=99).request_digest),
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
                replace(JOB, worker="other"),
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
        replace(FINAL, usage_usd_micros=31),
        Receipt(JOB, 101, 101),
        Receipt(JOB, -1, -1),
        Receipt(JOB, True, 1),
    ],
)
def test_conflicting_accounting(receipt: Receipt) -> None:
    with pytest.raises(ValueError):
        inspect(PROBE, SAVED, (DONE,), receipt=receipt)


def tolerant(tolerance: Any, maximum: int = 100_000) -> Probe:
    target = development()
    target["proposed_routes"]["batch"]["ceiling"] = maximum
    target["batch"]["billing_tolerance_usd_micros"] = tolerance
    return plan(development=target, maximum_usd_micros=maximum)


@pytest.mark.parametrize(
    ("usage", "billed", "accepted"),
    [
        (50_000, 50_000, True),
        (50_000, 100_000, True),
        (50_000, 0, True),
        (49_999, 100_000, False),
        (50_001, 0, False),
        # Within the tolerance, but above the reservation.
        (100_000, 100_001, False),
        (100_001, 100_000, False),
        (0, -1, False),
        (-1, 0, False),
        (1, True, False),
    ],
)
def test_billing_tolerance(usage: int, billed: int, accepted: bool) -> None:
    probe = tolerant(50_000)
    saved = replace(SAVED, request_digest=probe.request_digest)
    job = saved.bind(probe)
    done = (replace(DONE, job=job),)
    receipt = Receipt(job, usage, billed)
    if not accepted:
        with pytest.raises(ValueError, match="accounting mismatch"):
            inspect(probe, saved, done, receipt=receipt)
        return
    result = inspect(probe, saved, done, receipt=receipt)
    assert (result.charged_usd_micros, result.outstanding) == (billed, False)


@pytest.mark.parametrize("tolerance", [None, 50_001, -1, True, "0"])
def test_invalid_billing_tolerance(tolerance: Any) -> None:
    with pytest.raises(ValueError, match="billing tolerance"):
        tolerant(tolerance)


def test_billing_tolerance_is_part_of_the_approved_request() -> None:
    target = development()
    del target["batch"]["billing_tolerance_usd_micros"]
    with pytest.raises(ValueError, match="billing tolerance"):
        plan(development=target)
    assert tolerant(1).request_digest != tolerant(2).request_digest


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


def test_v4_request_digest() -> None:
    assert PROBE.request_digest == (
        "f3598cecc191750c12f276c7e4e41dc464b1262e04c6667103faedc0d6bbd0a3"
    )


@pytest.mark.parametrize(
    "probe",
    [
        plan(
            development=development()
            | {"network": f"projects/{PROJECT}/global/networks/other-network"}
        ),
        plan(development=development(registry="other-registry")),
        plan(
            development=development()
            | {"service_accounts": {"batch_pull": WORKER.replace("worker", "second")}}
        ),
        plan(
            development=development()
            | {"batch": development()["batch"] | {"machine_type": "other-machine"}}
        ),
        plan(container=replace(PROBE.container, recipe=OCI, squashfs=SQUASHFS)),
        plan(
            development=development(digest=SQUASHFS),
            approved_reference=JOB.image.replace(OCI, SQUASHFS),
            container=replace(
                PROBE.container, reference=JOB.image.replace(OCI, SQUASHFS)
            ),
        ),
        plan(maximum_usd_micros=99),
    ],
)
def test_request_drift(probe: Probe) -> None:
    with pytest.raises(ValueError, match="checkpoint mismatch"):
        SAVED.bind(probe)


@pytest.mark.parametrize("recorded", [SAVED, replace(SAVED, state="failed")])
def test_failed_job_still_costs_money(recorded: Recorded) -> None:
    failed = Observation(JOB, "failed", "test-log")
    assert inspect(PROBE, recorded, (failed,), receipt=FINAL) == Inspection(
        "failed", None, 30, False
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
    evidence = ProbeEvidence(PROBE, PROBE.container, 330, (DONE,))
    checked = reconcile(attempt, evidence)
    assert evidence(checked) == ("succeeded", sha256(b"sum=55").hexdigest())
    assert evidence.binding()[-1] == 330
    with pytest.raises(Hold):
        replace(evidence, max_seconds=299).binding()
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
    evidence = ProbeEvidence(PROBE, PROBE.container, 330, nonexecution=JOB)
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
        replace(JOB, worker="other"),
        replace(JOB, request_digest="0" * 64),
    ):
        observed = Observation(conflict, "running", "example-log")
        evidence = ProbeEvidence(PROBE, PROBE.container, 330, (observed,))
        (transition,) = evidence.lookup(intent, SAVED.job_id)
        assert transition.state == "running" and not transition.evidence_complete
        with pytest.raises(Hold, match="incomplete job evidence"):
            reconcile(attempt, evidence)
    for wrong in (replace(JOB, resource="other"), replace(JOB, attempt_id=uuid4())):
        mismatch = replace(DONE, job=wrong)
        with pytest.raises(Hold):
            ProbeEvidence(PROBE, PROBE.container, 330, (mismatch,)).lookup(
                intent, SAVED.job_id
            )
