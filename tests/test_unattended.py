"""One synthetic schedule using the development and Batch contracts."""

from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from prima_cell_kg.authority import (
    AUTHORITY_REVISION,
    batch_bound,
    model_bound,
    slurm_bound,
)
from prima_cell_kg.checkpoint import Amount, Grant, Hold, Work
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.unattended import Controls, Publication, Schedule, Task
from tests import test_development
from tests.test_batch_handoff import plan as batch_plan
from tests.test_operations import CANDIDATE
from tools.batch_handoff import Probe

pin = test_development.pin
settings = test_development.settings

PUBLISH = Publication("export", CANDIDATE, "internal", "rehearsal", 2)
EXPORT = Work("export", "slurm", "a" * 64)
SECOND = Work("second", "slurm", "b" * 64)


@pytest.fixture
def example(settings: Path, pin: Path) -> tuple[Schedule, Probe]:
    settings.write_text(
        settings.read_text()
        .replace("usd_micros = 10", "usd_micros = 1000")
        .replace("max_parallel_jobs = 10", "max_parallel_jobs = 1")
        .replace("max_attempts = 10", "max_attempts = 2")
        .replace("max_age_seconds = 10", "max_age_seconds = 120")
    )
    pin.write_text(pin.read_text().replace("p001_authority", AUTHORITY_REVISION))
    development = test_development.plan(settings, pin)
    controls = Controls.from_plan(development)
    cost = Amount(
        *batch_bound(seconds=300, micros_per_second=2, fixed_micros=30, tries=1)
    )
    # One schedule with every route, so its image also needs the Slurm digests.
    image = ContainerImage(
        development["gar"]["image"], "sha256:" + "c" * 64, "sha256:" + "b" * 64
    )
    probe = batch_plan(
        development=development,
        container=image,
        micros_per_second=2,
        fixed_micros=30,
        maximum_usd_micros=cost.units,
    )
    batch = Work("probe", "batch", probe.request_digest, controls.target)
    overhead = Grant(
        Work("session", "model", "c" * 64), Amount(*model_bound(5, 2, 3)), 1
    )
    compute = Amount(*slurm_bound(cpus=2, gpus=1, seconds=3))
    return Schedule(
        run_id=uuid4().hex,
        objective="Rehearse release request",
        inputs=("d" * 64,),
        revision="example",
        image=probe.container.oci_manifest.removeprefix("sha256:"),
        container=probe.container,
        session=uuid4(),
        acceptance_seconds=10,
        main_cap=5,
        delegate_caps=(2, 3),
        tasks=(
            Task(overhead, "synthetic", "example-model", 600),
            Task(Grant(EXPORT, compute, 2), "synthetic", "staging", 3),
            Task(
                Grant(SECOND, Amount(*slurm_bound(cpus=1, gpus=1, seconds=3)), 1),
                "synthetic",
                "staging",
                3,
            ),
            Task(Grant(batch, cost, 1), "synthetic", "volume", 300),
        ),
        controls=controls,
        publication=PUBLISH,
    ), probe


def test_scope_commits_to_destinations_and_review(
    example: tuple[Schedule, Probe],
) -> None:
    schedule, _ = example
    assert schedule.container is not None
    reordered = replace(schedule.controls, limits=schedule.controls.limits[::-1])
    assert replace(schedule, controls=reordered).scope_id == schedule.scope_id
    first, *rest = schedule.tasks
    for changed in (
        replace(schedule, publication=None),
        replace(
            schedule, container=replace(schedule.container, recipe="sha256:" + "1" * 64)
        ),
        replace(schedule, publication=replace(PUBLISH, purpose="other")),
        replace(schedule, tasks=(replace(first, destination="other"), *rest)),
        replace(schedule, tasks=(replace(first, data_class="other"), *rest)),
        replace(schedule, controls=replace(schedule.controls, max_parallel_jobs=2)),
    ):
        assert changed.scope_id != schedule.scope_id
    with pytest.raises(Hold):
        schedule.grant(replace(EXPORT, request_digest="0" * 64))


def test_only_model_work_may_omit_the_image(
    example: tuple[Schedule, Probe],
) -> None:
    schedule, _ = example
    model, slurm, _, batch = schedule.tasks
    for task in (slurm, batch):
        with pytest.raises(Hold, match="image target"):
            replace(schedule, tasks=(model, task), publication=None, container=None)
    with pytest.raises(Hold, match="image target"):
        replace(schedule, image="0" * 64)
    run = replace(schedule, tasks=(model,), publication=None, container=None).run(
        "policy"
    )
    assert run.container is None and run.image_digest == schedule.image


def test_only_slurm_needs_the_conversion(example: tuple[Schedule, Probe]) -> None:
    schedule, _ = example
    assert schedule.container is not None
    image = ContainerImage(schedule.container.reference)
    model, slurm, _, batch = schedule.tasks
    plain = replace(schedule, tasks=(model, batch), publication=None, container=image)
    assert plain.run("policy").require_container(batch.grant.work.batch) == image
    with pytest.raises(Hold, match="converted image"):
        replace(plain, tasks=(model, slurm))


def test_unbounded_work(example: tuple[Schedule, Probe]) -> None:
    schedule, _ = example
    with pytest.raises(Hold, match="image target"):
        replace(
            schedule,
            controls=replace(
                schedule.controls, registry=schedule.controls.registry + "-other"
            ),
        )
    with pytest.raises(Hold, match="image target"):
        replace(
            schedule,
            controls=replace(
                schedule.controls, registry=schedule.controls.registry.rsplit("/", 1)[0]
            ),
        )
    with pytest.raises(Hold, match="delegate"):
        replace(schedule, delegate_caps=())
    with pytest.raises(ValueError):
        replace(schedule, main_cap=0)
    controls = schedule.controls
    with pytest.raises(Hold):
        replace(schedule, controls=replace(controls, max_attempts=1))
    with pytest.raises(Hold):
        replace(schedule, controls=replace(controls, max_parallel_jobs=0))
    with pytest.raises(Hold):
        replace(schedule, controls=replace(controls, limits=controls.limits[1:]))
    *others, batch = schedule.tasks
    with pytest.raises(Hold):
        replace(schedule, tasks=(*others, replace(batch, max_seconds=299)))
    for invalid in (
        replace(batch.grant, maximum=Amount(0)),
        replace(batch.grant, max_attempts=2),
        replace(batch.grant, work=replace(batch.grant.work, batch=None)),
    ):
        with pytest.raises(Hold):
            replace(schedule, tasks=(*others, replace(batch, grant=invalid)))
