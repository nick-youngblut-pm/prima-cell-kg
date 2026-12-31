"""Checks for one synthetic Batch probe. No client or dispatch path here.

Inputs are normalized, independently sourced records. These pure comparisons
cannot authenticate a record, enforce a lease or change an account balance.
"""

import json
import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from hashlib import sha256
from typing import Any, cast
from uuid import UUID

from prima_cell_kg.checkpoint import Amount, Attempt, BatchTarget, Hold, Intent, State
from prima_cell_kg.checkpoint import Observation as JobRecord
from prima_cell_kg.development import MAX_BILLING_TOLERANCE_USD_MICROS
from prima_cell_kg.images import ContainerImage

_CHECKPOINT = b"v1 10\n"
_RESULT = b"sum=55"
_NAME = r"[a-z][a-z0-9-]{0,61}[a-z0-9]"
_PROJECT = r"[a-z][a-z0-9-]{4,28}[a-z0-9]"


def _require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def _matches(pattern: str, value: object) -> bool:
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


@dataclass(frozen=True)
class Probe:
    """Trusted request template. The broker supplies a unique attempt later."""

    project: str
    region: str
    network: str
    subnetwork: str
    machine_type: str
    worker: str
    image: str
    recipe: str
    squashfs: str
    slurm_job_id: str
    maximum_usd_micros: int
    billing_tolerance_usd_micros: int

    @property
    def container(self) -> ContainerImage:
        return ContainerImage(self.image, self.recipe, self.squashfs)

    @property
    def request_digest(self) -> str:
        # Internal contract, not a provider payload. Run the image default
        # command against the verified second-phase input on a private volume.
        request = {
            **asdict(self),
            "schema": "batch-probe-v3",
            "platform": "linux/amd64",
            "command": "image-default",
            "mounts": [{"path": "/work", "private": True}],
            "checkpoint_path": "/work/checkpoint",
            "checkpoint_sha256": sha256(_CHECKPOINT).hexdigest(),
            "result_sha256": sha256(_RESULT).hexdigest(),
            "tasks": 1,
            "cpu_milli": 1000,
            "memory_mib": 512,
            "wall_seconds": 300,
            "retries": 0,
            "external_ip": False,
        }
        encoded = json.dumps(request, sort_keys=True, separators=(",", ":"))
        return sha256(encoded.encode()).hexdigest()


def plan_probe(
    development: Mapping[str, Any],
    *,
    owner_project: str,
    worker: str,
    approved_reference: str,
    conversion: ContainerImage,
    slurm_job_id: str,
    maximum_usd_micros: int,
) -> Probe:
    """Project a verified development plan and Conversion into a probe."""
    project = development["project"]
    region = development["region"]
    registry = development["registry"]
    gar = development.get("gar")
    network = development["network"]
    batch = development["batch"]
    accounts = development["service_accounts"]
    route = development["proposed_routes"]["batch"]
    _require(
        development["environment"] == "development"
        and _matches(_PROJECT, owner_project)
        and project == owner_project
        and _matches(_NAME, region)
        and _matches(rf"{region}-docker\.pkg\.dev/{project}/{_NAME}", registry)
        and _matches(rf"projects/{project}/global/networks/{_NAME}", network)
        and _matches(
            rf"projects/{project}/regions/{region}/subnetworks/{_NAME}",
            batch["subnetwork"],
        )
        and _matches(_NAME, batch["machine_type"]),
        "development target mismatch",
    )
    _require(
        _matches(rf"{_PROJECT}@{project}\.iam\.gserviceaccount\.com", worker)
        and worker == accounts.get("batch_pull"),
        "registry reader required as worker",
    )
    _require(
        _matches("[1-9][0-9]*", slurm_job_id)
        and isinstance(conversion, ContainerImage)
        and isinstance(gar, Mapping)
        and gar.get("format") == "DOCKER"
        and gar.get("private") is True
        and conversion.reference == approved_reference == gar.get("image")
        and approved_reference.startswith(f"{registry}/"),
        "conversion mismatch",
    )
    _require(
        route["unit"] == "usd_micros"
        and type(route["ceiling"]) is int
        and type(maximum_usd_micros) is int
        and 0 < maximum_usd_micros <= route["ceiling"],
        "invalid reservation bound",
    )
    # Only the owner pin supplies this value. It has no default.
    tolerance = batch.get("billing_tolerance_usd_micros")
    _require(
        type(tolerance) is int and 0 <= tolerance <= MAX_BILLING_TOLERANCE_USD_MICROS,
        "missing or invalid billing tolerance",
    )
    return Probe(
        project,
        region,
        network,
        batch["subnetwork"],
        batch["machine_type"],
        worker,
        conversion.reference,
        conversion.recipe,
        conversion.squashfs,
        slurm_job_id,
        maximum_usd_micros,
        tolerance,
    )


@dataclass(frozen=True)
class Job:
    resource: str
    attempt_id: UUID
    request_digest: str
    worker: str
    image: str


@dataclass(frozen=True)
class Recorded:
    """Projection of a persisted Attempt, its Intent, Work and BatchTarget."""

    project: str
    region: str
    attempt_id: UUID
    job_id: str | None
    request_digest: str
    route: str
    state: str
    output_digest: str | None
    container: ContainerImage

    def bind(self, probe: Probe) -> Job:
        """Match the broker's persisted Batch attempt before modeling submission."""
        _require(
            self.route == "batch"
            and (self.project, self.region) == (probe.project, probe.region)
            and isinstance(self.attempt_id, UUID)
            and self.attempt_id.version == 4
            and self.job_id == f"job-{self.attempt_id.hex}"
            and self.request_digest == probe.request_digest
            and self.container == probe.container
            and self.container.matches_target(self.project, self.region),
            "checkpoint mismatch",
        )
        return Job(
            f"projects/{self.project}/locations/{self.region}/jobs/{self.job_id}",
            self.attempt_id,
            self.request_digest,
            probe.worker,
            probe.image,
        )


@dataclass(frozen=True)
class Observation:
    job: Job
    state: str
    log_ref: str
    # Result of a successful task, independently read from restricted staging.
    staged: bytes | None = None


@dataclass(frozen=True)
class SlurmResult:
    job_id: str
    container: ContainerImage
    checkpoint: bytes
    result: bytes


@dataclass(frozen=True)
class Receipt:
    """Final usage priced independently and compared with final billing."""

    job: Job
    usage_usd_micros: int
    billed_usd_micros: int


@dataclass(frozen=True)
class Inspection:
    state: str
    output_digest: str | None
    charged_usd_micros: int
    outstanding: bool


def inspect(
    probe: Probe,
    recorded: Recorded,
    matches: tuple[Observation, ...],
    *,
    slurm: SlurmResult | None = None,
    receipt: Receipt | None = None,
) -> Inspection:
    """Inspect the complete union of attempt and ID matches. Never retry."""
    expected = recorded.bind(probe)
    _require(len(matches) == 1, "missing or ambiguous job")
    (observed,) = matches
    _require(
        observed.job == expected and bool(observed.log_ref.strip()),
        "job identity or log mismatch",
    )
    state = observed.state
    _require(state in ("pending", "running", "succeeded", "failed"), "unknown outcome")
    digest = None
    if slurm is not None:
        _require(
            slurm.job_id == probe.slurm_job_id
            and slurm.container == probe.container
            and slurm.checkpoint == _CHECKPOINT
            and slurm.result == _RESULT,
            "conflicting Slurm evidence",
        )
    if state == "succeeded":
        _require(
            slurm is not None and observed.staged == _RESULT,
            "missing or conflicting probe evidence",
        )
        digest = sha256(_RESULT).hexdigest()
    else:
        _require(observed.staged is None, "unexpected output")

    _require(
        (
            recorded.state in ("unknown", "pending", "running")
            and (recorded.state != "running" or state != "pending")
            and recorded.output_digest is None
        )
        or (recorded.state == state and recorded.output_digest == digest),
        "checkpoint history mismatch",
    )
    maximum = probe.maximum_usd_micros
    if receipt is None:
        return Inspection(state, digest, maximum, True)
    _require(
        state in ("succeeded", "failed")
        and receipt.job == expected
        and type(receipt.usage_usd_micros) is int
        and type(receipt.billed_usd_micros) is int
        and 0 <= receipt.usage_usd_micros <= maximum
        and 0 <= receipt.billed_usd_micros <= maximum
        and abs(receipt.billed_usd_micros - receipt.usage_usd_micros)
        <= probe.billing_tolerance_usd_micros,
        "accounting mismatch",
    )
    return Inspection(state, digest, receipt.billed_usd_micros, False)


def recorded(attempt: Attempt, container: ContainerImage) -> Recorded:
    """Project an existing attempt without inferring an ID from backend data."""
    work = attempt.intent.work
    if work.batch is None:
        raise ValueError("missing Batch target")
    return Recorded(
        work.batch.project,
        work.batch.region,
        attempt.intent.attempt_id,
        attempt.job_id,
        work.request_digest,
        work.route,
        attempt.state,
        attempt.output_digest,
        container,
    )


@dataclass(frozen=True)
class ProbeEvidence:
    """One trusted snapshot for the checkpoint inspector and protected accountant."""

    probe: Probe
    saved_container: ContainerImage
    max_seconds: int
    matches: tuple[Observation, ...] = ()
    slurm: SlurmResult | None = None
    nonexecution: Job | None = None
    verified_empty: Job | None = None

    def binding(self) -> tuple[BatchTarget, ContainerImage, str, Amount, int]:
        probe = self.probe
        if (
            probe.container != self.saved_container
            or type(self.max_seconds) is not int
            or self.max_seconds < 300
        ):
            raise Hold("invalid probe binding")
        return (
            BatchTarget(probe.project, probe.region),
            probe.container,
            probe.request_digest,
            Amount(probe.maximum_usd_micros),
            self.max_seconds,
        )

    def __call__(self, attempt: Attempt) -> tuple[str, str | None]:
        _require(self.verified_empty is None, "no verified execution or cancellation")
        saved = recorded(attempt, self.saved_container)
        if attempt.state == "cancelled":
            expected = saved.bind(self.probe)
            _require(
                not self.matches and self.nonexecution == expected,
                "unverified Batch cancellation",
            )
            return "cancelled", None
        _require(
            self.nonexecution is None, "execution conflicts with nonexecution evidence"
        )
        result = inspect(self.probe, saved, self.matches, slurm=self.slurm)
        return result.state, result.output_digest

    def lookup(self, intent: Intent, job_id: str | None) -> tuple[JobRecord, ...]:
        """Validate one Batch record. The checkpoint checks prior state separately."""
        try:
            if job_id is None:
                raise ValueError("missing intended ID")
            saved = recorded(Attempt(intent, job_id), self.saved_container)
            expected = saved.bind(self.probe)
            if not self.matches:
                if self.verified_empty is not None:
                    _require(
                        self.verified_empty == expected and self.nonexecution is None,
                        "unverified search",
                    )
                    return ()
                _require(self.nonexecution == expected, "missing job")
                # Only a broker with independent accounting can accept this.
                return (JobRecord(intent, job_id, "cancelled"),)
            _require(len(self.matches) == 1, "ambiguous job")
            (observed,) = self.matches
            # A different image, worker or request cannot erase an authenticated
            # execution. Require both identifiers here and the full job in inspect.
            _require(
                observed.job.resource == expected.resource
                and observed.job.attempt_id == expected.attempt_id,
                "job identity mismatch",
            )
            _require(
                observed.state in ("pending", "running", "succeeded", "failed"),
                "unknown outcome",
            )
            # Return the matched transition even on missing logs, invalid
            # output or conflicting records. The checkpoint saves scheduler
            # history before requiring complete evidence for acceptance.
            try:
                self(Attempt(intent, job_id))
                complete = True
            except ValueError:
                complete = False
            digest = (
                sha256(_RESULT).hexdigest() if observed.state == "succeeded" else None
            )
            return (
                JobRecord(
                    intent,
                    job_id,
                    cast(State, observed.state),
                    digest,
                    observed.staged,
                    complete,
                ),
            )
        except ValueError:
            raise Hold("unverified Batch record") from None
