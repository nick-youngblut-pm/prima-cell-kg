"""Offline, same-run validation of synthetic adapters. Never execute submitted code."""

import json
import re
from dataclasses import asdict, dataclass, field
from hashlib import sha256
from typing import Literal

from prima_cell_kg.checkpoint import Hold, Manifest, Notes, Run
from prima_cell_kg.evidence_review import (
    Access,
    Agent,
    Batch,
    Database,
    Readers,
    Review,
    Sample,
    _check_ledger,
    _require_correction,
    check_access,
    record_review,
    verify_review,
)
from prima_cell_kg.images import ContainerImage
from prima_cell_kg.schema import verify_revision


def _encode(*values: object) -> bytes:
    return json.dumps(values, sort_keys=True, separators=(",", ":")).encode()


def _digest(*values: object) -> str:
    return sha256(_encode(*values)).hexdigest()


def _require_hashes(*values: str) -> None:
    if any(type(s) is not str or not re.fullmatch("[0-9a-f]{64}", s) for s in values):
        raise ValueError("Expected lowercase SHA-256")


@dataclass(frozen=True)
class Adapter:
    """Trusted reconstruction from the current run, executable and test fixture."""

    run: Run
    source: bytes = field(repr=False)
    dependencies: tuple[str, ...]
    rules_sha256: str
    known_input: bytes = field(repr=False)
    expected_output: bytes = field(repr=False)

    def __post_init__(self) -> None:
        run = self.run
        if (
            type(run) is not Run
            or type(run.input_digests) is not tuple
            or not run.input_digests
            or any(
                type(s) is not str or not s.strip() or "\0" in s
                for s in (run.run_id, run.scope_id, run.objective, run.revision)
            )
        ):
            raise ValueError("Incomplete run")
        _require_hashes(
            run.policy_version, run.image_digest, self.rules_sha256, *run.input_digests
        )
        if run.container is not None:
            run.require_container()
        if any(
            type(b) is not bytes or not b.strip()
            for b in (self.source, self.known_input, self.expected_output)
        ):
            raise ValueError("Source and known-answer fixture required")
        pins = self.dependencies
        if type(pins) is not tuple or not pins:
            raise ValueError("Dependency pins required")
        names = []
        for pin in pins:
            if type(pin) is not str or not re.fullmatch(
                r"[a-z0-9]+(?:-[a-z0-9]+)*==(?:[1-9][0-9]*!)?[0-9]+(?:\.[0-9]+)*"
                r"(?:(?:a|b|rc)[0-9]+)?(?:\.post[0-9]+)?(?:\.dev[0-9]+)?"
                r"(?:\+[a-z0-9]+(?:\.[a-z0-9]+)*)?",
                pin,
            ):
                raise ValueError("Expected canonical package and exact release")
            names.append(pin.split("==")[0])
        if names != sorted(set(names)):
            raise ValueError("Expected one pin per package, in name order")

    @property
    def rules_scope(self) -> str:
        # One immutable policy slot per run, independent of the proposed rules.
        return _digest("adapter-rules-scope-v1", self.run.run_id)

    @property
    def rules_policy(self) -> str:
        return _digest(
            "adapter-rules-v1",
            asdict(self.run),
            self.rules_sha256,
        )

    @property
    def source_sha256(self) -> str:
        return sha256(self.source).hexdigest()

    @property
    def executable_digest(self) -> str:
        # A different fixture cannot sidestep a rejection of the same executable.
        return _digest(
            "adapter-code-v1",
            self.source_sha256,
            self.dependencies,
            self.run.image_digest,
            asdict(self.run.container) if self.run.container else None,
        )

    def identity(self) -> dict[str, object]:
        return {
            "run": asdict(self.run),
            "source_sha256": self.source_sha256,
            "dependencies": self.dependencies,
            "rules_sha256": self.rules_sha256,
            "known_input_hex": self.known_input.hex(),
            "expected_output_hex": self.expected_output.hex(),
        }

    @property
    def digest(self) -> str:
        """Use this full identity as Batch.adapter_sha256, including for retries."""
        return _digest("adapter-v1", self.identity())


@dataclass(frozen=True)
class KnownAnswer:
    """Observation from an independent test of the pinned implementation."""

    adapter_sha256: str
    observed_output: bytes = field(repr=False)

    def __post_init__(self) -> None:
        _require_hashes(self.adapter_sha256)
        if type(self.observed_output) is not bytes:
            raise ValueError("Test observation required")


@dataclass(frozen=True)
class CodeReview:
    """Reviewer attestation. Retain encode() by digest in restricted storage."""

    adapter: Adapter
    access: Access
    result: KnownAnswer
    decision: Literal["accept", "reject"]
    reason: str

    def __post_init__(self) -> None:
        if (
            type(self.adapter) is not Adapter
            or type(self.access) is not Access
            or type(self.result) is not KnownAnswer
            or self.access.scope_id != self.adapter.run.scope_id
            or self.access.policy_version != self.adapter.run.policy_version
            or self.result.adapter_sha256 != self.adapter.digest
        ):
            raise ValueError("Code review or test does not match run")
        if (
            type(self.decision) is not str
            or self.decision not in ("accept", "reject")
            or type(self.reason) is not str
            or not self.reason.strip()
        ):
            raise ValueError("Code verdict and rationale required")

    @property
    def subject(self) -> str:
        return self.adapter.executable_digest

    def encode(self) -> bytes:
        return _encode(
            "adapter-review-v1",
            {
                "subject": self.subject,
                "access": asdict(self.access),
                "adapter": self.adapter.identity(),
                "source_hex": self.adapter.source.hex(),
                "tested_adapter_sha256": self.result.adapter_sha256,
                "observed_output_hex": self.result.observed_output.hex(),
                "decision": self.decision,
                "reason": self.reason,
                "verdict": self.verdict,
            },
        )

    @classmethod
    def decode(cls, data: bytes, expected_digest: str) -> "CodeReview":
        """Reconstruct a retained record, checking its digest and canonical form."""
        if sha256(data).hexdigest() != expected_digest:
            raise ValueError("Wrong code review digest")
        try:
            _, body = json.loads(data)
            access = body["access"]
            for role in ("producer", "reviewer"):
                access[role] = Agent(**access[role])
            identity = body["adapter"]
            run = identity["run"]
            run["input_digests"] = tuple(run["input_digests"])
            if run["container"] is not None:
                run["container"] = ContainerImage(**run["container"])
            adapter = Adapter(
                Run(**run),
                bytes.fromhex(body["source_hex"]),
                tuple(identity["dependencies"]),
                identity["rules_sha256"],
                bytes.fromhex(identity["known_input_hex"]),
                bytes.fromhex(identity["expected_output_hex"]),
            )
            result = KnownAnswer(
                body["tested_adapter_sha256"],
                bytes.fromhex(body["observed_output_hex"]),
            )
            record = cls(
                adapter, Access(**access), result, body["decision"], body["reason"]
            )
        except (TypeError, KeyError, ValueError, Hold) as error:
            raise ValueError("Invalid code review record") from error
        if data != record.encode():
            raise ValueError("Noncanonical or unsupported code review record")
        return record

    @property
    def digest(self) -> str:
        return sha256(self.encode()).hexdigest()

    @property
    def verdict(self) -> str:
        if self.result.observed_output != self.adapter.expected_output:
            return "reject"
        return self.decision


def _check_binding(batch: Batch, code: CodeReview) -> None:
    if (
        type(batch) is not Batch
        or type(code) is not CodeReview
        or batch.access != code.access
        or batch.adapter_sha256 != code.adapter.digest
        or batch.source.file_sha256 not in code.adapter.run.input_digests
    ):
        raise ValueError("Batch does not match reviewed adapter or run")


def _check_rules(reader: Database, adapter: Adapter) -> None:
    # Separate, approver-only scope with no spending routes. Never allow
    # retroactive approval of the rules after review has begun.
    approved = reader.execute(
        """
        SELECT 1 FROM authority.scope s
        JOIN authority.principal p ON p.login = s.approver
        JOIN pg_catalog.pg_roles r ON r.oid = p.role_id AND r.rolname = p.login
        WHERE s.scope_id = %s AND s.policy_version = %s
          AND p.enabled AND p.duty = 'approver' AND r.rolcanlogin
          AND NOT s.held AND s.expires_at > clock_timestamp()
          AND NOT pg_catalog.row_security_active('authority.verdict'::text)
          AND NOT pg_catalog.row_security_active('authority.route'::text)
          AND NOT EXISTS (SELECT FROM authority.route b WHERE b.scope_id = s.scope_id)
          AND NOT EXISTS (
              SELECT FROM authority.verdict v
              WHERE v.scope_id = %s AND v.recorded_at < s.approved_at
          )
        """,
        (adapter.rules_scope, adapter.rules_policy, adapter.run.scope_id),
    ).fetchone()
    if not approved:
        raise PermissionError("Missing or inactive approval for admission rules")


def _check_corrections(
    batch: Batch,
    current: Adapter,
    previous: tuple[Review, ...],
    previous_adapters: tuple[Adapter, ...],
) -> None:
    """An adapter rejection requires a different executable on every retry."""
    if (
        type(previous) is not tuple
        or type(previous_adapters) is not tuple
        or any(
            type(review) is not Review or review.batch.access != batch.access
            for review in previous
        )
        or len(previous) != len(previous_adapters)
        or tuple(review.digest for review in previous) != batch.previous_records
    ):
        raise ValueError("Incomplete adapter history")
    rejected = set()
    for review, adapter in zip(previous, previous_adapters, strict=True):
        if (
            type(adapter) is not Adapter
            or adapter.run != current.run
            or adapter.rules_sha256 != current.rules_sha256
            or adapter.digest != review.batch.adapter_sha256
        ):
            raise ValueError("Mismatched adapter history")
        if adapter.executable_digest in rejected:
            raise ValueError("Uncorrected adapter in retry history")
        if _adapter_problem(review):
            rejected.add(adapter.executable_digest)
    if current.executable_digest in rejected:
        raise ValueError("Uncorrected adapter implementation")


def _check_recorded_evidence(
    reader: Database,
    batch: Batch,
    previous: tuple[Review, ...],
    recorded: Review | None,
) -> None:
    """Use the same full-scope and chronology checks as evidence verification."""
    if recorded is not None:
        if type(recorded) is not Review or recorded.batch.digest != batch.digest:
            raise ValueError("Wrong recorded evidence")
        _check_ledger(reader, recorded, previous, writing=False)
    elif previous:
        _check_ledger(reader, previous[-1], previous[:-1], writing=False)
        for prior in previous:
            _require_correction(prior, batch)
    elif reader.execute(
        "SELECT 1 FROM authority.verdict WHERE scope_id = %s",
        (batch.access.scope_id,),
    ).fetchone():
        raise PermissionError("Omitted evidence history")


def _check_code_verdict(
    reader: Database, code: CodeReview, manifest: Manifest | None = None
) -> None:
    producer, reviewer = code.access.producer, code.access.reviewer
    actual = reader.execute(
        """
        SELECT subject, kind, decision, record_digest,
               producer, producer_model, producer_version,
               reviewer, reviewer_model, reviewer_version,
               recorded_at >= r.approved_at
        FROM authority.verdict v
        JOIN authority.route r ON r.scope_id = %s AND r.route = 'model'
        WHERE v.scope_id = %s
          AND NOT pg_catalog.row_security_active('authority.verdict'::text)
        """,
        (code.access.scope_id, code.adapter.rules_scope),
    ).fetchall()
    if manifest is not None and any(
        entry[3] not in manifest.notes.reviews for entry in actual
    ):
        raise PermissionError("Missing or conflicting code review history")
    current = [entry for entry in actual if entry[0] == code.subject]
    required = (
        code.subject,
        "individual",
        "accept",
        code.digest,
        producer.login,
        producer.model,
        producer.version,
        reviewer.login,
        reviewer.model,
        reviewer.version,
        True,
    )
    if code.verdict != "accept" or current != [required]:
        raise PermissionError("Missing, failed or conflicting code verification")


def _has_verdict(reader: Database, adapter: Adapter) -> bool:
    return (
        reader.execute(
            "SELECT 1 FROM authority.verdict WHERE scope_id = %s AND subject = %s",
            (adapter.rules_scope, adapter.executable_digest),
        ).fetchone()
        is not None
    )


def _adapter_problem(review: Review) -> bool:
    return any(p.component == "adapter" for p in review.inspection.problems)


def record_adapter_evidence(
    connection: Database,
    readers: Readers,
    adapter: Adapter,
    evidence: Review,
    *,
    code: CodeReview | None = None,
    previous: tuple[Review, ...] = (),
    previous_adapters: tuple[Adapter, ...] = (),
) -> None:
    """Preflight implementation corrections before any permanent evidence write."""
    batch = evidence.batch
    if (
        batch.access.scope_id != adapter.run.scope_id
        or batch.access.policy_version != adapter.run.policy_version
        or batch.adapter_sha256 != adapter.digest
        or batch.source.file_sha256 not in adapter.run.input_digests
    ):
        raise ValueError("Evidence does not match adapter or run")
    _check_corrections(batch, adapter, previous, previous_adapters)
    verify_revision(readers.protected, "protected")
    _check_rules(readers.protected, adapter)
    if code is not None:
        _check_binding(batch, code)
        _check_code_verdict(readers.protected, code)
    elif _has_verdict(readers.protected, adapter) or any(
        _adapter_problem(prior) for prior in previous
    ):
        raise PermissionError("Accepted code record required before evidence")
    record_review(connection, readers, evidence, previous=previous)


def record_code_review(
    connection: Database,
    readers: Readers,
    batch: Batch,
    code: CodeReview,
    *,
    previous: tuple[Review, ...] = (),
    previous_adapters: tuple[Adapter, ...] = (),
    recorded_evidence: Review | None = None,
) -> None:
    """Record the retained verdict using the authenticated reviewer connection."""
    _check_binding(batch, code)
    _check_corrections(batch, code.adapter, previous, previous_adapters)
    with connection.transaction():
        if connection.execute("SELECT session_user::text").fetchone() != (
            code.access.reviewer.login,
        ):
            raise PermissionError("Wrong reviewer login")
        verify_revision(connection, "protected")
        check_access(readers, batch, previous=previous)
        _check_rules(readers.protected, code.adapter)
        _check_recorded_evidence(readers.protected, batch, previous, recorded_evidence)
        if (
            recorded_evidence is not None
            and _adapter_problem(recorded_evidence)
            and code.verdict == "accept"
        ):
            raise PermissionError("Evidence rejected this adapter")
        if _has_verdict(readers.protected, code.adapter):
            raise PermissionError(
                "Code verdict already final for this executable and run"
            )
        connection.execute(
            "SELECT authority.record_verdict(%s, %s, 'individual', %s, %s, %s)",
            (
                code.adapter.rules_scope,
                code.subject,
                code.access.producer.login,
                code.verdict,
                code.digest,
            ),
        )


def verify_adapter(
    readers: Readers,
    manifest: Manifest,
    expected: Adapter,
    batch: Batch,
    code: CodeReview,
    evidence: Review,
    *,
    previous: tuple[Review, ...] = (),
    previous_adapters: tuple[Adapter, ...] = (),
) -> Sample:
    """Recheck trusted current inputs and both reviews inside admission."""
    if (
        type(manifest) is not Manifest
        or type(manifest.notes) is not Notes
        or type(manifest.notes.reviews) is not tuple
        or type(expected) is not Adapter
        or type(code) is not CodeReview
        or type(evidence) is not Review
        or manifest.run != expected.run
        or expected != code.adapter
        or code.digest not in manifest.notes.reviews
        or evidence.digest not in manifest.notes.reviews
        or type(previous) is not tuple
        or any(
            type(prior) is not Review or prior.digest not in manifest.notes.reviews
            for prior in previous
        )
    ):
        raise ValueError("Stale adapter or missing run record")
    _check_binding(batch, code)
    _check_corrections(batch, expected, previous, previous_adapters)
    sample = verify_review(readers, batch, evidence, previous=previous)
    _check_rules(readers.protected, expected)
    _check_code_verdict(readers.protected, code, manifest)
    return sample
