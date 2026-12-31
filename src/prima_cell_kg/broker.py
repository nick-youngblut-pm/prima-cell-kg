"""Durable single-writer broker over the checkpoint journal.

The trusted process running this holds the broker's database session, the
private bucket and one submitter. That login can reserve but not settle.
Never expose any of them to the agent.
"""

from contextlib import suppress
from dataclasses import dataclass, replace
from hashlib import sha256
from time import sleep
from types import TracebackType
from typing import Protocol, Self
from uuid import uuid4

import psycopg

from prima_cell_kg.checkpoint import (
    Accounting,
    Attempt,
    Checkpoint,
    Hold,
    Inspector,
    Intent,
    Lease,
    Manifest,
    Notes,
    StateMachine,
    _require,
)
from prima_cell_kg.checkpoint_storage import Journal
from prima_cell_kg.unattended import Connection, server_time


class Fence(Protocol):
    """Exclusive section for one run, with protected time."""

    def __enter__(self) -> object: ...
    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None: ...
    def now(self) -> int: ...


@dataclass(frozen=True)
class LedgerFence:
    """Serialize acceptance with takeover on the broker's own ledger session.

    A paused holder keeps the lock, so nobody can take over while it submits.
    If its session drops, the next protected time read fails before submission.
    """

    db: Connection
    run_id: str
    database: str
    login: str

    @property
    def _key(self) -> int:
        name = b"checkpoint-broker\0" + self.run_id.encode()
        return int.from_bytes(sha256(name).digest()[:8], signed=True)

    def now(self) -> int:
        try:
            return server_time(self.db, database=self.database, accountant=self.login)
        except psycopg.Error:
            raise Hold("protected time unavailable") from None

    def __enter__(self) -> Self:
        # Another session's brief lease attempt must not fail the holder. A
        # submission in progress takes longer and reports busy.
        for _ in range(20):
            self.now()
            try:
                row = self.db.execute(
                    "SELECT pg_catalog.pg_try_advisory_lock(%s)", (self._key,)
                ).fetchone()
            except psycopg.Error:
                raise Hold("exclusive section unavailable") from None
            if row == (True,):
                return self
            sleep(0.25)
        raise Hold("busy")

    def __exit__(
        self,
        kind: type[BaseException] | None,
        error: BaseException | None,
        trace: TracebackType | None,
    ) -> None:
        # A lost session has already released the lock.
        with suppress(psycopg.Error):
            self.db.execute("SELECT pg_catalog.pg_advisory_unlock(%s)", (self._key,))


class Submitter(Inspector, Protocol):
    def submit(self, manifest: Manifest, intent: Intent, now: int, until: int) -> str:
        """Submit once and return the job ID. Raise Hold on any doubt.

        Give up before `until`. The caller has saved and reserved the attempt.
        """
        ...


class JournalStore(StateMachine):
    """`RestrictedStore` backed by one journal object with generation conditions."""

    def __init__(
        self,
        journal: Journal,
        writers: frozenset[str],
        fence: Fence,
        accounting: Accounting,
        backend: Submitter,
        max_ttl: int = 300,
    ) -> None:
        self._journal = journal
        self._writers = writers
        self._lock: Fence = fence
        self._accounting = accounting
        self._backend: Submitter = backend
        self._max_ttl = max_ttl

    def _expiry(self, holder: str, ttl: int) -> int:
        _require(holder in self._writers, "access denied")
        _require(
            type(ttl) is int and 0 < ttl <= self._max_ttl, "invalid lease duration"
        )
        return self._lock.now() + ttl

    def _commit(self, lease: Lease, manifest: Manifest, generation: int) -> Checkpoint:
        stored = self._journal.write(lease, manifest, if_generation_match=generation)
        return Checkpoint(stored.lease, stored.generation, stored.manifest)

    def create(self, notes: Notes, holder: str, ttl: int) -> Checkpoint:
        """Write the first checkpoint of an approved run. Fails if one exists."""
        with self._lock:
            run = self._journal.expected
            lease = Lease(run.run_id, holder, uuid4(), self._expiry(holder, ttl))
            return self._commit(lease, Manifest(run, notes), 0)

    def acquire(self, run_id: str, holder: str, ttl: int) -> Checkpoint:
        """Take a free or expired lease under a new fencing token."""
        with self._lock:
            _require(run_id == self._journal.expected.run_id, "access denied")
            expires_at = self._expiry(holder, ttl)
            stored = self._journal.read()
            _require(self._lock.now() >= stored.lease.expires_at, "busy")
            lease = Lease(run_id, holder, uuid4(), expires_at)
            return self._commit(lease, stored.manifest, stored.generation)

    def renew(self, current: Checkpoint, ttl: int) -> Checkpoint:
        """Extend an unexpired lease. An expired holder must acquire again."""
        with self._lock:
            self._guard(current)
            expires_at = self._expiry(current.lease.holder, ttl)
            lease = replace(current.lease, expires_at=expires_at)
            return self._commit(lease, current.manifest, current.generation)

    def release(self, current: Checkpoint) -> Checkpoint:
        """Expire the lease now, so that the next session need not wait."""
        with self._lock:
            lease = replace(current.lease, expires_at=self._guard(current))
            return self._commit(lease, current.manifest, current.generation)

    def read(self, lease: Lease) -> Checkpoint:
        with self._lock:
            stored = self._journal.read()
            current = Checkpoint(lease, stored.generation, stored.manifest)
            self._guard(current)
            return current

    def _guard(self, current: Checkpoint) -> int:
        stored = self._journal.read()
        now = self._lock.now()
        _require(
            current == Checkpoint(stored.lease, stored.generation, stored.manifest)
            and current.lease.holder in self._writers
            and now < current.lease.expires_at,
            "stale checkpoint",
        )
        return now

    def _write(self, current: Checkpoint, manifest: Manifest) -> Checkpoint:
        self._guard(current)
        return self._commit(current.lease, manifest, current.generation)

    def _submit(
        self, manifest: Manifest, attempt: Attempt, now: int, until: int
    ) -> str:
        return self._backend.submit(manifest, attempt.intent, now, until)
