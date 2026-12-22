"""Store normalized biological scopes independently of source and assay metadata."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

import psycopg

from prima_cell_kg.schema import Database, upgrade, verify_ledger

type Missing = Literal["unknown", "unreported", "inapplicable", "withheld"]


def install_context(connection: Database) -> None:
    """Upgrade the working schema to context support before loading assertions."""
    with connection.transaction():
        if connection.execute("SHOW transaction_isolation").fetchone() != (
            "read committed",
        ):
            raise RuntimeError("Migrations require READ COMMITTED")
        # Decide whether to upgrade only after any competing migration commits.
        connection.execute("SELECT pg_catalog.pg_advisory_xact_lock(735856, 1)")
        try:
            revision = verify_ledger(connection)
        except RuntimeError:
            # Empty and baseline databases have no verified ledger yet.
            # upgrade independently rejects unknown or hidden histories.
            revision = None
        if revision is None or revision in {"w002_rights", "w003_identity"}:
            upgrade(connection, "working", "w004_context")


@dataclass(frozen=True)
class Component:
    """An exposure in canonical units, with onset relative to experiment start."""

    modality: str
    entity: str
    dose: Decimal | Missing = "unreported"
    unit: str | None = None
    onset_s: Decimal | Missing = "unreported"
    duration_s: Decimal | Missing = "unreported"
    step: int | Missing = "unreported"
    action: str | None = None
    action_state: Literal["reported"] | Missing = "unreported"


def _measurement(value: Decimal | int | Missing) -> tuple[str, Decimal | int | None]:
    return (value, None) if isinstance(value, str) else ("reported", value)


def store_context(
    connection: Database,
    stable_id: str,
    *,
    terms: Mapping[str, str] | None = None,
    missing: Mapping[str, Missing] | None = None,
    components: Sequence[Component] = (),
    sample_s: Decimal | Missing = "unreported",
    design: Literal["observational", "interventional"] | Missing = "unreported",
    state: Literal["specified", "independent"] | Missing = "specified",
) -> str:
    """Return the existing scope ID on replay, or name a new scope.

    Use the default deferred constraints for assembly. If validating a batch
    with SET CONSTRAINTS ALL IMMEDIATE, restore SET CONSTRAINTS ALL DEFERRED
    before storing another context in the same transaction.

    Interventions require resolved components. Keep unresolved interventions
    and reported doses without a supported conversion in staging. Never
    substitute a missing value or a placeholder for a known exposure.
    Use normalized terms only. Omitted dimensions mean unreported. Store source
    spellings against the returned scope via technical_context, reported_term
    and reported_component. Reusing an ID for different content is an error.
    """
    terms = terms or {}
    missing = missing or {}
    if terms.keys() & missing.keys():
        raise ValueError("a dimension cannot be both reported and missing")
    with connection.transaction():
        # Share the migration lock until this transaction finishes writing.
        if connection.execute("SHOW transaction_isolation").fetchone() != (
            "read committed",
        ):
            raise RuntimeError("Context writes require READ COMMITTED")
        connection.execute("SELECT pg_catalog.pg_advisory_xact_lock_shared(735856, 1)")
        if verify_ledger(connection) in {"w002_rights", "w003_identity"}:
            raise RuntimeError("Unsupported context revision")
        try:
            with connection.transaction():
                row = connection.execute(
                    """INSERT INTO kg.context (state, design, sample_state, sample_s)
                       VALUES (%s, %s, %s, %s) RETURNING id""",
                    (state, design, *_measurement(sample_s)),
                ).fetchone()
                assert row is not None
                context_id = row[0]
                for field, term in terms.items():
                    connection.execute(
                        "INSERT INTO kg.context_term VALUES (%s, %s, 'reported', %s)",
                        (context_id, field, term),
                    )
                for field, reason in missing.items():
                    if reason == "unreported":
                        connection.execute("SELECT %s::kg.dimension", (field,))
                    else:
                        connection.execute(
                            "INSERT INTO kg.context_term VALUES (%s, %s, %s, NULL)",
                            (context_id, field, reason),
                        )
                for item in components:
                    connection.execute(
                        """INSERT INTO kg.context_component
                           (context_id, modality, entity, action_state, action, dose_state, dose, unit,
                            onset_state, onset_s, duration_state, duration_s, order_state, step)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                        (
                            context_id,
                            item.modality,
                            item.entity,
                            item.action_state,
                            item.action,
                            *_measurement(item.dose),
                            item.unit,
                            *_measurement(item.onset_s),
                            *_measurement(item.duration_s),
                            *_measurement(item.step),
                        ),
                    )
                row = connection.execute(
                    "SELECT kg.context_digest(c) FROM kg.context c WHERE id = %s",
                    (context_id,),
                ).fetchone()
                assert row is not None
                digest = row[0]
                connection.execute(
                    "UPDATE kg.context SET stable_id = %s WHERE id = %s",
                    (stable_id, context_id),
                )
        except psycopg.errors.UniqueViolation as exc:
            if exc.diag.constraint_name not in (
                "context_stable_id_key",
                "context_digest_key",
            ):
                raise
            existing = connection.execute(
                """SELECT stable_id FROM kg.context WHERE digest = %s
                   AND NOT EXISTS (SELECT FROM kg.context
                                   WHERE stable_id = %s AND digest <> %s)""",
                (digest, stable_id, digest),
            ).fetchone()
            if existing is None:
                raise
            return str(existing[0])
    return stable_id
