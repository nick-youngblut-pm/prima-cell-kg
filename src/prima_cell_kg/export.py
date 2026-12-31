"""Private offline default releases for small synthetic graphs.

The caller supplies a trusted, exclusive staging root, an empty closed database
and (for restoration) the independently pinned snapshot manifest digest.
No catalog changes, grants, live data access or publication authority.
"""

import json
import os
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Any

import pyarrow as pa
from psycopg import sql
from psycopg.pq import TransactionStatus
from pyarrow import parquet

from prima_cell_kg._projection import INTEGERS, LISTS, TABLES, Table
from prima_cell_kg.consensus import SCORING_VERSION, verify_consensus
from prima_cell_kg.operations import Stage, measured, observe
from prima_cell_kg.schema import Database, upgrade, verify_revision
from prima_cell_kg.snapshot import (
    default_policy,
    load_snapshot,
    require_membership,
    verify_lineage,
)

SERVING = "s002_report_coverage"
WORKING = "w011_report_coverage"
_PRIOR = ("w009_consensus", "w010_admission_lock")
# Tables and working revisions of each sealed serving revision. New exports use
# SERVING. Earlier artifacts restore at their own revision without the later tables.
FORMATS = {
    "s001_projection": (TABLES[:-1], _PRIOR),
    SERVING: (TABLES, (*_PRIOR, WORKING)),
}
VOCABULARY = "w003_identity+w004_context"
FORMAT = "default-parquet-v1"

type Rows = dict[str, list[tuple[object, ...]]]


@dataclass(frozen=True)
class VerifiedRelease:
    directory: Path
    release_id: str
    snapshot_id: str
    manifest_sha256: str
    logical_sha256: str
    membership_sha256: str
    consensus_sha256: str
    policy_sha256: str
    scoring_version: str
    serving_revision: str
    audience: str
    purpose: str
    answers_sha256: str


def _canonical(value: object) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


def _digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def _schema(table: Table) -> pa.Schema:
    fields = []
    for name in table.columns.split():
        if name in INTEGERS:
            kind = pa.int64()
        elif name in ("is_symmetric", "confounded"):
            kind = pa.bool_()
        elif name in LISTS:
            kind = pa.list_(pa.field("element", pa.string()))
        else:
            kind = pa.string()
        fields.append(pa.field(name, kind))
    return pa.schema(fields)


def _schema_digest(tables: tuple[Table, ...]) -> str:
    return _digest(
        _canonical(
            {t.name: [(f.name, str(f.type)) for f in _schema(t)] for t in tables}
        )
    )


def _file(table: Table) -> str:
    return table.name + ".parquet"


def _write(path: Path, data: bytes) -> None:
    with path.open("xb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _sync_directory(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _checked(path: Path, expected: str) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Missing or indirect release file")
    data = path.read_bytes()
    if _digest(data) != expected:
        raise ValueError("Release checksum mismatch")
    return data


def _working(db: Database, snapshot_id: str, serving: str = SERVING) -> Rows:
    verify_revision(db, "working", WORKING)
    snapshot = load_snapshot(db, snapshot_id)
    pins, reporting = verify_lineage(db, snapshot_id)
    verify_consensus(db, snapshot_id)
    rows: Rows = {}
    for table in FORMATS[serving][0]:
        params = [snapshot_id]
        if table.name == "snapshot":
            params.extend(
                (serving, VOCABULARY, default_policy(snapshot.audience).decode())
            )
        rows[table.name] = sorted(
            db.execute(table.query, params).fetchall(), key=_canonical
        )
    require_membership(
        db, snapshot_id, (str(r[0]) for r in rows["evidence"]), exact=True
    )
    if set(rows["origin"]) != pins or set(rows["reporting"]) != reporting:
        raise ValueError("Origin or reporting pins differ")
    return rows


def _format(header: dict[str, Any]) -> tuple[tuple[Table, ...], tuple[str, ...]]:
    known = FORMATS.get(str(header.get("serving_revision")))
    if known is None:
        raise ValueError("Unsupported serving revision")
    return known


def _summary(rows: Rows, answers: str) -> dict[str, Any]:
    if len(rows["snapshot"]) != 1:
        raise ValueError("Expected one private default snapshot")
    header = dict(zip(TABLES[0].columns.split(), rows["snapshot"][0], strict=True))
    policy = default_policy(str(header["audience"]))
    tables, compatible = _format(header)
    if (
        header["working_revision"] not in compatible
        or rows.keys() != {t.name for t in tables}
        or header["vocabulary_version"] != VOCABULARY
        or header["scoring_version"] != SCORING_VERSION
        or header["policy"] != policy.decode()
        or header["policy_sha256"] != _digest(policy)
    ):
        raise ValueError("Incompatible projection metadata")
    ids = sorted(str(row[0]) for row in rows["membership"])
    if (
        header["member_count"] != len(ids)
        or header["origin_count"] != len(rows["origin"])
        or header["reporting_count"] != len(rows["reporting"])
        or header["membership_sha256"] != _digest("".join(ids).encode())
        or ids != sorted(str(r[0]) for r in rows["evidence"])
        or set(ids) != {r[3] for r in rows["consensus_input"]}
    ):
        raise ValueError("Inconsistent membership or coverage")
    return {
        **header,
        "policy": json.loads(policy),
        "format": FORMAT,
        "answers_sha256": answers,
        "schema_sha256": _schema_digest(tables),
        "logical_sha256": _digest(_canonical(rows)),
        "consensus_sha256": _digest(
            _canonical([rows["consensus"], rows["consensus_input"]])
        ),
    }


def _stage(directory: Path, rows: Rows, answers: str) -> bytes:
    summary = _summary(rows, answers)
    directory.mkdir(mode=0o700)
    _sync_directory(directory.parent)
    files = []
    for table in _format(summary)[0]:
        columns = table.columns.split()
        records = [dict(zip(columns, row, strict=True)) for row in rows[table.name]]
        batch = pa.Table.from_pylist(records, schema=_schema(table))
        sink = pa.BufferOutputStream()
        parquet.write_table(batch, sink, compression="zstd")  # type: ignore[no-untyped-call]
        data = sink.getvalue().to_pybytes()
        _write(directory / _file(table), data)
        files.append(
            {
                "path": _file(table),
                "size": len(data),
                "sha256": _digest(data),
                "rows": len(records),
            }
        )
    # Separate content-addressed parent avoids a circular manifest digest.
    parent = _canonical({"release_id": summary["release_id"], "files": files})
    _write(directory / "release.json", parent)
    _sync_directory(directory)
    return _canonical(
        {**summary, "parent": "release.json", "parent_sha256": _digest(parent)}
    )


def _decode(directory: Path, manifest: bytes) -> tuple[Rows, VerifiedRelease]:
    info = json.loads(manifest)
    if not isinstance(info, dict) or info.get("format") != FORMAT:
        raise ValueError("Unsupported Parquet format")
    tables = _format(info)[0]
    if info.get("schema_sha256") != _schema_digest(tables):
        raise ValueError("Unsupported Parquet schema")
    parent = _checked(directory / "release.json", info.get("parent_sha256", ""))
    inventory = json.loads(parent)
    files = inventory.get("files") if isinstance(inventory, dict) else None
    if not isinstance(files, list) or len(files) != len(tables):
        raise ValueError("Incomplete file inventory")
    rows: Rows = {}
    for table, entry in zip(tables, files, strict=True):
        # Paths are always local constants. Decode the same bytes we verified.
        if not isinstance(entry, dict):
            raise TypeError("Invalid file entry")
        data = _checked(directory / _file(table), entry.get("sha256", ""))
        reader = parquet.ParquetFile(pa.BufferReader(data))  # type: ignore[no-untyped-call]
        if not reader.schema_arrow.equals(_schema(table), check_metadata=True):
            raise ValueError("Incompatible Parquet columns")
        records = [
            tuple(record[column] for column in table.columns.split())
            for batch in reader.iter_batches(use_threads=False)  # type: ignore[no-untyped-call]
            for record in batch.to_pylist()
        ]
        if _canonical(entry) != _canonical(
            {
                "path": _file(table),
                "size": len(data),
                "sha256": _digest(data),
                "rows": len(records),
            }
        ):
            raise ValueError("Invalid file path, size or row count")
        rows[table.name] = records

    summary = _summary(rows, info.get("answers_sha256", ""))
    if parent != _canonical({"release_id": summary["release_id"], "files": files}) or (
        manifest
        != _canonical(
            {**summary, "parent": "release.json", "parent_sha256": _digest(parent)}
        )
    ):
        raise ValueError("Manifest differs from decoded content")
    return rows, VerifiedRelease(
        directory,
        summary["release_id"],
        summary["snapshot_id"],
        _digest(manifest),
        summary["logical_sha256"],
        summary["membership_sha256"],
        summary["consensus_sha256"],
        summary["policy_sha256"],
        summary["scoring_version"],
        summary["serving_revision"],
        summary["audience"],
        summary["purpose"],
        summary["answers_sha256"],
    )


def _answers(db: Database, snapshot_id: str, *, working: bool) -> str:
    """Compare representative sorted queries independently of the table digests."""
    relationships = db.execute(
        """SELECT c.assertion_id, c.scope_id, c.scope_state, c.captures_opposition,
                  c.captures_qualified_null, c.support, c.opposition, c.qualified_null,
                  c.voting, c.support_fraction::text, c.replication,
                  x.stable_id, x.kind, x.taxon, y.stable_id, y.kind, y.taxon
           FROM kg.consensus_fraction c
           JOIN kg.assertion a ON a.stable_id = c.assertion_id
           JOIN kg.entity x ON x.id = a.source_id
           JOIN kg.entity y ON y.id = a.target_id
           WHERE c.snapshot_id = %s ORDER BY c.assertion_id COLLATE "C" """
        if working
        else """SELECT assertion_id, scope_id, scope_state, captures_opposition,
                  captures_qualified_null, support, opposition, qualified_null,
                  voting, support_fraction::text, replication,
                  source_id, source_kind, source_taxon, target_id, target_kind, target_taxon
           FROM serving.relationship WHERE snapshot_id = %s
           ORDER BY assertion_id COLLATE "C" """,
        (snapshot_id,),
    ).fetchall()
    evidence = db.execute(
        """SELECT i.assertion_id, i.evidence_id, i.stance, i.outcome, e.reporting_id, e.locator
           FROM kg.consensus_input i JOIN kg.evidence e ON e.stable_id = i.evidence_id
           WHERE i.snapshot_id = %s
           ORDER BY i.assertion_id COLLATE "C", i.evidence_id COLLATE "C" """
        if working
        else """SELECT claim_id, evidence_id, relative_stance, outcome, reporting_id, locator
           FROM serving.evidence WHERE snapshot_id = %s
           ORDER BY claim_id COLLATE "C", evidence_id COLLATE "C" """,
        (snapshot_id,),
    ).fetchall()
    publications = db.execute(
        """SELECT e.stable_id, p.identifier FROM kg.snapshot_publication s
           JOIN kg.experiment e ON e.id = s.experiment_id
           JOIN kg.publication p ON p.id = s.publication_id
           WHERE s.snapshot_id = %s"""
        if working
        else """SELECT DISTINCT experiment_id, unnest(publications)
                FROM serving.lineage""",
        (snapshot_id,) if working else (),
    ).fetchall()
    return _digest(
        _canonical([relationships, evidence, sorted(publications, key=_canonical)])
    )


def _check_target(db: Database, administrator: str | None = None) -> None:
    db.execute("SELECT pg_catalog.pg_advisory_xact_lock(735856, 1)")
    if (
        db.execute(
            """
        SELECT FROM pg_database d,
            aclexplode(coalesce(d.datacl, acldefault('d', d.datdba))) acl
        WHERE d.datname = current_database() AND acl.privilege_type = 'CONNECT'
            AND acl.grantee <> d.datdba
            AND NOT EXISTS (
                SELECT FROM pg_roles WHERE oid = acl.grantee AND
                  (rolname = current_user OR (rolname = session_user AND rolname = %s AND NOT acl.is_grantable))
            )
        UNION ALL
        SELECT FROM pg_stat_activity WHERE datname = current_database()
            AND pid <> pg_backend_pid()
            AND (backend_type = 'client backend' OR (backend_type IS NULL AND usesysid IS NOT NULL))
        UNION ALL
        SELECT FROM pg_namespace n WHERE nspname !~ '^pg_' AND nspname <> 'information_schema'
            AND (nspname <> 'public' OR EXISTS (SELECT FROM pg_class WHERE relnamespace = n.oid)
                 OR EXISTS (SELECT FROM pg_proc WHERE pronamespace = n.oid)
                 OR EXISTS (SELECT FROM pg_type WHERE typnamespace = n.oid))
    """,
            (administrator,),
        ).fetchone()
        is not None
    ):
        raise RuntimeError("Serving requires an empty, closed database")


def _check_contexts(db: Database) -> None:
    # Match the working scope-v1 encoding independently of local row keys.
    if (
        db.execute("""
        SELECT FROM projection.context c
        WHERE c.context_sha256 <> encode(sha256(convert_to(jsonb_build_array(
            'scope-v1', c.state, c.design, c.sample_state, trim_scale(c.sample_s::numeric),
            (SELECT jsonb_agg(jsonb_build_array(dimension, state, normalized)
                              ORDER BY dimension COLLATE "C")
             FROM projection.term WHERE scope_id = c.scope_id),
            (SELECT jsonb_agg(item ORDER BY item::text COLLATE "C")
             FROM (
                SELECT jsonb_build_array(modality, entity, action_state, action,
                    dose_state, trim_scale(dose::numeric), unit, onset_state,
                    trim_scale(onset_s::numeric), duration_state, trim_scale(duration_s::numeric),
                    order_state, step) AS item
                FROM projection.component WHERE scope_id = c.scope_id
             ) AS components)
        )::text, 'UTF8')), 'hex')
    """).fetchone()
        is not None
    ):
        raise ValueError("Restored context digest mismatch")


def _check_closure(db: Database) -> None:
    _check_contexts(db)
    if (
        db.execute("""
        WITH RECURSIVE reach(child_id, parent_id) AS (
            SELECT child_id, parent_id FROM projection.dependency
            UNION
            SELECT r.child_id, d.parent_id FROM reach r
            JOIN projection.dependency d ON d.child_id = r.parent_id
        ), roots AS (
            SELECT evidence_id, artifact_id, false AS reporter FROM projection.evidence
            UNION ALL
            SELECT evidence_id, reporting_id, true FROM projection.evidence
        ), expected AS (
            SELECT * FROM roots
            UNION
            SELECT e.evidence_id, r.parent_id, e.reporter FROM roots e
            JOIN reach r ON r.child_id = e.artifact_id
        ), actual AS (
            SELECT evidence_id, artifact_id, false AS reporter FROM projection.origin
            UNION ALL
            SELECT evidence_id, artifact_id, true FROM projection.reporting
        )
        SELECT FROM reach WHERE child_id = parent_id
        UNION ALL
        SELECT FROM expected e FULL JOIN actual o USING (evidence_id, artifact_id, reporter)
        WHERE e.evidence_id IS NULL OR o.evidence_id IS NULL
        UNION ALL
        SELECT FROM projection.evidence e
        WHERE e.independence = 'publication_only' AND (
            NOT EXISTS (SELECT FROM projection.experiment x WHERE e.publication = ANY(x.publications))
            OR EXISTS (
                SELECT FROM projection.experiment x WHERE e.publication = ANY(x.publications)
                AND NOT EXISTS (SELECT FROM serving.lineage l
                    WHERE l.evidence_id = e.evidence_id AND l.experiment_id = x.experiment_id)
            )
        )
        UNION ALL
        SELECT FROM projection.evidence e
        CROSS JOIN LATERAL (
            SELECT array_agg(DISTINCT experiment_id COLLATE "C" ORDER BY experiment_id COLLATE "C")
                AS ids
            FROM serving.lineage WHERE evidence_id = e.evidence_id AND selected_experiment
        ) chosen
        WHERE e.independence = 'traceable' AND e.experiment_ids IS DISTINCT FROM chosen.ids
        UNION ALL
        SELECT FROM projection.snapshot WHERE publication_count <> (
            SELECT count(*) FROM (SELECT DISTINCT experiment_id, unnest(publications)
                                  FROM projection.experiment) links)
        UNION ALL
        SELECT FROM projection.source s WHERE
            NOT EXISTS (SELECT FROM actual o WHERE o.artifact_id = s.artifact_id)
            OR s.parent_count <> (SELECT count(*) FROM projection.dependency d WHERE d.child_id = s.artifact_id)
            OR s.experiment_count <> (SELECT count(*) FROM projection.experiment e WHERE e.artifact_id = s.artifact_id)
        UNION ALL
        SELECT FROM projection.consensus_input i JOIN projection.evidence e USING (evidence_id)
        WHERE (e.independence <> 'traceable' AND i.outcome NOT IN ('unknown_origin', 'excluded'))
           OR (e.quality_assessment <> 'pass' AND i.outcome <> 'excluded')
        UNION ALL
        SELECT FROM projection.consensus c WHERE NOT EXISTS (
            SELECT FROM projection.consensus_input i WHERE i.assertion_id = c.assertion_id
            HAVING count(*) = c.input_count AND count(DISTINCT group_id) = c.eligible
                AND count(DISTINCT group_id) FILTER (WHERE outcome='support') = c.support
                AND count(DISTINCT group_id) FILTER (WHERE outcome='opposition') = c.opposition
                AND count(DISTINCT group_id) FILTER (WHERE outcome='qualified_null') = c.qualified_null
                AND count(DISTINCT group_id) FILTER (WHERE outcome='unresolved') = c.unresolved
                AND count(DISTINCT group_id) FILTER (WHERE outcome='inconclusive') = c.inconclusive
                AND count(*) FILTER (WHERE outcome='unknown_origin') = c.unknown_origin
                AND count(*) FILTER (WHERE outcome='overlapping') = c.overlapping
                AND count(*) FILTER (WHERE outcome='excluded') = c.excluded
        )
        UNION ALL
        SELECT FROM projection.assertion a WHERE
            NOT EXISTS (SELECT FROM projection.evidence e WHERE e.assertion_id = a.assertion_id)
            OR NOT EXISTS (SELECT FROM projection.consensus c WHERE c.assertion_id = a.assertion_id)
        UNION ALL
        SELECT FROM projection.context c WHERE
            NOT EXISTS (SELECT FROM projection.assertion a WHERE a.scope_id = c.scope_id)
        UNION ALL
        SELECT FROM projection.entity e WHERE
            NOT EXISTS (SELECT FROM projection.assertion a
                        WHERE e.entity_id IN (a.source_id, a.target_id))
            AND NOT EXISTS (SELECT FROM projection.component x WHERE x.entity = e.entity_id)
    """).fetchone()
        is not None
    ):
        raise ValueError("Incomplete dependency closure or consensus")


def _projection(db: Database, release: VerifiedRelease) -> None:
    # Never upgrade a restored copy in place. It stops matching its release, so
    # this check refuses it. Restore the sealed files into a new database.
    verify_revision(db, "serving", release.serving_revision)
    _check_closure(db)
    rows: Rows = {}
    for table in FORMATS[release.serving_revision][0]:
        query = sql.SQL("SELECT {} FROM {}").format(
            sql.SQL(", ").join(map(sql.Identifier, table.columns.split())),
            sql.Identifier("projection", table.name),
        )
        rows[table.name] = sorted(db.execute(query).fetchall(), key=_canonical)
    summary = _summary(rows, _answers(db, release.snapshot_id, working=False))
    for field in (
        "release_id",
        "snapshot_id",
        "logical_sha256",
        "membership_sha256",
        "consensus_sha256",
        "policy_sha256",
        "scoring_version",
        "serving_revision",
        "audience",
        "purpose",
        "answers_sha256",
    ):
        if getattr(release, field) != summary[field]:
            raise ValueError("Restored projection differs from release")


def _load(
    db: Database, directory: Path, manifest: bytes, *, administrator: str | None = None
) -> VerifiedRelease:
    if db.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("Restore requires an idle target connection")
    rows, release = _decode(directory, manifest)
    observe(
        release.manifest_sha256,
        release.membership_sha256,
        release.policy_sha256,
        len(rows["membership"]),
    )
    with db.transaction():
        db.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
        db.execute("SET LOCAL row_security = off")
        db.execute("SET LOCAL statement_timeout = '30s'")
        _check_target(db, administrator)
        upgrade(db, "serving", release.serving_revision)
        with db.cursor() as cursor:
            for table in FORMATS[release.serving_revision][0]:
                statement = sql.SQL("COPY {} ({}) FROM STDIN").format(
                    sql.Identifier("projection", table.name),
                    sql.SQL(", ").join(map(sql.Identifier, table.columns.split())),
                )
                with cursor.copy(statement) as sink:
                    for row in rows[table.name]:
                        sink.write_row(row)
        _projection(db, release)
    return release


@measured(Stage.RESTORE)
def restore_release(
    target: Database,
    directory: Path,
    manifest_sha256: str,
    *,
    _administrator: str | None = None,
) -> VerifiedRelease:
    """Rebuild privately from one independently pinned snapshot with no working access."""
    return _load(
        target,
        directory,
        _checked(directory / "manifest.json", manifest_sha256),
        administrator=_administrator,
    )


@measured(Stage.EXPORT)
def export_release(
    working: Database, target: Database, root: Path, snapshot_id: str
) -> VerifiedRelease:
    """Capture a frozen selection, privately restore it and seal the manifest last."""
    if working.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError("Export requires an idle working connection")
    with working.transaction():
        working.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        working.execute("SET LOCAL row_security = off")
        working.execute("SET LOCAL search_path = pg_catalog, public, pg_temp")
        working.execute("SET LOCAL statement_timeout = '30s'")
        rows = _working(working, snapshot_id)
        answers = _answers(working, snapshot_id, working=True)
    if len(rows["snapshot"]) != 1:
        raise ValueError("Missing or duplicate private reservation")
    directory = root / _digest(str(rows["snapshot"][0][0]).encode())
    manifest = _stage(directory, rows, answers)
    release = _load(target, directory, manifest)
    pending = directory / "pending"
    _write(pending, manifest)
    os.link(pending, directory / "manifest.json")
    pending.unlink()
    _sync_directory(directory)
    return release


def verify_restore(
    db: Database, directory: Path, manifest_sha256: str
) -> VerifiedRelease:
    """Verify files and private readback inside an independently locked transaction.

    The grant job separately checks identities, privileges and allowed objects.
    """
    if db.info.transaction_status != TransactionStatus.INTRANS or db.execute(
        "SHOW row_security"
    ).fetchone() != ("off",):
        raise RuntimeError("Verify in a caller transaction with row_security off")
    manifest = _checked(directory / "manifest.json", manifest_sha256)
    _, verified = _decode(directory, manifest)
    _projection(db, verified)
    return verified


def verify_projection(
    working: Database, target: Database, release: VerifiedRelease
) -> None:
    """Recheck the sealed files and both databases in the publisher's transactions."""
    verified = verify_restore(target, release.directory, release.manifest_sha256)
    if verified != release:
        raise ValueError("Unbound release receipt")
    rows = _working(working, release.snapshot_id, release.serving_revision)
    summary = _summary(rows, _answers(working, release.snapshot_id, working=True))
    if (summary["logical_sha256"], summary["answers_sha256"]) != (
        release.logical_sha256,
        release.answers_sha256,
    ):
        raise ValueError("Working snapshot differs from release")
