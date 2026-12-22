"""Synthetic scopes in a disposable database."""

import hashlib
import tomllib
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Literal

import psycopg
import pytest

from prima_cell_kg.context import (
    Component,
    Missing,
    install_context,
    store_context,
)
from prima_cell_kg.schema import Database, upgrade, verify_revision

pytestmark = pytest.mark.postgres
FIXTURE = tomllib.loads(
    (Path(__file__).with_name("fixtures") / "evidence.toml").read_text()
)
PULSE = Component(
    "chemical", "compound", Decimal("0.001"), "mol/L", Decimal(60), Decimal(120), 2
)
EDIT = Component("genetic", "gene", "inapplicable", step=1)


@pytest.fixture
def scopes(db: Database) -> Database:
    assert upgrade(db, "working", "w003_identity") == "w003_identity"
    db.execute("""INSERT INTO kg.entity(stable_id, kind, taxon, display_name) VALUES
        ('compound','small_molecule',NULL,'Compound'), ('gene','gene',1,'Gene'),
        ('signal','protein',1,'Signal'), ('heat','condition',NULL,'Heat'),
        ('alpha','protein',1,'Alpha'), ('beta','protein',1,'Beta')""")
    # Upgrade a populated identity schema and use the preserved keys below.
    install_context(db)
    assert verify_revision(db, "working", "w004_context") == "w004_context"
    assert upgrade(db, "working", "w004_context") == "w004_context"
    assert verify_revision(db, "working", "w004_context") == "w004_context"
    assert db.execute("SELECT count(*) FROM kg.entity").fetchone() == (6,)
    return db


def test_unbound_scopes_block_upgrade(db: Database) -> None:
    upgrade(db, "working", "w003_identity")
    db.execute("""INSERT INTO kg.entity(stable_id, kind, taxon, display_name) VALUES
        ('alpha','protein',1,'Alpha'), ('beta','protein',1,'Beta')""")
    db.execute("""INSERT INTO kg.assertion
         (stable_id, predicate, source_id, source_kind, target_id, target_kind,
          scope_id, is_symmetric, sign_rule, sign)
         SELECT 'claim', 'regulates', a.id, a.kind, b.id, b.kind, 'legacy', false, 'required', 1
         FROM kg.entity a, kg.entity b WHERE a.stable_id='alpha' AND b.stable_id='beta'""")
    with pytest.raises(
        psycopg.errors.ForeignKeyViolation, match="unbound assertion scopes"
    ):
        install_context(db)
    assert verify_revision(db, "working", "w003_identity") == "w003_identity"
    assert db.execute("SELECT scope_id FROM kg.assertion").fetchall() == [("legacy",)]
    assert db.execute("SELECT to_regclass('kg.context')").fetchone() == (None,)
    with pytest.raises(RuntimeError, match="revision"):
        store_context(db, "wrong-revision", state="unknown")


def test_fixture_scopes(scopes: Database) -> None:
    db = scopes
    for name, context in FIXTURE["contexts"].items():
        terms = {
            "taxon": context["taxon"],
            "cell_line": context["line"],
            "cell_state": context["condition"],
        }
        assert store_context(db, name, terms=terms) == name
    # Use an independently written encoding to pin the digest across databases.
    encoded = (
        b'["scope-v1", "specified", "unreported", "unreported", null, [["cell_line", "reported", "line_one"], '
        b'["cell_state", "reported", "resting"], ["taxon", "reported", "toy"]], null]'
    )
    assert db.execute(
        "SELECT digest FROM kg.context WHERE stable_id = 'rest'"
    ).fetchone() == (hashlib.sha256(encoded).digest(),)
    insert = """INSERT INTO kg.assertion
         (stable_id, predicate, source_id, source_kind, target_id, target_kind,
          scope_id, is_symmetric, sign_rule, sign)
         SELECT %s, 'regulates', a.id, a.kind, b.id, b.kind, %s, false, 'required', 1
         FROM kg.entity a, kg.entity b WHERE a.stable_id='alpha' AND b.stable_id='beta'"""
    for claim in ("up", "other"):
        db.execute(insert, (claim, FIXTURE["claims"][claim]["context"]))
    with pytest.raises(psycopg.errors.ForeignKeyViolation), db.transaction():
        db.execute(insert, ("invalid", "absent"))
    assert (
        db.execute("""SELECT stable_id FROM kg.assertion
        WHERE kg.match_dimension(scope_id,'cell_state','resting')='exact'""").fetchall()
        == [("up",)]
    )
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_missing_is_never_universal(scopes: Database) -> None:
    db = scopes
    states: tuple[Missing | Literal["independent"], ...] = (
        "unknown",
        "unreported",
        "inapplicable",
        "withheld",
        "independent",
    )
    for state in states:
        store_context(db, state, state=state)
        if state != "independent":
            store_context(
                db,
                "partial-" + state,
                terms={"taxon": "toy"},
                missing={"cell_line": state},
            )
    assert store_context(db, "omitted", terms={"taxon": "toy"}) == "partial-unreported"
    assert db.execute("SELECT count(DISTINCT digest) FROM kg.context").fetchone() == (
        9,
    )
    assert (
        db.execute("""SELECT stable_id FROM kg.context
        WHERE kg.match_dimension(stable_id,'cell_line','line_one') <> 'unsupported'""").fetchall()
        == []
    )
    assert (
        db.execute("""SELECT stable_id FROM kg.context
        WHERE kg.match_dimension(stable_id,'cell_line','line_one',true)='broader'""").fetchall()
        == [("independent",)]
    )
    assert db.execute(
        "SELECT kg.match_dimension('absent','cell_line','line_one',true)"
    ).fetchone() == ("unsupported",)
    with pytest.raises(psycopg.errors.CheckViolation):
        store_context(db, "invalid", state="independent", terms={"cell_line": "one"})
    with pytest.raises(ValueError):
        store_context(
            db, "ambiguous", terms={"taxon": "one"}, missing={"taxon": "unknown"}
        )


def test_exact_scope(scopes: Database) -> None:
    db = scopes
    store_context(db, "broad", terms={"taxon": "toy"})
    store_context(db, "independent", state="independent")
    store_context(db, "missing", missing={"cell_line": "unknown"})
    store_context(db, "design", design="observational")
    store_context(db, "time", sample_s=Decimal(10))
    reasons: tuple[Missing, ...] = ("unknown", "withheld")
    for reason in reasons:
        biology = {"taxon": "toy"}
        store_context(
            db, "partial-" + reason, terms=biology, missing={"cell_line": reason}
        )
        store_context(db, "time-" + reason, terms=biology, sample_s=reason)
        store_context(db, "design-" + reason, terms=biology, design=reason)
    store_context(
        db,
        "dose",
        design="interventional",
        components=(replace(PULSE, dose="unknown", unit=None),),
    )
    assert db.execute("""SELECT stable_id FROM kg.context
        WHERE kg.match_context(stable_id, stable_id) = 'exact'""").fetchall() == [
        ("broad",)
    ]
    for seconds in (10, 20):
        store_context(
            db,
            f"sample-{seconds}",
            terms={"taxon": "toy", "cell_line": "one"},
            sample_s=Decimal(seconds),
        )
    assert db.execute("""SELECT stable_id FROM kg.context
        WHERE kg.match_context(stable_id, 'sample-10') = 'exact'""").fetchall() == [
        ("sample-10",)
    ]
    assert (
        db.execute("""SELECT kg.match_context('independent','sample-10',true),
                                kg.match_context('independent','sample-10'),
                                kg.match_context('missing','missing'),
                                kg.match_context('broad','absent'),
                                kg.match_context('broad','sample-10',true)""").fetchone()
        == ("broader", "unsupported", "unsupported", "unsupported", "unsupported")
    )


def test_component_digest_and_missing_actions(scopes: Database) -> None:
    db = scopes
    states: tuple[Missing, ...] = ("unknown", "unreported", "inapplicable", "withheld")
    for state in states:
        components = (EDIT, replace(PULSE, dose=Decimal("0.00100"), action_state=state))
        for name in (state, "alias"):
            assert (
                store_context(
                    db,
                    name,
                    design="interventional",
                    sample_s=Decimal("200.0"),
                    components=components,
                )
                == state
            )
    assert db.execute("SELECT count(DISTINCT digest) FROM kg.context").fetchone() == (
        4,
    )
    assert (
        db.execute("""SELECT stable_id FROM kg.context
        WHERE kg.match_context(stable_id, stable_id) = 'exact' ORDER BY stable_id""").fetchall()
        == [("inapplicable",), ("unreported",)]
    )
    encoded = (
        b'["scope-v1", "specified", "interventional", "reported", 200, null, '
        b'[["chemical", "compound", "withheld", null, "reported", 0.001, "mol/L", '
        b'"reported", 60, "reported", 120, "reported", 2], '
        b'["genetic", "gene", "unreported", null, "inapplicable", null, null, '
        b'"unreported", null, "unreported", null, "reported", 1]]]'
    )
    assert db.execute(
        "SELECT digest FROM kg.context WHERE stable_id = 'withheld'"
    ).fetchone() == (hashlib.sha256(encoded).digest(),)
    for unit in ("U/mL", "mg/kg"):
        assert (
            store_context(
                db,
                unit,
                design="interventional",
                components=(Component("cytokine", "signal", Decimal(100), unit),),
            )
            == unit
        )
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_combination_replay(scopes: Database) -> None:
    db = scopes
    terms = {
        "control": "vehicle",
        "culture": "medium",
        "sex": "group_a",
        "age": "adult",
        "ancestry": "group_b",
    }
    parts = (
        EDIT,
        PULSE,
        Component("environmental", "heat", Decimal(38), "Cel"),
        Component("cytokine", "signal", Decimal("0.002"), "g/L"),
    )
    assert (
        store_context(
            db, "combo", terms=terms, components=parts, design="interventional"
        )
        == "combo"
    )
    assert (
        store_context(
            db,
            "alias",
            terms=dict(reversed(list(terms.items()))),
            components=(*parts[2:], replace(PULSE, dose=Decimal("0.00100")), EDIT),
            design="interventional",
        )
        == "combo"
    )
    assert (
        store_context(
            db, "combo", terms=terms, components=parts, design="interventional"
        )
        == "combo"
    )
    for index, variant in enumerate(
        (
            replace(PULSE, step=3),
            replace(PULSE, action="inhibition", action_state="reported"),
            replace(PULSE, onset_s=Decimal(0)),
            replace(PULSE, duration_s="unknown"),
            replace(PULSE, dose=Decimal("0.003")),
        )
    ):
        name = f"variant-{index}"
        assert (
            store_context(
                db,
                name,
                terms=terms,
                components=(EDIT, variant, *parts[2:]),
                design="interventional",
            )
            == name
        )
    with pytest.raises(psycopg.errors.UniqueViolation):
        store_context(db, "combo", terms={"cell_state": "other"})
    with pytest.raises(psycopg.errors.UniqueViolation):
        store_context(
            db,
            "combo",
            terms=terms,
            components=(EDIT, replace(PULSE, step=3), *parts[2:]),
            design="interventional",
        )
    with pytest.raises(psycopg.errors.UniqueViolation):
        store_context(db, "repeated", components=(EDIT, EDIT), design="interventional")
    assert db.execute("SELECT count(*) FROM kg.context").fetchone() == (6,)
    assert db.execute("SELECT count(*) FROM kg.context_component").fetchone() == (24,)
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_source_and_technical_variants(scopes: Database) -> None:
    db = scopes
    store_context(
        db,
        "pulse",
        terms={"cell_line": "one"},
        components=(PULSE,),
        design="interventional",
    )
    digest = db.execute("SELECT digest FROM kg.context").fetchone()
    for report, original, assay, flag in (
        ("a", "One", "panel", True),
        ("b", "I", "screen", False),
    ):
        db.execute(
            """INSERT INTO kg.technical_context
            (stable_id,context_id,biological_state,biological_replicates,
             technical_state,technical_replicates,confounded,detail_count)
            SELECT %s,id,'reported',3,'reported',2,%s,8 FROM kg.context""",
            (report, flag),
        )
        db.execute(
            """INSERT INTO kg.reported_term
            SELECT id,context_id,'cell_line',%s FROM kg.technical_context WHERE stable_id=%s""",
            (original, report),
        )
        db.execute(
            """INSERT INTO kg.reported_component
            SELECT t.id,t.context_id,c.id,'solution','Compound',NULL,'1','mM','1 min','2 min','second'
            FROM kg.technical_context t JOIN kg.context_component c USING(context_id)
            WHERE t.stable_id=%s""",
            (report,),
        )
        db.execute(
            """INSERT INTO kg.technical_term
            SELECT id,'assay','reported',%s,%s FROM kg.technical_context WHERE stable_id=%s""",
            (assay, assay, report),
        )
    db.execute("""INSERT INTO kg.technical_term
        SELECT t.id, field::kg.technical_dimension, 'reported', value, value
        FROM kg.technical_context t CROSS JOIN (VALUES
            ('storage','frozen'), ('batch','plate_one'), ('read_layout','paired'),
            ('reference_build','toy_build'), ('multiplicity','adjusted')
        ) AS fields(field, value)""")
    assert db.execute("SELECT count(*) FROM kg.technical_term").fetchone() == (12,)
    assert db.execute("""SELECT b.normalized,r.original,t.confounded,a.normalized,
                          p.original_unit,c.unit,c.duration_s
        FROM kg.technical_context t
        JOIN kg.technical_term a ON t.id=a.report_id AND a.dimension='assay'
        JOIN kg.reported_term r ON t.id=r.report_id
        JOIN kg.context_term b ON (b.context_id,b.dimension)=(r.context_id,r.dimension)
        JOIN kg.reported_component p ON t.id=p.report_id
        JOIN kg.context_component c ON (p.context_id,p.component_id)=(c.context_id,c.id)
        ORDER BY t.stable_id""").fetchall() == [
        ("one", "One", True, "panel", "mM", "mol/L", 120),
        ("one", "I", False, "screen", "mM", "mol/L", 120),
    ]
    assert (
        db.execute("SELECT kg.context_digest(c) FROM kg.context c").fetchone() == digest
    )
    assert (
        store_context(
            db,
            "alias",
            terms={"cell_line": "one"},
            components=(PULSE,),
            design="interventional",
        )
        == "pulse"
    )
    with pytest.raises(psycopg.errors.InvalidTextRepresentation):
        store_context(db, "technical", terms={"assay": "panel"})
    with pytest.raises(psycopg.errors.InvalidTextRepresentation):
        store_context(
            db, "typo", terms={"taxon": "toy"}, missing={"cel_line": "unreported"}
        )
    db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    for statement in (
        "UPDATE kg.technical_context SET confounded = false",
        "DELETE FROM kg.reported_term",
        "UPDATE kg.reported_component SET original_unit = 'unit'",
        "DELETE FROM kg.technical_term",
        """INSERT INTO kg.technical_term SELECT id,'lane','reported','one','one'
           FROM kg.technical_context""",
    ):
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute(statement)


def test_confounding_requires_flag(scopes: Database) -> None:
    db = scopes
    store_context(db, "test", state="unknown")
    with (
        pytest.raises(psycopg.errors.CheckViolation, match="inconsistent report"),
        db.transaction(),
    ):
        db.execute("""INSERT INTO kg.technical_context(stable_id,context_id,confounded,detail_count)
            SELECT 'test',id,false,1 FROM kg.context""")
        db.execute("""INSERT INTO kg.technical_term
            SELECT id,'confounding','reported','platform','platform' FROM kg.technical_context""")
        db.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_missing_source_values(scopes: Database) -> None:
    db = scopes
    store_context(
        db,
        "withheld",
        design="interventional",
        components=(Component("chemical", "compound"),),
        missing={"age": "withheld"},
    )
    for statement in (
        """INSERT INTO kg.reported_term
           SELECT id,context_id,'age','adult' FROM kg.technical_context""",
        """INSERT INTO kg.reported_component
           (report_id, context_id, component_id, original_entity, original_dose)
           SELECT r.id,r.context_id,p.id,'Compound','5' FROM kg.technical_context r
           JOIN kg.context_component p USING(context_id)""",
        """INSERT INTO kg.technical_term
           SELECT id,'lane','withheld','lane_one',NULL FROM kg.technical_context""",
    ):
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute("""INSERT INTO kg.technical_context(stable_id,context_id,detail_count)
                SELECT 'test',id,1 FROM kg.context""")
            db.execute(statement)
            db.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_units_across_batches(scopes: Database) -> None:
    db = scopes
    for unit, dose in (
        ("Cel", "-80"),
        ("fraction", "0.05"),
        ("count", "2"),
        ("Gy", "1"),
    ):
        exposure = Component("environmental", "heat", Decimal(dose), unit)
        assert (
            store_context(db, unit, design="interventional", components=(exposure,))
            == unit
        )
        db.execute("SET CONSTRAINTS ALL IMMEDIATE")
        db.execute("SET CONSTRAINTS ALL DEFERRED")
    assert db.execute("SELECT count(*) FROM kg.context").fetchone() == (4,)


def test_invalid_exposures(scopes: Database) -> None:
    db = scopes
    for item in (
        Component("environmental", "heat", Decimal(-274), "Cel"),
        replace(PULSE, unit="fraction", dose=Decimal("1.5")),
        replace(PULSE, unit="count", dose=Decimal("1.5")),
        replace(PULSE, unit="min"),
        replace(PULSE, unit="Cel"),
        replace(PULSE, unit=None),
        replace(PULSE, dose="unknown"),
        replace(PULSE, dose=Decimal("NaN")),
        replace(PULSE, dose=Decimal("Infinity")),
        replace(PULSE, dose=Decimal(-1)),
        replace(PULSE, onset_s=Decimal(-1)),
        replace(PULSE, duration_s=Decimal("NaN")),
        replace(PULSE, step=0),
        replace(PULSE, entity="unresolved"),
        replace(PULSE, entity="gene"),
        replace(EDIT, entity="compound"),
        replace(PULSE, action="inhibition"),
        replace(PULSE, action_state="reported"),
    ):
        with pytest.raises(
            (psycopg.IntegrityError, psycopg.errors.InvalidTextRepresentation)
        ):
            store_context(db, "bad", design="interventional", components=(item,))
    with pytest.raises(psycopg.errors.CheckViolation):
        store_context(db, "bad", design="observational", components=(EDIT,))
    with pytest.raises(psycopg.errors.CheckViolation):
        store_context(db, "bad", design="interventional")
    with pytest.raises(psycopg.errors.CheckViolation):
        store_context(db, "bad", design="observational", sample_s=Decimal(-1))
    assert db.execute("SELECT count(*) FROM kg.context").fetchone() == (0,)


def test_scope_integrity(scopes: Database) -> None:
    db = scopes
    store_context(db, "first", design="observational", terms={"cell_type": "type_a"})
    with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
        db.execute("INSERT INTO kg.context(state) VALUES ('unknown')")
        db.execute("SET CONSTRAINTS ALL IMMEDIATE")
    for statement in (
        "UPDATE kg.context SET state='unknown'",
        "DELETE FROM kg.context",
        "INSERT INTO kg.context_term SELECT id,'taxon','reported','toy' FROM kg.context",
        "UPDATE kg.context_term SET normalized='type_b'",
        "DELETE FROM kg.context_term",
        "TRUNCATE kg.context_term CASCADE",
        "INSERT INTO kg.context_component(context_id,modality,entity) SELECT id,'genetic','gene' FROM kg.context",
    ):
        with pytest.raises(psycopg.errors.CheckViolation), db.transaction():
            db.execute(statement)
