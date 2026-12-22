import tomllib
from pathlib import Path
from typing import LiteralString

import psycopg
import pytest

from prima_cell_kg.identity import install_identity
from tests import test_schema

empty_db = test_schema.empty_db

pytestmark = pytest.mark.postgres
type Database = psycopg.Connection[tuple[object, ...]]


@pytest.fixture
def graph(db: Database) -> Database:
    install_identity(db)
    fixture = tomllib.loads(
        (Path(__file__).parent / "fixtures/evidence.toml").read_text()
    )
    for name in sorted(fixture["proteins"]):
        db.execute(
            """INSERT INTO kg.entity(stable_id, kind, taxon, display_name)
            VALUES (%s, 'protein', 1, %s)""",
            (name, name),
        )
    db.execute("""
        INSERT INTO kg.entity(stable_id, kind, taxon, display_name) VALUES
        ('assembly','complex',1,'assembly'), ('conversion','reaction',1,'conversion'),
        ('marker','gene',1,'shared'), ('isoform','transcript',1,'shared')
    """)
    return db


def rejects(graph: Database, query: LiteralString, *args: object) -> None:
    with pytest.raises(psycopg.IntegrityError), graph.transaction():
        graph.execute(query, args)


def test_alias_history(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.identifier(namespace, accession, source_release, kind, taxon)
        VALUES ('alias','shared','r1','protein',1);
        INSERT INTO kg.identifier_revision VALUES (1,1,true);
        INSERT INTO kg.entity_mapping VALUES
        (1,'protein',NULL,1,'v1','crosswalk','r1','ambiguous',2,NULL,1);
        INSERT INTO kg.mapping_candidate(identifier_id,mapping_release,kind,taxon_key,entity_id,candidate_taxon_key)
        VALUES (1,'v1','protein',1,1,1), (1,'v1','protein',1,3,1);
        INSERT INTO kg.entity_mapping VALUES
        (1,'protein',1,1,'v2','crosswalk','r2','resolved',0,1,1);
        UPDATE kg.entity SET display_name = 'renamed' WHERE id = 1
    """)
    assert graph.execute("""
        SELECT stable_id FROM kg.mapping_candidate c JOIN kg.entity e ON c.entity_id=e.id
        ORDER BY stable_id
    """).fetchall() == [("alpha",), ("gamma",)]
    rejects(graph, "UPDATE kg.entity SET stable_id='different' WHERE id = 1")
    graph.execute("SET CONSTRAINTS ALL IMMEDIATE")
    rejects(graph, "UPDATE kg.identifier_revision SET obsolete=false")
    rejects(
        graph, "UPDATE kg.entity_mapping SET entity_id=3 WHERE mapping_release='v2'"
    )
    rejects(graph, "DELETE FROM kg.entity_mapping WHERE mapping_release='v2'")
    rejects(graph, "DELETE FROM kg.mapping_candidate")
    rejects(
        graph,
        """INSERT INTO kg.mapping_candidate
        (identifier_id,mapping_release,kind,taxon_key,entity_id,candidate_taxon_key) VALUES (1,'v1','protein',1,2,1)""",
    )
    for entity, taxon, version in [(6, 1, "v3"), (1, 2, "v3"), (3, 1, "v1")]:
        rejects(
            graph,
            """INSERT INTO kg.entity_mapping VALUES
            (1,'protein',%s,%s,%s,'crosswalk','r1','resolved',0,1,1)""",
            entity,
            taxon,
            version,
        )


def test_local_unknowns(graph: Database) -> None:
    for kind in ("small_molecule", "family", "phenotype"):
        for release in ("one", "two"):
            graph.execute(
                """WITH i AS (
                   INSERT INTO kg.identifier(namespace,accession,source_release,kind)
                   VALUES ('local','item',%s,%s) RETURNING id,kind
                ), status AS (
                    INSERT INTO kg.identifier_revision SELECT id,1,false FROM i RETURNING identifier_id
                ) INSERT INTO kg.entity_mapping
                SELECT id,kind,NULL,0,'v1','lookup','source','unmapped',0,NULL,1 FROM i
                JOIN status ON status.identifier_id=i.id""",
                (release, kind),
            )
    assert graph.execute(
        "SELECT count(*),count(entity_id) FROM kg.entity_mapping"
    ).fetchone() == (6, 0)


EDGE = """INSERT INTO kg.assertion
(stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,is_symmetric,sign_rule,sign)
VALUES (%s,%s,%s,%s,%s,%s,'rest',%s,%s,%s)"""


def test_canonical_edges_and_membership(graph: Database) -> None:
    pair = ("physically_interacts_with", 1, "protein", 2, "protein", True, "none", None)
    graph.execute(EDGE, ("pair", *pair))
    rejects(graph, EDGE, "duplicate", *pair)
    rejects(
        graph, EDGE, "reverse", pair[0], 2, "protein", 1, "protein", True, "none", None
    )
    rejects(
        graph,
        EDGE,
        "false-direction",
        pair[0],
        2,
        "protein",
        3,
        "protein",
        False,
        "none",
        None,
    )
    rejects(
        graph, EDGE, "missing", pair[0], 1, "protein", 99, "protein", True, "none", None
    )
    for i in range(1, 4):
        graph.execute(
            EDGE,
            (
                f"member-{i}",
                "member_of",
                i,
                "protein",
                4,
                "complex",
                False,
                "none",
                None,
            ),
        )
    assert graph.execute("SELECT count(*) FROM kg.assertion").fetchone() == (4,)
    rejects(graph, "UPDATE kg.assertion SET scope_id='changed'")
    rejects(graph, "DELETE FROM kg.assertion")
    for name in ("has_member", "member_of"):
        rejects(
            graph, EDGE, "bad", name, 4, "complex", 1, "protein", False, "none", None
        )
    rejects(
        graph,
        EDGE,
        "wrong-type",
        "member_of",
        6,
        "protein",
        4,
        "complex",
        False,
        "none",
        None,
    )
    assert graph.execute(
        "SELECT inverse FROM kg.predicate WHERE name='member_of'"
    ).fetchone() == ("has_member",)


def test_modification_is_separate_from_regulation(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.reaction(entity_id,source_release,original_id,event_type,inferred,namespace,participant_count)
            VALUES (5,'r1','event','modification',true,'example',4);
        INSERT INTO kg.participant VALUES
            (5,2,'protein','input',1,'before','region'),
            (5,2,'protein','output',1,'after','region'),
            (5,1,'protein','catalyst',1,'native','region'),
            (5,3,'protein','regulator',1,'native','region');
        INSERT INTO kg.assertion(stable_id,predicate,source_id,source_kind,target_id,target_kind,
            scope_id,is_symmetric,sign_rule,mechanism,target_state,sequence_ref,residue,site,after_state)
        VALUES ('site','modifies',1,'protein',2,'protein','rest',false,'none',
            'phosphorylation','before','isoform-1','S',52,'after')
    """)
    assert graph.execute("SELECT predicate,sign FROM kg.assertion").fetchall() == [
        ("modifies", None)
    ]
    rejects(
        graph,
        "INSERT INTO kg.participant VALUES (5,1,'protein','other',1,'native','region')",
    )
    rejects(
        graph,
        EDGE,
        "partial",
        "modifies",
        1,
        "protein",
        2,
        "protein",
        False,
        "none",
        None,
    )
    graph.execute("SET CONSTRAINTS ALL IMMEDIATE")
    rejects(graph, "UPDATE kg.participant SET stoichiometry=2")
    rejects(graph, "UPDATE kg.reaction SET original_id='changed'")
    rejects(
        graph, "INSERT INTO kg.participant VALUES (5,1,'protein','input',1,NULL,NULL)"
    )
    for sign in (-1, 1):
        with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
            graph.execute(
                """
                INSERT INTO kg.assertion(stable_id,predicate,source_id,source_kind,target_id,target_kind,
                    scope_id,is_symmetric,sign_rule,mechanism,target_state,sequence_ref,residue,site,after_state,sign)
                VALUES ('bad-site','modifies',1,'protein',2,'protein','pulse',false,'none',
                    'phosphorylation','before','isoform-1','S',52,'after',%s)
            """,
                (sign,),
            )
    effect = ("regulates", 1, "protein", 2, "protein", False, "required")
    for invalid_sign in (None, 0, 2):
        rejects(graph, EDGE, "invalid", *effect, invalid_sign)
    for sign in (-1, 1):
        graph.execute(EDGE, (f"signed-{sign}", *effect, sign))
    graph.execute(
        EDGE,
        (
            "inference",
            "inferred_to_regulate",
            1,
            "protein",
            2,
            "protein",
            False,
            "optional",
            None,
        ),
    )


def test_fixture_exact_scope(graph: Database) -> None:
    data = tomllib.loads((Path(__file__).parent / "fixtures/evidence.toml").read_text())
    for name in ("up", "down", "reverse", "other"):
        claim = data["claims"][name]
        graph.execute(
            """INSERT INTO kg.assertion
            (stable_id,predicate,source_id,source_kind,target_id,target_kind,scope_id,
             is_symmetric,sign_rule,sign)
            SELECT %s,'regulates',a.id,a.kind,b.id,b.kind,%s,false,'required',%s
            FROM kg.entity a CROSS JOIN kg.entity b
            WHERE a.stable_id = %s AND b.stable_id = %s""",
            (
                name,
                claim["context"],
                {"activate": 1, "inhibit": -1}[claim["sign"]],
                claim["regulator"],
                claim["target"],
            ),
        )
    assert graph.execute("""
        SELECT scope_id,sign FROM kg.assertion ORDER BY scope_id,sign
    """).fetchall() == [("pulse", -1), ("pulse", 1), ("rest", -1), ("rest", 1)]


def test_unresolved_event_participant(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.identifier(namespace, accession, source_release, kind)
        VALUES ('local','compound','r1','small_molecule');
        INSERT INTO kg.identifier_revision VALUES (1,1,false);
        INSERT INTO kg.entity_mapping VALUES
        (1,'small_molecule',NULL,0,'v1','lookup','r1','unmapped',0,NULL,1);
        INSERT INTO kg.entity(stable_id,kind,display_name) VALUES
        ('compound','small_molecule','compound'), ('conversion-2','reaction','other');
        INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,participant_count)
        VALUES (5,'one','r1','event','conversion',false,1),
               (9,'two','r1','event','conversion',false,1);
    """)
    for entity, kind, role in [
        (6, "gene", "catalyst"),
        (8, "small_molecule", "catalyst"),
    ]:
        with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
            graph.execute(
                "INSERT INTO kg.participant VALUES (5,%s,%s,%s,1,NULL,NULL)",
                (entity, kind, role),
            )
    graph.execute("""
        INSERT INTO kg.participant VALUES (5,NULL,'small_molecule','input',1,NULL,NULL,1,'v1','unmapped');
        INSERT INTO kg.entity_mapping VALUES
        (1,'small_molecule',8,0,'v2','lookup','r2','resolved',0,0,1);
        INSERT INTO kg.participant VALUES (9,8,'small_molecule','input',1,NULL,NULL,1,'v2','resolved');
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    assert graph.execute("""
        SELECT entity_id,mapping_release FROM kg.participant WHERE identifier_id=1 ORDER BY reaction_id
    """).fetchall() == [(None, "v1"), (8, "v2")]

    with pytest.raises(psycopg.errors.ForeignKeyViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.participant VALUES
            (9,NULL,'small_molecule','output',1,NULL,NULL,1,'v2','unmapped')""")
    graph.execute("""
        SET CONSTRAINTS ALL DEFERRED;
        INSERT INTO kg.entity(stable_id,kind,display_name) VALUES
            ('corrected','reaction','corrected'), ('family','family','family');
        INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,
                                participant_count,revision)
        VALUES (10,'one','r1','event','conversion',false,2,2);
        INSERT INTO kg.participant VALUES (10,8,'small_molecule','input',1,NULL,NULL,1,'v2','resolved'),
            (10,11,'family','catalyst',1,NULL,NULL,NULL,NULL,NULL);
        INSERT INTO kg.identifier_revision VALUES (1,2,true);
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    assert graph.execute(
        "SELECT revision,obsolete FROM kg.identifier_revision ORDER BY revision"
    ).fetchall() == [(1, False), (2, True)]
    assert graph.execute(
        "SELECT revision,participant_count FROM kg.reaction WHERE namespace='one' ORDER BY revision"
    ).fetchall() == [(1, 1), (2, 2)]


def test_incomplete_sets(graph: Database) -> None:
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""
            INSERT INTO kg.identifier(namespace,accession,source_release,kind,taxon)
            VALUES ('local','alias','r1','protein',1);
            INSERT INTO kg.identifier_revision VALUES (1,1,false);
            INSERT INTO kg.entity_mapping VALUES
                (1,'protein',NULL,1,'v1','lookup','r1','ambiguous',2,NULL,1);
            INSERT INTO kg.mapping_candidate(identifier_id,mapping_release,kind,taxon_key,entity_id,candidate_taxon_key)
                VALUES (1,'v1','protein',1,1,1);
            SET CONSTRAINTS ALL IMMEDIATE
        """)
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""
            INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,
                                    participant_count)
            VALUES (5,'one','r1','event','conversion',false,1);
            SET CONSTRAINTS ALL IMMEDIATE
        """)
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""
            INSERT INTO kg.assertion(stable_id,predicate,source_id,source_kind,target_id,target_kind,
                scope_id,is_symmetric,sign_rule,mechanism,target_state,sequence_ref,residue,site,after_state)
            VALUES ('bad','modifies',1,'protein',2,'protein','rest',false,'none',
                'phosphorylation','before',chr(9),'S',52,'after')
        """)


def test_registry(graph: Database) -> None:
    with pytest.raises(psycopg.errors.UniqueViolation), graph.transaction():
        graph.execute(
            "INSERT INTO kg.predicate VALUES ('has_member','member_of',false,'none')"
        )
    assert not graph.execute("""
        SELECT source_kind,target_kind FROM kg.endpoint_rule WHERE predicate='regulates'
        EXCEPT SELECT source_kind,target_kind FROM kg.endpoint_rule WHERE predicate='inferred_to_regulate'
    """).fetchall()
    graph.execute(
        EDGE,
        (
            "self",
            "physically_interacts_with",
            1,
            "protein",
            1,
            "protein",
            True,
            "none",
            None,
        ),
    )


def test_unknown_source_taxon(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name) VALUES ('other','protein',2,'shared');
        INSERT INTO kg.identifier(namespace,accession,source_release,kind)
        VALUES ('alias','shared','r1','protein');
        INSERT INTO kg.identifier_revision VALUES (1,1,false);
        INSERT INTO kg.entity_mapping VALUES
        (1,'protein',NULL,0,'v1','crosswalk','r1','ambiguous',2,NULL,1);
        INSERT INTO kg.mapping_candidate(identifier_id,mapping_release,kind,taxon_key,entity_id,candidate_taxon_key)
        VALUES (1,'v1','protein',0,1,1), (1,'v1','protein',0,8,2);
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    graph.execute("""
        INSERT INTO kg.entity_mapping VALUES
        (1,'protein',8,0,'v2','crosswalk','r2','resolved',0,2,1)
    """)
    assert graph.execute("""
        SELECT mapping_release, taxon_key, entity_taxon_key, entity_id
        FROM kg.entity_mapping ORDER BY mapping_release
    """).fetchall() == [("v1", 0, None, None), ("v2", 0, 2, 8)]
    assert graph.execute(
        "SELECT candidate_taxon_key FROM kg.mapping_candidate ORDER BY 1"
    ).fetchall() == [(1,), (2,)]
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""
            INSERT INTO kg.assertion(stable_id,predicate,source_id,source_kind,target_id,target_kind,
                scope_id,is_symmetric,sign_rule,mechanism,target_state,sequence_ref,residue,site,after_state)
            VALUES ('no-change','modifies',1,'protein',2,'protein','rest',false,'none',
                'phosphorylation','native','isoform-1','S',52,'native')
        """)


def test_seeded_identity_upgrade(db: Database) -> None:
    from prima_cell_kg.rights import assess_rights
    from prima_cell_kg.schema import upgrade, verify_revision
    from tests.test_rights_postgres import ROOT, USE, decide, source, terms

    upgrade(db, "working", "w002_rights")
    source(db, "root")
    terms(db, "root")
    decide(db, "root")
    assert assess_rights(db, ROOT, USE).allowed
    install_identity(db)
    db.execute("""INSERT INTO kg.entity(stable_id,kind,taxon,display_name)
                  VALUES ('seed','gene',1,'seed')""")
    install_identity(db)
    assert verify_revision(db, "working", "w003_identity") == "w003_identity"
    assert db.execute("SELECT artifact_id FROM source_release").fetchall() == [
        ("root",)
    ]
    assert assess_rights(db, ROOT, USE).allowed
    assert db.execute("SELECT stable_id FROM kg.entity").fetchall() == [("seed",)]
    for index, columns, partial in (
        ("assertion_reverse", ["target_id", "predicate", "source_id"], False),
        ("mapping_reverse", ["entity_id", "mapping_release"], True),
        ("candidate_reverse", ["entity_id", "mapping_release"], False),
        ("participant_event", ["reaction_id"], False),
        ("participant_reverse", ["entity_id", "reaction_id"], False),
        (
            "participant_source",
            ["identifier_id", "mapping_release", "reaction_id"],
            True,
        ),
    ):
        assert db.execute(
            """SELECT ARRAY(SELECT a.attname::text
                     FROM unnest(i.indkey) WITH ORDINALITY AS k(num, pos)
                     JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num
                     ORDER BY k.pos), i.indpred IS NOT NULL
               FROM pg_index i WHERE i.indexrelid = to_regclass(%s)""",
            ("kg." + index,),
        ).fetchone() == (columns, partial)
    rejects(
        db,
        "INSERT INTO kg.entity(stable_id,kind,display_name) VALUES ('bad','gene','bad')",
    )


def test_crosswalk_correction_preserves_reaction_history(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.entity(stable_id,kind,taxon,display_name) VALUES
            ('corrected','reaction',1,'conversion'), ('other','protein',2,'p');
        INSERT INTO kg.identifier(namespace,accession,source_release,kind,taxon) VALUES
            ('local','p','r1','protein',1), ('local','evt','r2','reaction',1),
            ('local','alias','r1','protein',1);
        INSERT INTO kg.identifier_revision VALUES (1,1,false),(2,1,false),(3,1,false);
        INSERT INTO kg.entity_mapping VALUES
            (1,'protein',1,1,'v1','crosswalk','r1','resolved',0,1,1),
            (1,'protein',3,1,'v2','crosswalk','r2','resolved',0,1,1),
            (2,'reaction',5,1,'v1','unchanged','r2','resolved',0,1,1),
            (3,'protein',1,1,'v1','crosswalk','r1','resolved',0,1,1);
        INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,
                                participant_count,revision) VALUES
            (5,'local','r1','evt','conversion',false,1,1),
            (8,'local','r2','evt','conversion',false,1,2);
        INSERT INTO kg.participant VALUES
            (5,1,'protein','input',1,NULL,NULL,1,'v1','resolved'),
            (8,3,'protein','input',1,NULL,NULL,1,'v2','resolved');
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    assert graph.execute("""
        SELECT r.source_release, r.revision, p.mapping_release, p.entity_id
        FROM kg.reaction r JOIN kg.participant p ON r.entity_id=p.reaction_id
        WHERE p.identifier_id=1 ORDER BY r.revision
    """).fetchall() == [("r1", 1, "v1", 1), ("r2", 2, "v2", 3)]
    assert graph.execute("""
        SELECT entity_id FROM kg.entity_mapping WHERE identifier_id=2
    """).fetchone() == (5,)
    with pytest.raises(psycopg.errors.ForeignKeyViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.participant VALUES
            (5,2,'protein','output',1,NULL,NULL,1,'v1','resolved')""")
    with pytest.raises(psycopg.errors.UniqueViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.participant VALUES
            (5,1,'protein','input',1,NULL,NULL,3,'v1','resolved')""")
    with pytest.raises(psycopg.errors.CheckViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.entity_mapping VALUES
            (1,'protein',9,1,'v3','crosswalk','r3','resolved',0,2,1)""")


def test_same_unresolved_participant_across_releases(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.identifier(namespace,accession,source_release,kind)
        VALUES ('local','unknown','r1','family');
        INSERT INTO kg.identifier_revision VALUES (1,1,false),(1,2,true);
        INSERT INTO kg.entity_mapping VALUES
            (1,'family',NULL,0,'v1','lookup','r1','unknown',0,NULL,1),
            (1,'family',NULL,0,'v2','lookup','r2','unmapped',0,NULL,1),
            (1,'family',NULL,0,'v3','lookup','r3','unmapped',0,NULL,2);
        INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,participant_count)
        VALUES (5,'local','r1','evt','conversion',false,1);
        INSERT INTO kg.participant VALUES (5,NULL,'family','input',1,NULL,NULL,1,'v1','unknown')
    """)
    with pytest.raises(psycopg.errors.NotNullViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.entity_mapping VALUES
           (1,'family',NULL,0,'v4','lookup','r4','unmapped',0,NULL)""")
    for mapping in ("v2", "v3"):
        with pytest.raises(psycopg.errors.UniqueViolation), graph.transaction():
            graph.execute(
                """INSERT INTO kg.participant VALUES
                (5,NULL,'family','input',1,NULL,NULL,1,%s,'unmapped')""",
                (mapping,),
            )
    with pytest.raises(psycopg.errors.UniqueViolation), graph.transaction():
        graph.execute("""INSERT INTO kg.identifier(namespace,accession,source_release,kind)
            VALUES ('local','unknown','r1','family')""")
    graph.execute("SET CONSTRAINTS ALL IMMEDIATE")


def test_context_association(graph: Database) -> None:
    graph.execute("""INSERT INTO kg.entity(stable_id,kind,display_name)
        VALUES ('module','module','module'), ('state','condition','state')""")
    graph.execute(
        EDGE,
        (
            "context",
            "context_associated_with",
            8,
            "module",
            9,
            "condition",
            False,
            "none",
            None,
        ),
    )
    rejects(
        graph,
        EDGE,
        "inverse",
        "context_associated_with",
        9,
        "condition",
        8,
        "module",
        False,
        "none",
        None,
    )


def test_family_complex_and_gene_roles(graph: Database) -> None:
    graph.execute("""
        INSERT INTO kg.entity(stable_id,kind,display_name) VALUES ('family','family','related');
        INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,
                                participant_count)
        VALUES (5,'local','r1','expression','expression',false,1);
        INSERT INTO kg.participant VALUES (5,6,'gene','input',1,NULL,NULL);
        SET CONSTRAINTS ALL IMMEDIATE
    """)
    graph.execute(
        EDGE,
        (
            "family-effect",
            "regulates",
            8,
            "family",
            4,
            "complex",
            False,
            "required",
            -1,
        ),
    )
    graph.execute(
        EDGE,
        (
            "complex-effect",
            "inferred_to_regulate",
            4,
            "complex",
            8,
            "family",
            False,
            "optional",
            None,
        ),
    )


def test_install_preserves_idle_state(empty_db: Database) -> None:
    for _ in range(2):
        install_identity(empty_db)
        assert empty_db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


@pytest.mark.parametrize("release", ["v1", "v2", "v3"])
def test_consistent_mapping_across_roles(graph: Database, release: str) -> None:
    graph.execute("""
        INSERT INTO kg.identifier(namespace,accession,source_release,kind,taxon)
        VALUES ('local','p','r1','protein',1);
        INSERT INTO kg.identifier_revision VALUES (1,1,false);
        INSERT INTO kg.entity_mapping VALUES
            (1,'protein',1,1,'v1','crosswalk','r1','resolved',0,1,1),
            (1,'protein',3,1,'v2','crosswalk','r2','resolved',0,1,1),
            (1,'protein',NULL,1,'v3','crosswalk','r3','unmapped',0,NULL,1)
    """)

    # The same two-row event is complete in all cases. Only the mapping changes.
    def insert_event() -> None:
        graph.execute("""
            INSERT INTO kg.reaction(entity_id,namespace,source_release,original_id,event_type,inferred,
                                    participant_count)
            VALUES (5,'local','r1','evt','conversion',false,2);
            INSERT INTO kg.participant VALUES
                (5,1,'protein','input',1,'before','region',1,'v1','resolved')
        """)
        graph.execute(
            """
            INSERT INTO kg.participant
            SELECT 5,entity_id,kind,'output',1,'after','region',identifier_id,mapping_release,status
            FROM kg.entity_mapping WHERE identifier_id=1 AND mapping_release=%s
        """,
            (release,),
        )
        graph.execute("SET CONSTRAINTS ALL IMMEDIATE")

    if release == "v1":
        insert_event()
        assert graph.execute("SELECT count(*) FROM kg.participant").fetchone() == (2,)
    else:
        with (
            pytest.raises(
                psycopg.errors.CheckViolation, match="inconsistent participant mapping"
            ),
            graph.transaction(),
        ):
            insert_event()
        assert graph.execute("SELECT count(*) FROM kg.reaction").fetchone() == (0,)
