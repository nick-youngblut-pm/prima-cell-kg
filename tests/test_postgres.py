import psycopg
import pytest


@pytest.mark.postgres
def test_synthetic_association(db: psycopg.Connection[tuple[object, ...]]) -> None:
    row = ("node-a", "node-b", "context-a")
    db.execute("CREATE TEMP TABLE example (source text, target text, scope text)")
    db.execute("INSERT INTO example VALUES (%s, %s, %s)", row)
    assert db.execute("SELECT source, target, scope FROM example").fetchall() == [row]
