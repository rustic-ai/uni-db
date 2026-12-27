# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Edge-type NOT NULL properties are enforced as label ones are, sync and async.

``EdgeTypeBuilder.property`` declares ``NOT NULL`` (``property_nullable`` an
optional property). A relationship that lacks or nulls a ``NOT NULL`` property
raises ``UniConstraintError`` on Cypher writes and on the bulk writer. A
``NOT NULL`` property added to an edge type that already holds relationships
leaves them without a value and holds every later write to it.
"""

import pytest

import uni_db


def _run(db, cypher):
    tx = db.session().tx()
    tx.execute(cypher)
    tx.commit()


def _declare(db):
    (
        db.schema()
        .label("P")
        .property("name", "string")
        .done()
        .edge_type("R", ["P"], ["P"])
        .property("since", "int64")
        .property_nullable("note", "string")
        .apply()
    )


AB = "MATCH (a:P {name: 'a'}), (b:P {name: 'b'}) "


def _count(db):
    return db.session().query("MATCH ()-[r:R]->() RETURN count(r) AS c")[0]["c"]


def test_builder_edge_property_is_not_null_on_cypher_writes():
    db = uni_db.Uni.in_memory()
    _declare(db)
    _run(db, "CREATE (:P {name: 'a'}), (:P {name: 'b'})")
    for cypher in (
        AB + "CREATE (a)-[:R {note: 'x'}]->(b)",
        AB + "CREATE (a)-[:R {since: null}]->(b)",
        AB + "MERGE (a)-[:R {note: 'x'}]->(b)",
    ):
        with pytest.raises(uni_db.UniConstraintError, match="since"):
            _run(db, cypher)
    assert _count(db) == 0
    _run(db, AB + "CREATE (a)-[:R {since: 1}]->(b)")
    for cypher in (
        "MATCH ()-[r:R]->() SET r.since = null",
        "MATCH ()-[r:R]->() REMOVE r.since",
    ):
        with pytest.raises(uni_db.UniConstraintError, match="since"):
            _run(db, cypher)
    assert db.session().query("MATCH ()-[r:R]->() RETURN r.since AS s")[0]["s"] == 1


def test_edge_not_null_on_the_bulk_writer():
    db = uni_db.Uni.in_memory()
    _declare(db)
    tx = db.session().tx()
    writer = tx.bulk_writer().build()
    a, b = writer.insert_vertices("P", [{"name": "a"}, {"name": "b"}])
    with pytest.raises(uni_db.UniConstraintError, match="since"):
        writer.insert_edges("R", [(a, b, {"note": "x"})])
    writer.abort()
    tx.rollback()


def test_not_null_on_a_populated_edge_type_applies_to_new_writes():
    db = uni_db.Uni.in_memory()
    _run(db, "CREATE LABEL P (name STRING)")
    _run(db, "CREATE EDGE TYPE R (note STRING) FROM P TO P")
    _run(db, "CREATE (:P {name: 'a'})-[:R {note: 'old'}]->(:P {name: 'b'})")
    db.schema().edge_type("R", ["P"], ["P"]).property("since", "int64").apply()
    info = db.get_edge_type_info("R")
    since = next(p for p in info.properties if p.name == "since")
    # Introspection reports the declaration new writes are held to.
    assert not since.nullable
    db.flush()
    assert _count(db) == 1
    with pytest.raises(uni_db.UniConstraintError, match="since"):
        _run(db, AB + "CREATE (a)-[:R {note: 'new'}]->(b)")
    _run(db, AB + "CREATE (a)-[:R {since: 1}]->(b)")
    assert _count(db) == 2


@pytest.mark.asyncio
async def test_async_builder_edge_property_is_not_null():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("P")
        .property("name", "string")
        .done()
        .edge_type("R", ["P"], ["P"])
        .property("since", "int64")
        .apply()
    )
    session = db.session()
    tx = await session.tx()
    await tx.execute("CREATE (:P {name: 'a'}), (:P {name: 'b'})")
    await tx.commit()
    tx = await session.tx()
    with pytest.raises(uni_db.UniConstraintError, match="since"):
        await tx.execute(AB + "CREATE (a)-[:R]->(b)")
    await tx.rollback()
