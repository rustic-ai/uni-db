# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""User properties named like entity fields, and COPY TO, from Python.

A property called ``label``, ``labels``, ``type`` or ``properties`` is an
ordinary property: it appears in ``Node.properties`` / ``Edge.properties``,
dict access and ``keys()``, while ``.labels`` / ``.type`` / ``.properties``
stay the entity's own fields. ``COPY ... TO`` writes the same property set
``properties()`` returns.
"""

import csv

import pytest

import uni_db

COLLIDING = ["label", "labels", "type", "properties"]
PROPS = {k: f"{k}-value" for k in COLLIDING} | {"name": "x"}
LITERAL = "{" + ", ".join(f"{k}: '{v}'" for k, v in PROPS.items()) + "}"


def _seed(db):
    schema = db.schema().label("D")
    for k in [*COLLIDING, "name"]:
        schema = schema.property_nullable(k, "string")
    edge = schema.done().edge_type("E", ["D"], ["D"])
    for k in [*COLLIDING, "name"]:
        edge = edge.property_nullable(k, "string")
    edge.apply()
    tx = db.session().tx()
    tx.execute(
        f"CREATE (:D {LITERAL})-[:E {LITERAL}]->(:D {LITERAL}), "
        f"(:S {LITERAL})-[:R {LITERAL}]->(:S {LITERAL})"
    )
    tx.commit()


@pytest.mark.parametrize("flush", [False, True], ids=["l0", "flushed"])
def test_colliding_property_names_reach_python(flush):
    db = uni_db.Uni.temporary()
    _seed(db)
    if flush:
        db.flush()
    session = db.session()
    for pattern, var, kind in [
        ("(n:D)", "n", uni_db.Node),
        ("(n:S)", "n", uni_db.Node),
        ("(:D)-[r:E]->(:D)", "r", uni_db.Edge),
        ("(:S)-[r:R]->(:S)", "r", uni_db.Edge),
    ]:
        row = session.query(
            f"MATCH {pattern} RETURN {var} AS e, properties({var}) AS p, "
            f"keys({var}) AS k, {var}.label AS l, {var}.type AS t LIMIT 1"
        )[0]
        entity = row["e"]
        assert isinstance(entity, kind)
        assert entity.properties == PROPS, pattern
        assert row["p"] == PROPS, pattern
        assert sorted(row["k"]) == sorted(PROPS), pattern
        assert row["l"] == "label-value"
        assert row["t"] == "type-value"
        for k, v in PROPS.items():
            assert entity[k] == v
            assert k in entity
        if kind is uni_db.Node:
            assert entity.labels in (["D"], ["S"])
        else:
            assert entity.type in ("E", "R")


def test_copy_to_csv_carries_undeclared_properties(tmp_path):
    db = uni_db.Uni.temporary()
    tx = db.session().tx()
    tx.execute("CREATE (:P {a: 1, label: 'l'}), (:P {b: 'two'})")
    tx.commit()
    out = tmp_path / "p.csv"
    tx = db.session().tx()
    tx.execute(f"COPY P TO '{out.as_posix()}'")
    tx.commit()
    with out.open() as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0].keys()) == ["_vid", "a", "b", "label"]
    got = sorted((r["a"], r["b"], r["label"]) for r in rows)
    assert got == [("", "two", ""), ("1", "", "l")]


@pytest.mark.parametrize("held", ["_vid", "_type", "overflow_json", "__key_x"])
def test_a_property_named_like_an_identity_is_a_property(held):
    """Only the end of such a name is an engine's; every route stores it."""
    name = f"a.{held}"
    db = uni_db.Uni.temporary()
    db.schema().label("D").property_nullable("id", "int64").apply()
    tx = db.session().tx()
    tx.execute("CREATE (n:D {id: 1}) SET n += $props", {"props": {name: 7}})
    tx.execute(f"CREATE (:D {{id: 2, `{name}`: 7}})")
    tx.commit()
    tx = db.session().tx()
    writer = tx.bulk_writer().build()
    writer.insert_vertices("D", [{"id": 3, name: 7}])
    writer.commit()
    tx.commit()
    for _ in range(2):
        rows = (
            db.session()
            .query(f"MATCH (n:D) RETURN n, n.`{name}` AS p, n.id AS id ORDER BY id")
            .rows
        )
        assert [(row["id"], row["p"]) for row in rows] == [(1, 7), (2, 7), (3, 7)]
        assert [row["n"].properties[name] for row in rows] == [7, 7, 7]
        db.flush()


def test_a_column_the_engine_computes_cannot_be_written():
    db = uni_db.Uni.temporary()
    tx = db.session().tx()
    tx.execute("CREATE LABEL User (id INT, email STRING)")
    tx.execute("CREATE INDEX lower_email FOR (u:User) ON (lower(u.email))")
    tx.commit()
    for name in ["_gen_LOWER_email", "__fde_i"]:
        row = {"id": 1, name: "forged"}
        tx = db.session().tx()
        with pytest.raises(uni_db.UniInvalidIdentifierError):
            tx.query("CREATE (n:User) SET n = $row", {"row": row})
        tx.rollback()
        tx = db.session().tx()
        writer = tx.bulk_writer().build()
        with pytest.raises(uni_db.UniInvalidIdentifierError):
            writer.insert_vertices("User", [row])
        writer.abort()
        tx.rollback()
    tx = db.session().tx()
    writer = tx.bulk_writer().build()
    writer.insert_vertices("User", [{"id": 1, "email": "A@X"}])
    writer.commit()
    tx.execute("MATCH (u:User) SET u += properties(u)")
    tx.commit()
    [row] = db.session().query("MATCH (u:User) RETURN keys(u) AS k")
    assert sorted(row["k"]) == ["email", "id"]
