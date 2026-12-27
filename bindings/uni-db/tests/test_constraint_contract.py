# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""The schema builder's ``unique`` and the typed constraint errors, sync and async.

``LabelBuilder.unique`` / ``EdgeTypeBuilder.unique`` declare an enforced UNIQUE
constraint in the same schema change as the rest of the batch; a batch whose
constraint the existing data already breaks records nothing. Violations,
including edge EXISTS constraints, raise ``UniConstraintError``.
"""

import pytest

import uni_db


def _run(db, cypher):
    tx = db.session().tx()
    tx.execute(cypher)
    tx.commit()


def _names(db):
    return sorted(c["name"] for c in db.session().query("SHOW CONSTRAINTS"))


def test_builder_unique_is_enforced_and_idempotent():
    db = uni_db.Uni.in_memory()

    def apply():
        (
            db.schema()
            .label("User")
            .property_nullable("email", "string")
            .unique("email")
            .done()
            .edge_type("FOLLOWS", ["User"], ["User"])
            .property_nullable("ref", "string")
            .unique(["ref"])
            .apply()
        )

    apply()
    apply()
    assert _names(db) == ["FOLLOWS_ref_unique", "User_email_unique"]
    _run(db, "CREATE (:User {email: 'e'})-[:FOLLOWS {ref: 'r'}]->(:User {email: 'f'})")
    with pytest.raises(uni_db.UniConstraintError):
        _run(db, "CREATE (:User {email: 'e'})")
    with pytest.raises(uni_db.UniConstraintError):
        _run(
            db,
            "MATCH (a:User {email: 'f'}), (b:User {email: 'e'}) "
            "CREATE (a)-[:FOLLOWS {ref: 'r'}]->(b)",
        )


def test_builder_unique_over_duplicates_records_nothing():
    db = uni_db.Uni.in_memory()
    _run(db, "CREATE (:User {email: 'e'}), (:User {email: 'e'})")
    with pytest.raises(uni_db.UniConstraintError):
        (
            db.schema()
            .label("User")
            .property_nullable("email", "string")
            .unique("email")
            .apply()
        )
    assert not db.label_exists("User")
    assert _names(db) == []


def test_builder_unique_rejects_an_empty_property_list():
    db = uni_db.Uni.in_memory()
    with pytest.raises(ValueError):
        db.schema().label("User").unique([])


def test_edge_exists_violation_is_typed():
    db = uni_db.Uni.in_memory()
    _run(db, "CREATE LABEL P (name STRING)")
    _run(db, "CREATE EDGE TYPE R (since INT) FROM P TO P")
    _run(db, "CREATE CONSTRAINT r_since ON ()-[r:R]-() ASSERT EXISTS(r.since)")
    with pytest.raises(uni_db.UniConstraintError):
        _run(db, "CREATE (:P {name: 'a'})-[:R]->(:P {name: 'b'})")


@pytest.mark.asyncio
async def test_async_builder_unique_is_enforced():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("User")
        .property_nullable("email", "string")
        .unique("email")
        .done()
        .edge_type("FOLLOWS", ["User"], ["User"])
        .property_nullable("ref", "string")
        .unique(["ref"])
        .apply()
    )
    session = db.session()
    tx = await session.tx()
    await tx.execute("CREATE (:User {email: 'e'})")
    await tx.commit()
    tx = await session.tx()
    with pytest.raises(uni_db.UniConstraintError):
        await tx.execute("CREATE (:User {email: 'e'})")
    await tx.rollback()


@pytest.mark.asyncio
async def test_async_builder_unique_over_duplicates_records_nothing():
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    tx = await session.tx()
    await tx.execute("CREATE (:User {email: 'e'}), (:User {email: 'e'})")
    await tx.commit()
    with pytest.raises(uni_db.UniConstraintError):
        await (
            db.schema()
            .label("User")
            .property_nullable("email", "string")
            .unique("email")
            .apply()
        )
    assert not await db.label_exists("User")
