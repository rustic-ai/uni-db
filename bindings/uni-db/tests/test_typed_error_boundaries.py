# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A typed engine error raised behind a boundary raises its own exception.

``uni.periodic.iterate`` runs its batches in sessions of its own, and a Locy
program runs Cypher commands through the Locy runtime. An error raised there
used to reach Python as ``UniQueryError`` carrying the inner error's text;
it now raises the class of the inner error, sync and async.
"""

import pytest

import uni_db

NATIVE = "{nodeLabels: ['N'], edgeTypes: ['E']}"
NATIVE_DQ = '{nodeLabels: ["N"], edgeTypes: ["E"]}'
BAD_OPTION = "{dampingFactr: 0.5}"

ITERATE_NOT_NULL = (
    "CALL uni.periodic.iterate('MATCH (i:Item) RETURN i.id AS id', "
    "'CREATE (:Person {age: id})', '{\"batchSize\": 2}') YIELD batches RETURN batches"
)
ITERATE_BAD_OPTION = (
    "CALL uni.periodic.iterate('MATCH (i:Item) RETURN i.id AS id', "
    f"'CALL uni.algo.pageRank({NATIVE_DQ}, {BAD_OPTION}) YIELD nodeId "
    "CREATE (:Seen {id: id, node: nodeId})', '{\"batchSize\": 2}') "
    "YIELD batches RETURN batches"
)
LOCY_NOT_NULL = "CREATE (:Person {age: 1})"
LOCY_BAD_OPTION = (
    f"CALL uni.algo.pageRank({NATIVE}, {BAD_OPTION}) YIELD nodeId RETURN nodeId"
)


def _declare(schema):
    return (
        schema.label("Person")
        .property("name", "string")
        .done()
        .label("N")
        .property("name", "string")
        .done()
        .edge_type("E", ["N"], ["N"])
    )


SEED = (
    "UNWIND range(1, 3) AS i CREATE (:Item {id: i}) "
    "WITH count(*) AS c CREATE (:N {name: 'a'})-[:E]->(:N {name: 'b'})"
)


@pytest.fixture
def db():
    db = uni_db.Uni.in_memory()
    _declare(db.schema()).apply()
    tx = db.session().tx()
    tx.execute(SEED)
    tx.commit()
    return db


def test_periodic_iterate_batch_constraint_violation(db):
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        db.session().tx().execute(ITERATE_NOT_NULL)


def test_periodic_iterate_batch_invalid_option(db):
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        db.session().tx().execute(ITERATE_BAD_OPTION)


def test_locy_command_constraint_violation(db):
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        db.session().tx().locy(LOCY_NOT_NULL)


def test_locy_command_invalid_option(db):
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        db.session().tx().locy(LOCY_BAD_OPTION)


async def test_async_boundaries_keep_the_exception_class():
    db = await uni_db.AsyncUni.temporary()
    await _declare(db.schema()).apply()
    tx = await db.session().tx()
    await tx.execute(SEED)
    await tx.commit()

    tx = await db.session().tx()
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        await tx.execute(ITERATE_NOT_NULL)
    tx = await db.session().tx()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        await tx.execute(ITERATE_BAD_OPTION)
    tx = await db.session().tx()
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        await tx.locy(LOCY_NOT_NULL)
    tx = await db.session().tx()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        await tx.locy(LOCY_BAD_OPTION)
