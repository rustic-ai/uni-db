"""A statement ``uni.periodic.iterate`` runs keeps its error kind in Python.

Each batch of ``uni.periodic.iterate`` is a statement of its own; its error
used to come back as text inside the procedure's error, so Python saw the
bare query error instead of the kind the same statement raises when run
directly. The engine now carries the batch's error as the cause of the
procedure's, and the binding maps the recovered kind.

An authorization denial is the case the change was made for, but no Python
entry point installs an authorization policy; the engine-side test
(`typed_error_boundaries_periodic_iterate_keeps_authorization_denied`)
covers it, and these tests cover the Python half with kinds Python can raise.
"""

import pytest

import uni_db

DRIVER = "MATCH (i:Item) RETURN i.id AS id"
NOT_NULL_BATCH = "CREATE (:Person {age: id})"
# Double quotes inside: the batch is itself a single-quoted string literal.
BAD_OPTION_BATCH = (
    'CALL uni.algo.pageRank({nodeLabels: ["N"], edgeTypes: ["E"]}, '
    "{dampingFactr: 0.5}) YIELD nodeId CREATE (:Seen {id: id, node: nodeId})"
)


def _iterate(batch):
    return (
        f"CALL uni.periodic.iterate('{DRIVER}', '{batch}', "
        "'{\"batchSize\": 2}') YIELD batches RETURN batches"
    )


def _seed(db):
    (
        db.schema()
        .label("Person")
        .property("name", "string")
        .done()
        .label("N")
        .property("name", "string")
        .done()
        .edge_type("E", ["N"], ["N"])
        .apply()
    )
    tx = db.session().tx()
    tx.execute(
        "UNWIND range(1, 3) AS i CREATE (:Item {id: i}) "
        "WITH count(*) AS c CREATE (:N {name: 'a'})-[:E]->(:N {name: 'b'})"
    )
    tx.commit()


def test_a_not_null_violation_in_a_batch_is_a_constraint_error():
    db = uni_db.Uni.in_memory()
    _seed(db)
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        db.session().run(_iterate(NOT_NULL_BATCH))


def test_an_unknown_option_in_a_batch_is_an_invalid_argument_error():
    db = uni_db.Uni.in_memory()
    _seed(db)
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        db.session().run(_iterate(BAD_OPTION_BATCH))


@pytest.mark.asyncio
async def test_async_a_not_null_violation_in_a_batch_is_a_constraint_error():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("Person")
        .property("name", "string")
        .done()
        .label("Item")
        .property_nullable("id", "int64")
        .apply()
    )
    session = db.session()
    tx = await session.tx()
    await tx.execute("UNWIND range(1, 3) AS i CREATE (:Item {id: i})")
    await tx.commit()
    with pytest.raises(uni_db.UniConstraintError, match="name"):
        await session.run(_iterate(NOT_NULL_BATCH))
