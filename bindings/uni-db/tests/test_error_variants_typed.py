"""Every engine error reaches Python as its own exception class.

Seven error kinds used to fall through the conversion's catch-all and surface
as the bare ``UniError``, so a caller could only match them by message text.
The conversion now names every engine error; a new one fails to compile until
it is mapped. The ones Python can trigger are raised for real here; the others
(trigger veto, authentication, authorization) have no Python entry point and
are checked for their place in the hierarchy.
"""

import pytest

import uni_db

GC_RUNAWAY = """
db.set_plugin_id("ai.example.runaway")
db.set_version("0.1.0")

@db.algorithm("burn", args=["int"], yields=["nodeId:int", "score:float"])
def burn(gc, source):
    g = gc.graph()
    while True:
        gc.free(gc.degrees(g, "out"))
"""


def test_a_statement_after_a_failed_one_is_rollback_only(empty_db):
    session = empty_db.session()
    tx = session.tx()
    try:
        tx.execute("RETURN 1 / 'x'")
    except uni_db.UniError:
        pass
    try:
        tx.execute("RETURN 1")
        raise AssertionError("a poisoned transaction must refuse further statements")
    except uni_db.UniTransactionRollbackOnlyError as e:
        assert isinstance(e, uni_db.UniTransactionError)
    finally:
        tx.rollback()


def test_an_invalid_fork_name_is_typed(empty_db):
    session = empty_db.session()
    try:
        session.fork("").build()
        raise AssertionError("an empty fork name must be refused")
    except uni_db.UniForkNameInvalidError as e:
        assert isinstance(e, uni_db.UniInvalidArgumentError)
        assert e.reason


def test_a_write_to_an_ephemeral_node_is_typed(empty_db):
    session = empty_db.session()
    tx = session.tx()
    try:
        tx.execute("CALL uni.create.vNode(['Tmp'], {}) YIELD node SET node.x = 1")
        raise AssertionError("an ephemeral node is return-only")
    except uni_db.UniEphemeralWriteError as e:
        assert e.kind == "node"
        assert isinstance(e.id, int)
    finally:
        tx.rollback()


def test_a_runaway_guest_algorithm_is_typed(empty_db):
    (
        empty_db.schema()
        .label("Node")
        .done()
        .edge_type("LINKS", ["Node"], ["Node"])
        .done()
        .apply()
    )
    session = empty_db.session()
    tx = session.tx()
    tx.execute("CREATE (:Node)-[:LINKS]->(:Node)")
    tx.commit()
    vid = session.query("MATCH (n:Node) RETURN id(n) AS v LIMIT 1")[0]["v"]
    session.load_python_plugin(
        GC_RUNAWAY,
        "ai.example.runaway",
        grants=["Algorithm", "GraphCompute", "HostQuery"],
    )
    try:
        session.query(
            f"CALL ai.example.runaway.burn({vid}, "
            "{nodeLabels: ['Node'], edgeTypes: ['LINKS']}) YIELD nodeId RETURN nodeId"
        )
        raise AssertionError("a guest that never stops must exhaust its budget")
    except uni_db.UniGraphComputeIncompleteError as e:
        assert e.reason in {"exhausted", "iteration_limit", "timeout"}
        assert e.algorithm.endswith("burn")
        assert e.work_budget >= e.work_charged or e.reason != "exhausted"


def raised(call):
    """The class of the error `call` raises."""
    try:
        call()
    except uni_db.UniError as error:
        return type(error)
    raise AssertionError("no error")


DECLARED_TWICE = [
    (
        "CALL uni.schema.createEdgeType('NEXT', ['Doc'], ['Doc'], {})",
        uni_db.UniEdgeTypeAlreadyExistsError,
    ),
    (
        "CREATE EDGE TYPE NEXT (w INT) FROM Doc TO Doc",
        uni_db.UniEdgeTypeAlreadyExistsError,
    ),
    ("CALL uni.schema.createLabel('Doc', {})", uni_db.UniLabelAlreadyExistsError),
    ("CREATE LABEL Doc (k INT)", uni_db.UniLabelAlreadyExistsError),
    ("CALL uni.schema.dropIndex('gone')", uni_db.UniIndexNotFoundError),
    ("DROP INDEX gone", uni_db.UniIndexNotFoundError),
    (
        "CALL uni.schema.createEdgeType('LAST', ['Doc'], ['Doc'], {indexes: []})",
        uni_db.UniInvalidArgumentError,
    ),
]


def test_what_a_declaration_refuses_is_typed(empty_db):
    session = empty_db.session()
    session.run("CREATE LABEL Doc (k INT)")
    session.run("CREATE EDGE TYPE NEXT (w INT) FROM Doc TO Doc")
    for statement, expected in DECLARED_TWICE:
        assert raised(lambda: session.run(statement)) is expected, statement
    compaction = empty_db.compaction()
    assert raised(lambda: compaction.compact("Gone")) is uni_db.UniLabelNotFoundError
    assert raised(lambda: compaction.compact("next")) is uni_db.UniEdgeTypeNotFoundError


@pytest.mark.asyncio
async def test_what_a_declaration_refuses_is_typed_async(async_empty_db):
    session = async_empty_db.session()
    await session.run("CREATE LABEL Doc (k INT)")
    await session.run("CREATE EDGE TYPE NEXT (w INT) FROM Doc TO Doc")
    for statement, expected in DECLARED_TWICE:
        with pytest.raises(uni_db.UniError) as caught:
            await session.run(statement)
        assert caught.type is expected, statement
    with pytest.raises(uni_db.UniLabelNotFoundError):
        await async_empty_db.compaction().compact("Gone")


def test_the_errors_python_cannot_trigger_have_their_classes():
    assert issubclass(uni_db.UniTriggerRejectedError, uni_db.UniError)
    assert issubclass(uni_db.UniAuthenticationError, uni_db.UniError)
    assert issubclass(
        uni_db.UniAuthorizationDeniedError, uni_db.UniPermissionDeniedError
    )


def test_the_bulk_and_fork_refusals_have_their_classes():
    # No Python entry point raises these today: a bulk load is blocked only by
    # a synchronous before-trigger, which only a Rust `TriggerPlugin` can
    # register (a declared trigger is always after-commit); every backend a
    # Python database opens can stage a load; the fork-write gate is gone.
    # Each still has its own class, so the conversion has no base-class arm.
    assert issubclass(uni_db.UniBulkLoadBlockedByTriggerError, uni_db.UniError)
    assert issubclass(uni_db.UniBulkLoadUnsupportedError, uni_db.UniError)
    assert issubclass(uni_db.UniForkWritesNotYetSupportedError, uni_db.UniError)
