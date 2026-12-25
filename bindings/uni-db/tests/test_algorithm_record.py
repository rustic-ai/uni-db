"""A guest algorithm that returns one row of strings (#376)."""

import pytest

import uni_db

GRANTS = ["Algorithm", "GraphCompute", "HostQuery"]
GRAPH = "{nodeLabels: ['Node'], edgeTypes: ['LINKS']}"
PACKET = 'check\npoint \\n é😀 "q"'

RHAI = """
fn uni_manifest() {
    #{ id: "t.record", version: "0.1.0", determinism: "pure",
       algorithms: [
           #{ name: "result", args: [], yields: ["packet:string"] },
           #{ name: "echo", args: ["string"], yields: ["packet:string"] },
           #{ name: "number", args: [], yields: ["packet:string"] },
       ] }
}
fn result(gc) { return "checkpoint"; }
fn echo(gc, s) { s }
fn number(gc) { 7 }
"""

MIXED = """
fn uni_manifest() {
    #{ id: "t.mixed", version: "0.1.0",
       algorithms: [#{ name: "m", args: [], yields: ["nodeId:int", "packet:string"] }] }
}
fn m(gc) { "x" }
"""

PYTHON = """
db.set_plugin_id("t.pyrecord")
db.set_version("0.1.0")

@db.algorithm("echo", args=["string"], yields=["packet:string", "size:string"])
def echo(gc, s):
    return {"size": str(len(s)), "packet": s}
"""

NODES = "CREATE (:Node {name: 'A'})-[:LINKS]->(:Node {name: 'B'}), (:Node {name: 'C'})"


def test_the_plugin_of_the_issue_loads():
    db = uni_db.Uni.in_memory()
    try:
        outcome = db.load_rhai_plugin(
            """
            fn uni_manifest() {
                #{id:"probe.record", version:"0.1.0", determinism:"pure",
                  algorithms:[#{name:"result", args:[], yields:["packet:string"]}]}
            }
            fn result(gc) { return "checkpoint"; }
            """,
            grants=GRANTS,
        )
        assert outcome["algorithms_registered"] == ["probe.record.result"]
    finally:
        db.shutdown()


@pytest.fixture
def db():
    database = uni_db.Uni.in_memory()
    database.schema().label("Node").property("name", "string").done().edge_type(
        "LINKS", ["Node"], ["Node"]
    ).done().apply()
    tx = database.session().tx()
    tx.execute(NODES)
    tx.commit()
    yield database
    database.shutdown()


def test_one_row_of_text_per_call(db):
    db.load_rhai_plugin(RHAI, grants=GRANTS)
    session = db.session()
    rows = session.query(f"CALL t.record.result({GRAPH}) YIELD packet RETURN packet")
    assert [r["packet"] for r in rows] == ["checkpoint"]
    rows = session.query(
        f"UNWIND $inputs AS s CALL t.record.echo(s, {GRAPH}) YIELD packet "
        "RETURN packet ORDER BY packet",
        {"inputs": ["a", PACKET]},
    )
    assert [r["packet"] for r in rows] == ["a", PACKET]


def test_a_create_in_the_same_transaction_stores_it(db):
    db.load_rhai_plugin(RHAI, grants=GRANTS)
    tx = db.session().tx()
    tx.execute(
        f"CALL t.record.result({GRAPH}) YIELD packet CREATE (:Packet {{body: packet}})"
    )
    tx.commit()
    rows = db.session().query("MATCH (p:Packet) RETURN p.body AS body")
    assert [r["body"] for r in rows] == ["checkpoint"]


def test_a_result_that_is_no_string_is_refused(db):
    db.load_rhai_plugin(RHAI, grants=GRANTS)
    with pytest.raises(uni_db.UniError, match="declares the string columns packet"):
        db.session().query(f"CALL t.record.number({GRAPH}) YIELD packet RETURN packet")


def test_strings_do_not_mix_with_vertex_columns(db):
    with pytest.raises(uni_db.UniError, match="mixed record and vertex output"):
        db.load_rhai_plugin(MIXED, grants=GRANTS)


def test_a_python_algorithm_returns_a_dict(db):
    session = db.session()
    db.load_python_plugin(PYTHON, "t.pyrecord", grants=GRANTS)
    rows = session.query(
        f"CALL t.pyrecord.echo($s, {GRAPH}) YIELD packet, size RETURN packet, size",
        {"s": PACKET},
    )
    assert [(r["packet"], r["size"]) for r in rows] == [(PACKET, str(len(PACKET)))]


@pytest.mark.asyncio
async def test_the_async_api_gets_the_same_row():
    db = await uni_db.AsyncUni.in_memory()
    try:
        await (
            db.schema()
            .label("Node")
            .property("name", "string")
            .done()
            .edge_type("LINKS", ["Node"], ["Node"])
            .done()
            .apply()
        )
        session = db.session()
        tx = await session.tx()
        await tx.execute(NODES)
        await tx.commit()
        await db.load_rhai_plugin(RHAI, grants=GRANTS)
        rows = await session.query(
            f"CALL t.record.echo($s, {GRAPH}) YIELD packet RETURN packet", {"s": PACKET}
        )
        assert [r["packet"] for r in rows] == [PACKET]
    finally:
        await db.shutdown()
