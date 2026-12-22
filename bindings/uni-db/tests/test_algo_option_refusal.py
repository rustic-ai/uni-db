# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""`uni.algo.*` option maps: an unknown or unsupported key raises UniInvalidArgumentError."""

import pytest

import uni_db

GRAPH = "{nodeLabels: ['N'], edgeTypes: ['E']}"


def _db():
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("N").property("name", "string").done().edge_type(
        "E", ["N"], ["N"]
    ).done().apply()
    tx = db.session().tx()
    tx.execute("CREATE (:N {name: 'a'})-[:E]->(:N {name: 'b'})")
    tx.commit()
    return db


def test_unknown_config_key_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        db.session().query(
            f"CALL uni.algo.pageRank({GRAPH}, {{dampingFactr: 0.5}}) "
            "YIELD nodeId RETURN nodeId"
        )


def test_label_propagation_write_is_refused():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="read-only"):
        db.session().query(
            f"CALL uni.algo.labelPropagation({GRAPH}, {{write: true}}) "
            "YIELD nodeId RETURN nodeId"
        )


def test_unknown_graph_ref_key_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="relTypes"):
        db.session().query(
            "CALL uni.algo.pageRank({nodeLabels: ['N'], relTypes: ['E']}, {}) "
            "YIELD nodeId RETURN nodeId"
        )


def test_negative_integer_option_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="'k'"):
        db.session().query(
            f"CALL uni.algo.kCore({GRAPH}, {{k: -1}}) YIELD nodeId RETURN nodeId"
        )


@pytest.mark.asyncio
async def test_async_unknown_config_key_is_invalid_argument():
    db = await uni_db.AsyncUni.temporary()
    await db.schema().label("N").done().edge_type("E", ["N"], ["N"]).done().apply()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="dampingFactr"):
        await db.session().query(
            f"CALL uni.algo.pageRank({GRAPH}, {{dampingFactr: 0.5}}) "
            "YIELD nodeId RETURN nodeId"
        )
