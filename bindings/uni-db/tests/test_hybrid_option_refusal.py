# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Search and ``similar_to`` options: a key the call does not read raises
``UniInvalidArgumentError`` instead of being dropped."""

import pytest

import uni_db

SEARCH = (
    "CALL uni.search('Doc', {vector: 'embedding', fts: 'content'}, 'zebra', "
    "[1.0, 0.0], 5, null, OPTS) YIELD node RETURN node.title AS title"
)


def _db():
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("Doc").property("title", "string").property(
        "content", "string"
    ).vector("embedding", 2).done().apply()
    tx = db.session().tx()
    tx.execute(
        "CREATE (:Doc {title: 'a', content: 'zebra stripes', embedding: [1.0, 0.0]})"
    )
    tx.commit()
    return db


def test_search_weights_without_method_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="weights"):
        db.session().query(SEARCH.replace("OPTS", "{weights: [0.7, 0.3]}"))


def test_search_unknown_method_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="weigthed"):
        db.session().query(SEARCH.replace("OPTS", "{method: 'weigthed'}"))


def test_similar_to_k_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="'k'"):
        db.session().query(
            "MATCH (d:Doc) RETURN similar_to(d.embedding, [1.0, 0.0], {k: 30}) AS s"
        )


@pytest.mark.asyncio
async def test_async_search_unknown_key_is_invalid_argument():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("Doc")
        .property("title", "string")
        .property("content", "string")
        .vector("embedding", 2)
        .done()
        .apply()
    )
    session = db.session()
    tx = await session.tx()
    await tx.execute(
        "CREATE (:Doc {title: 'a', content: 'zebra stripes', embedding: [1.0, 0.0]})"
    )
    await tx.commit()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="over_fetch"):
        await session.query(SEARCH.replace("OPTS", "{over_fetch: 0}"))


def test_search_positional_k_of_the_wrong_type_is_refused_at_planning():
    # A literal whose type never converts to the declared one is refused at
    # planning under the plugin-boundary contract, as for every procedure.
    db = _db()
    with pytest.raises(uni_db.UniParseError, match=r"InvalidArgumentType.*\(`k`\)"):
        db.session().query(
            "CALL uni.search('Doc', 'content', 'zebra', null, 'five') "
            "YIELD node RETURN node"
        )


def test_search_positional_k_out_of_range_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="'k'"):
        db.session().query(
            "CALL uni.search('Doc', 'content', 'zebra', null, -1) YIELD node RETURN node"
        )


def test_search_unread_query_text_is_invalid_argument():
    db = _db()
    with pytest.raises(uni_db.UniInvalidArgumentError, match="query_text"):
        db.session().query(
            "CALL uni.search('Doc', {vector: 'embedding'}, 'zebra', [1.0, 0.0], 5) "
            "YIELD node RETURN node"
        )
    # null: the vector alone decides.
    rows = db.session().query(
        "CALL uni.search('Doc', {vector: 'embedding'}, null, [1.0, 0.0], 5) "
        "YIELD node RETURN node.title AS title"
    )
    assert [r["title"] for r in rows] == ["a"]
