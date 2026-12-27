# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A vector index declared over rows that exist already.

With no option, the index was given a PQ sub-vector count that storage refuses:
the statement reported success, nothing was built, and a cosine index ranked by
L2.
"""

import math

import pytest

import uni_db

DIMENSIONS = 20
ROWS = 300
QUERY = [1.0] + [0.0] * (DIMENSIONS - 1)
CREATE = "UNWIND $rows AS row CREATE (:Doc {k: row.k, emb: row.emb})"
DECLARE = "CREATE VECTOR INDEX doc_emb FOR (d:Doc) ON (d.emb)"
REFUSED = (
    "CREATE VECTOR INDEX bad FOR (d:Doc) ON (d.emb) "
    "OPTIONS {type: 'ivf_pq', sub_vectors: 16}"
)
NEAREST = (
    "CALL uni.vector.query('Doc', 'emb', $q, 5, null, null, "
    "{nprobes: 256, refine_factor: 60}) "
    "YIELD node, score RETURN node.k AS k ORDER BY score DESC"
)
INDEXES = "CALL uni.schema.indexes() YIELD name, state RETURN name, state"


def _rows():
    """Row k at a growing angle to QUERY; the ten nearest are the farthest by L2."""
    rows = []
    for k in range(ROWS):
        angle, length = 0.005 * k + (0.02 * k if k < 10 else 0.2), 1.0
        if k < 10:
            length = 10.0
        emb = [0.0] * DIMENSIONS
        emb[0] = length * math.cos(angle)
        emb[1 + k % (DIMENSIONS - 1)] = length * math.sin(angle)
        rows.append({"k": k, "emb": emb})
    return rows


def _check(created, indexes, nearest):
    assert "num_sub_vectors" in str(created.value)
    states = {row["name"]: row["state"] for row in indexes}
    assert states["doc_emb"] == "ONLINE"
    assert "bad" not in states, "a refused declaration is recorded"
    assert [row["k"] for row in nearest] == [0, 1, 2, 3, 4]


def test_default_index_over_existing_rows():
    db = uni_db.Uni.temporary()
    db.schema().label("Doc").property("k", "int").vector(
        "emb", DIMENSIONS
    ).done().apply()
    session = db.session()
    tx = session.tx()
    tx.execute(CREATE, {"rows": _rows()})
    tx.commit()
    db.flush()

    session.run(DECLARE)
    with pytest.raises(uni_db.UniError) as refused:
        session.run(REFUSED)
    _check(refused, session.query(INDEXES), session.query(NEAREST, {"q": QUERY}))
    db.compaction().compact("Doc")
    _check(refused, session.query(INDEXES), session.query(NEAREST, {"q": QUERY}))
    db.shutdown()


@pytest.mark.asyncio
async def test_default_index_over_existing_rows_async():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("Doc")
        .property("k", "int")
        .vector("emb", DIMENSIONS)
        .done()
        .apply()
    )
    session = db.session()
    tx = await session.tx()
    await tx.execute(CREATE, {"rows": _rows()})
    await tx.commit()
    await db.flush()

    await session.run(DECLARE)
    with pytest.raises(uni_db.UniError) as refused:
        await session.run(REFUSED)
    _check(
        refused,
        await session.query(INDEXES),
        await session.query(NEAREST, {"q": QUERY}),
    )
    await db.shutdown()
