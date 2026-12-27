# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Bulk ingest honours auto-embedding, vector dimensions and per-kind index deferral.

The bulk writer and the streaming appender run auto-embedding as a Cypher
``CREATE`` does, so a label whose vector index has an embedding config needs
the embedding runtime: with none configured the insert raises instead of
storing a NULL vector. (Python cannot register a mock model, so the filled
vector itself is covered by the Rust suite, ``bulk_autoembed.rs``.)
"""

import pytest

import uni_db


def _schema(db):
    (
        db.schema()
        .label("Doc")
        .property("title", "string")
        .property("content", "string")
        .vector("emb", 4)
        .index(
            "emb",
            {
                "type": "vector",
                "algorithm": "flat",
                "embedding": {
                    "alias": "embed/missing",
                    "source_properties": ["content"],
                },
            },
        )
        .done()
        .label("Item")
        .property("title", "string")
        .vector("vec", 4)
        .index("vec", {"type": "vector", "algorithm": "flat"})
        .index("title", "btree")
        .done()
        .apply()
    )


@pytest.fixture
def db():
    db = uni_db.UniBuilder.temporary().build()
    _schema(db)
    return db


@pytest.fixture
async def async_db():
    db = await uni_db.AsyncUni.temporary()
    await (
        db.schema()
        .label("Doc")
        .property("title", "string")
        .property("content", "string")
        .vector("emb", 4)
        .index(
            "emb",
            {
                "type": "vector",
                "algorithm": "flat",
                "embedding": {
                    "alias": "embed/missing",
                    "source_properties": ["content"],
                },
            },
        )
        .done()
        .apply()
    )
    return db


def _count(session, label):
    return session.query(f"MATCH (n:{label}) RETURN count(n) AS n")[0]["n"]


def test_bulk_writer_auto_embed_requires_runtime(db):
    session = db.session()
    tx = session.tx()
    writer = tx.bulk_writer().build()
    with pytest.raises(Exception, match="runtime not configured"):
        writer.insert_vertices("Doc", [{"title": "t", "content": "a b c"}])
    writer.commit()
    tx.commit()
    assert _count(session, "Doc") == 0


def test_appender_auto_embed_requires_runtime(db):
    session = db.session()
    tx = session.tx()
    appender = tx.appender("Doc")
    appender.append({"title": "t", "content": "a b c"})
    with pytest.raises(Exception, match="runtime not configured"):
        appender.finish()
    tx.rollback()
    assert _count(session, "Doc") == 0


def test_bulk_writer_explicit_vector_needs_no_runtime(db):
    session = db.session()
    tx = session.tx()
    writer = tx.bulk_writer().build()
    writer.insert_vertices(
        "Doc", [{"title": "t", "content": "a b c", "emb": [0.5, 0.5, 0.5, 0.5]}]
    )
    writer.commit()
    tx.commit()
    rows = session.query("MATCH (d:Doc) RETURN d.emb AS e")
    assert [round(x, 3) for x in rows[0]["e"]] == [0.5, 0.5, 0.5, 0.5]


def test_bulk_writer_checks_dims_without_constraint_validation(db):
    tx = db.session().tx()
    writer = tx.bulk_writer().validate_constraints(False).build()
    with pytest.raises(Exception, match="dimension"):
        writer.insert_vertices("Item", [{"title": "t", "vec": [1.0, 2.0, 3.0]}])


@pytest.mark.parametrize(
    ("configure", "pending"),
    [
        (lambda b: b, False),
        (lambda b: b.defer_vector_indexes(True), True),
        (lambda b: b.defer_scalar_indexes(True), True),
        (lambda b: b.async_indexes(True), True),
        (
            lambda b: (
                b.async_indexes(True)
                .defer_vector_indexes(False)
                .defer_scalar_indexes(False)
            ),
            False,
        ),
    ],
)
def test_bulk_writer_defer_flags(db, configure, pending):
    tx = db.session().tx()
    writer = configure(tx.bulk_writer()).build()
    writer.insert_vertices(
        "Item", [{"title": f"t{i}", "vec": [float(i + 1)] * 4} for i in range(5)]
    )
    stats = writer.commit()
    tx.commit()
    assert stats.indexes_pending is pending
    assert bool(stats.index_task_ids) is pending


def test_appender_defer_vector_indexes(db):
    tx = db.session().tx()
    appender = tx.appender_builder("Item").defer_vector_indexes(True).build()
    for i in range(5):
        appender.append({"title": f"t{i}", "vec": [float(i + 1)] * 4})
    stats = appender.finish()
    tx.commit()
    assert stats.indexes_pending is True


@pytest.mark.asyncio
async def test_async_bulk_writer_auto_embed_requires_runtime(async_db):
    session = async_db.session()
    tx = await session.tx()
    writer = await tx.bulk_writer().build()
    with pytest.raises(Exception, match="runtime not configured"):
        await writer.insert_vertices("Doc", [{"title": "t", "content": "a b c"}])
    await writer.commit()
    await tx.commit()
    rows = await session.query("MATCH (n:Doc) RETURN count(n) AS n")
    assert rows[0]["n"] == 0


@pytest.mark.asyncio
async def test_async_appender_auto_embed_requires_runtime(async_db):
    session = async_db.session()
    tx = await session.tx()
    appender = await tx.appender("Doc")
    await appender.append({"title": "t", "content": "a b c"})
    with pytest.raises(Exception, match="runtime not configured"):
        await appender.finish()
    await tx.rollback()


@pytest.mark.asyncio
async def test_async_bulk_writer_defer_vector_indexes(async_db):
    session = async_db.session()
    tx = await session.tx()
    writer = await tx.bulk_writer().defer_vector_indexes(True).build()
    await writer.insert_vertices(
        "Doc", [{"title": "t", "content": "x", "emb": [1.0, 1.0, 1.0, 1.0]}]
    )
    stats = await writer.commit()
    await tx.commit()
    assert stats.indexes_pending is True
