# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Statements prepared in a transaction obey its state, sync and async.

The handle outlives the transaction it was prepared in, so executing it after
the end must raise instead of reporting a write that is then lost, and a failed
execution must refuse the commit.
"""

from __future__ import annotations

import threading

import pytest

import uni_db

WRITE = "UNWIND range(1, 100) AS i CREATE (:N {k: i})"
# Fails on its third row, after two writes.
HALF = "UNWIND [1, 1, 0] AS d CREATE (:N {k: 1 / d})"
COUNT = "MATCH (n:N) RETURN count(n) AS c"


def _count(session) -> int:
    return session.query(COUNT)[0]["c"]


def _prepare(tx, kind, text):
    return tx.prepare(text) if kind == "cypher" else tx.prepare_locy(text)


@pytest.mark.parametrize("kind", ["cypher", "locy"])
@pytest.mark.parametrize("end", ["commit", "rollback"])
def test_execute_after_the_end_raises(kind, end):
    db = uni_db.Uni.temporary()  # kept: dropping it closes the handle
    session = db.session()
    tx = session.tx()
    prepared = _prepare(tx, kind, WRITE)
    getattr(tx, end)()
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        prepared.execute()
    assert _count(session) == 0


@pytest.mark.parametrize("kind", ["cypher", "locy"])
def test_a_failed_execution_refuses_the_commit(kind):
    db = uni_db.Uni.temporary()  # kept: dropping it closes the handle
    session = db.session()
    tx = session.tx()
    with pytest.raises(uni_db.UniError):
        _prepare(tx, kind, HALF).execute()
    with pytest.raises(uni_db.UniTransactionRollbackOnlyError):
        tx.commit()
    assert _count(session) == 0


def test_a_commit_racing_an_execution_on_another_thread():
    for _ in range(20):
        db = uni_db.Uni.temporary()  # kept: dropping it closes the handle
        session = db.session()
        tx = session.tx()
        prepared = tx.prepare(WRITE)
        started = threading.Event()
        outcome = []

        def run(prepared=prepared, started=started, outcome=outcome):
            started.set()
            try:
                prepared.execute()
                outcome.append("ok")
            except uni_db.UniTransactionAlreadyCompletedError:
                outcome.append("refused")

        thread = threading.Thread(target=run)
        thread.start()
        started.wait()
        tx.commit()
        thread.join()
        assert _count(session) == (100 if outcome == ["ok"] else 0), outcome


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cypher", "locy"])
@pytest.mark.parametrize("end", ["commit", "rollback"])
async def test_async_execute_after_the_end_raises(kind, end):
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    tx = await session.tx()
    prepared = await _prepare(tx, kind, WRITE)
    await getattr(tx, end)()
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        prepared.execute()
    assert (await session.query(COUNT))[0]["c"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["cypher", "locy"])
async def test_async_a_failed_execution_refuses_the_commit(kind):
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    tx = await session.tx()
    prepared = await _prepare(tx, kind, HALF)
    with pytest.raises(uni_db.UniError):
        prepared.execute()
    with pytest.raises(uni_db.UniTransactionRollbackOnlyError):
        await tx.commit()
    assert (await session.query(COUNT))[0]["c"] == 0


def test_a_failed_append_refuses_the_load():
    db = uni_db.Uni.temporary()
    db.schema().label("P").property("k", "int").apply()
    session = db.session()
    tx = session.tx()
    appender = tx.appender_builder("P").batch_size(2).build()
    appender.append({"k": 1})
    with pytest.raises(uni_db.UniConstraintError):
        appender.append({})
    with pytest.raises(uni_db.UniBulkLoadFailedError) as refused:
        appender.finish()
    assert "NOT NULL" in refused.value.reason
    assert refused.value.load_id
    tx.rollback()
    assert session.query("MATCH (n:P) RETURN count(n) AS c")[0]["c"] == 0
