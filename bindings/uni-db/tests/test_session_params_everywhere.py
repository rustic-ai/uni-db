# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Every statement of a session reads the session's parameters.

A transaction of the session and its prepared statements did not: the statement
failed as if the parameter was missing, and the transaction could only be rolled
back.
"""

import pytest

import uni_db

READ = "MATCH (n:N) WHERE n.tenant = $session.tenant RETURN n.v AS v"
PROGRAM = (
    "CREATE RULE r AS MATCH (n:N) WHERE n.tenant = $session.tenant "
    "YIELD KEY n, n.v AS v\nQUERY r RETURN v"
)
SEED = "CREATE (:N {v: 1, tenant: 'A'}), (:N {v: 2, tenant: 'B'})"
WRITE = "CREATE (:W {tenant: $session.tenant})"
WRITTEN = "MATCH (w:W) WHERE w.tenant = $session.tenant RETURN count(w) AS v"
OTHER = {"session": {"tenant": "B"}}


def values(rows):
    return [row["v"] for row in rows]


def test_session_routes():
    db = uni_db.Uni.in_memory()
    session = db.session()
    with session.tx() as tx:
        tx.execute(SEED)
        tx.commit()
    session.params().set("tenant", "A")

    assert values(session.query(READ)) == [1]
    assert values(session.query(READ, params=OTHER)) == [2]
    assert values(session.query_with(READ).fetch_all()) == [1]
    assert values(session.prepare(READ).execute()) == [1]
    assert values(session.locy(PROGRAM).rows()) == [1]
    assert values(session.locy(PROGRAM, params=OTHER).rows()) == [2]
    assert values(session.prepare_locy(PROGRAM).execute().rows()) == [1]


def test_transaction_routes():
    db = uni_db.Uni.in_memory()
    session = db.session()
    session.params().set("tenant", "A")
    with session.tx() as tx:
        tx.execute(SEED)
        assert values(tx.query(READ)) == [1]
        assert values(tx.query(READ, params=OTHER)) == [2]
        assert values(tx.query_with(READ).fetch_all()) == [1]
        assert values(tx.prepare(READ).execute()) == [1]
        assert values(tx.locy(PROGRAM).rows()) == [1]
        tx.execute(WRITE)
        tx.execute_with(WRITE).run()

        # The transaction began before the change; its next statement sees it.
        session.params().set("tenant", "B")
        assert values(tx.query(READ)) == [2]
        session.params().set("tenant", "A")
        tx.commit()
    assert values(session.query(WRITTEN)) == [2]


def test_a_session_parameter_that_is_no_dict_is_refused():
    session = uni_db.Uni.in_memory().session()
    echo = "RETURN $session AS v"
    assert values(session.query(echo, params={"session": 7})) == [7]
    session.params().set("tenant", "A")
    with pytest.raises(uni_db.UniInvalidArgumentError, match="session"):
        session.query(echo, params={"session": 7})
    with session.tx() as tx:
        with pytest.raises(uni_db.UniInvalidArgumentError, match="session"):
            tx.query(echo, params={"session": 7})
        tx.rollback()


@pytest.mark.asyncio
async def test_async_session_routes():
    db = await uni_db.AsyncUni.in_memory()
    session = db.session()
    tx = await session.tx()
    await tx.execute(SEED)
    await tx.commit()
    session.params().set("tenant", "A")

    assert values(await session.query(READ)) == [1]
    assert values(await session.query(READ, params=OTHER)) == [2]
    assert values(await session.query_with(READ).fetch_all()) == [1]
    prepared = await session.prepare(READ)
    assert values(prepared.execute()) == [1]
    assert values((await session.locy(PROGRAM)).rows()) == [1]
    program = await session.prepare_locy(PROGRAM)
    assert values(program.execute().rows()) == [1]


@pytest.mark.asyncio
async def test_async_transaction_routes():
    db = await uni_db.AsyncUni.in_memory()
    session = db.session()
    session.params().set("tenant", "A")
    tx = await session.tx()
    await tx.execute(SEED)
    assert values(await tx.query(READ)) == [1]
    assert values(await tx.query(READ, params=OTHER)) == [2]
    assert values(await tx.query_with(READ).fetch_all()) == [1]
    assert values((await tx.prepare(READ)).execute()) == [1]
    assert values((await tx.locy(PROGRAM)).rows()) == [1]
    await tx.execute(WRITE)
    session.params().set("tenant", "B")
    assert values(await tx.query(READ)) == [2]
    session.params().set("tenant", "A")
    await tx.commit()
    assert values(await session.query(WRITTEN)) == [1]
