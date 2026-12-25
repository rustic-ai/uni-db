# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A session's hooks run once for every statement and see how it ended."""

from __future__ import annotations

import sys

import pytest

import uni_db

READ = "MATCH (n:Item) RETURN n.v AS v"
WRITE = "CREATE (:Item {v: 2})"
FAILS = "MATCH (n:Item) RETURN 1 / (n.v - n.v) AS v"
LOCY = "CREATE RULE r AS MATCH (n:Item) YIELD KEY n.v AS v\nQUERY r RETURN v"


class Recorder:
    """Records the calls of the query and commit hooks."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def before_query(self, ctx) -> None:
        self.calls.append(("before", ctx["query_text"], ctx["params"]))

    def after_query(self, ctx, metrics) -> None:
        self.calls.append(("after", ctx["query_text"], ctx["outcome"]))
        assert metrics.total_time_ms >= 0

    def after_commit(self, ctx, result) -> None:
        self.calls.append(("commit", ctx["mutation_count"], result.version))

    def take(self) -> list[tuple]:
        calls, self.calls = self.calls, []
        return calls


def once(text: str, outcome: str = "completed", params: dict | None = None):
    return [("before", text, params or {}), ("after", text, outcome)]


@pytest.fixture
def session():
    db = uni_db.Uni.temporary()
    session = db.session()
    with session.tx() as tx:
        tx.execute("CREATE (:Item {v: 1})")
        tx.commit()
    # The database stays open for as long as the test runs.
    yield session
    session.clear_hooks()
    db.shutdown()


@pytest.fixture
def unraisable(monkeypatch):
    """The exceptions nothing could be told of."""
    seen: list[BaseException] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda u: seen.append(u.exc_value))
    return seen


def test_hooks_run_once_for_each_statement(session):
    hook = Recorder()
    session.add_hook("recorder", hook)

    session.query(READ)
    assert hook.take() == once(READ)
    session.query("RETURN $x AS x", {"x": 1})
    assert hook.take() == once("RETURN $x AS x", params={"x": 1})
    session.query_with(READ).profile()
    assert hook.take() == once(READ)
    session.locy(LOCY)
    assert hook.take() == once(LOCY)

    tx = session.tx()
    tx.query(READ)
    assert hook.take() == once(READ)
    tx.execute(WRITE)
    assert hook.take() == once(WRITE)
    tx.commit()
    [(kind, mutations, version)] = hook.take()
    assert kind == "commit"
    assert mutations > 0
    assert version > 0


def test_a_hook_is_told_that_a_statement_failed(session):
    hook = Recorder()
    session.add_hook("recorder", hook)
    with pytest.raises(uni_db.UniError):
        session.query(FAILS)
    assert hook.take() == once(FAILS, "failed")


def test_a_hook_that_raises_refuses_the_statement(session):
    class Refuses:
        def before_query(self, ctx):
            raise ValueError("refused by the test")

    session.add_hook("refuses", Refuses())
    with pytest.raises(uni_db.UniHookRejectedError, match="refused by the test"):
        session.query(READ)
    with session.tx() as tx:
        with pytest.raises(uni_db.UniHookRejectedError):
            tx.execute(WRITE)
        tx.rollback()

    # A refusal leaves the session as it was.
    assert session.remove_hook("refuses")
    assert len(session.query(READ)) == 1
    with session.tx() as tx:
        tx.execute(WRITE)
        tx.commit()
    assert len(session.query(READ)) == 2


def test_an_after_hook_may_take_the_context_alone(session, unraisable):
    seen = []

    class Short:
        def after_query(self, ctx):
            seen.append(ctx["query_text"])

        def after_commit(self, ctx):
            seen.append("commit")

    session.add_hook("short", Short())
    with session.tx() as tx:
        tx.execute(WRITE)
        tx.commit()
    assert seen == [WRITE, "commit"]
    assert unraisable == []


def test_an_after_hook_that_raises_is_called_once(session, unraisable):
    calls = []

    class Raises:
        def after_query(self, *args):
            calls.append(len(args))
            raise ValueError("raised by the test")

    session.add_hook("raises", Raises())
    assert len(session.query(READ)) == 1
    assert calls == [2]
    assert [str(e) for e in unraisable] == ["raised by the test"]


async def test_hooks_of_an_async_session():
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    hook = Recorder()
    await session.add_hook("recorder", hook)
    await session.query(READ)
    assert hook.take() == once(READ)
    with pytest.raises(uni_db.UniError):
        await session.query("MATCH (n RETURN n")
    assert hook.take() == once("MATCH (n RETURN n", "failed")
