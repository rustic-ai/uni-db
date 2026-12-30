# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A second thread uses an object while a call on it runs.

The first call is held inside a Python callback (a scalar function or a commit
hook) until the test releases it, so events decide the order. Where the second
call may only be made while the first one still runs, but itself has to wait for
its end, the test releases the first call and makes the second one without
giving up the interpreter lock in between (``no_thread_switch``): whichever way
the second call is written, it starts before the first one can go on.

The last part is about calls that come from inside such a callback. They must
not wait: what they wait for may be waiting for the callback.
"""

import asyncio
import ctypes
import errno
import os
import sys
import threading
from contextlib import contextmanager

import pytest

import uni_db

# A hang is a failure, not a stuck test run. No result depends on it.
WATCHDOG = 60.0

BLOCKING_QUERY = "UNWIND range(1, 5) AS i RETURN held.fn.block(i) AS v"
BLOCKING_PROGRAM = (
    "CREATE RULE r AS MATCH (n:N) YIELD KEY held.fn.block(n.v) AS v\nQUERY r RETURN v"
)


class Gate:
    """A Python callback that stops its first caller until ``open`` is set."""

    def __init__(self):
        self.armed = False
        self.reached = threading.Event()
        self.open = threading.Event()

    def pass_through(self, value):
        if self.armed:
            self.reached.set()
            assert self.open.wait(WATCHDOG), "the test never opened the gate"
        return value

    def before_commit(self, _ctx):
        """The session hook of the same name."""
        self.pass_through(None)


class Call:
    """A call in a thread of its own."""

    def __init__(self, function):
        self._value = None
        self._error = None

        def run():
            try:
                self._value = function()
            except BaseException as error:  # a panic is a BaseException
                self._error = error

        self._thread = threading.Thread(target=run, daemon=True)
        self._thread.start()

    def end(self):
        self._thread.join(WATCHDOG)
        assert not self._thread.is_alive(), "the call never returned"

    def result(self):
        self.end()
        if self._error is not None:
            raise self._error
        return self._value

    def error(self):
        self.end()
        return self._error


@contextmanager
def held(gate, function):
    """``function`` runs in another thread and stands at the gate."""
    gate.armed = True
    call = Call(function)
    try:
        if not gate.reached.wait(WATCHDOG):
            call.result()
            raise AssertionError("the call never reached the gate")
        yield call
    finally:
        gate.open.set()
        call.end()


@pytest.fixture
def gate():
    gate = Gate()
    yield gate
    gate.open.set()


@pytest.fixture
def db():
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("N").property("v", "int").done().apply()
    with db.session().tx() as tx:
        tx.execute("UNWIND range(1, 3) AS i CREATE (:N {v: i})")
        tx.commit()
    return db


@pytest.fixture
def session(db, gate):
    session = db.session()
    session.scalar_fn("block", args=["int"], returns="int")(gate.pass_through)
    session.finalize_plugin("held.fn", version="0.1.0")
    return session


@pytest.fixture
def no_thread_switch():
    """A thread keeps the interpreter lock until it waits or returns from C.

    The interpreter asks a running thread for its lock only after this
    interval, so nothing can run between two statements that do not wait.
    """
    before = sys.getswitchinterval()
    sys.setswitchinterval(1000.0)
    yield
    sys.setswitchinterval(before)


def values(rows):
    return [row["v"] for row in rows]


def count(db):
    return db.session().query("MATCH (n:N) RETURN count(n) AS c")[0]["c"]


# ---------------------------------------------------------------------------
# Session
# ---------------------------------------------------------------------------

SESSION_CALLS = {
    "query": lambda s: s.query(BLOCKING_QUERY),
    "run": lambda s: s.run(BLOCKING_QUERY),
    "query_with": lambda s: s.query_with(BLOCKING_QUERY).fetch_all(),
    "locy": lambda s: s.locy(BLOCKING_PROGRAM),
}


@pytest.mark.parametrize("name", SESSION_CALLS)
def test_session_cancel_interrupts_a_call_of_another_thread(session, gate, name):
    with held(gate, lambda: SESSION_CALLS[name](session)) as call:
        session.cancel()
        gate.open.set()
        assert isinstance(call.error(), uni_db.UniCancelledError)
    # The session stays usable.
    assert values(session.query("RETURN 1 AS v")) == [1]


@pytest.mark.parametrize("name", SESSION_CALLS)
def test_the_session_token_interrupts_a_call_of_another_thread(session, gate, name):
    """Control: the way that never needed the session object."""
    with held(gate, lambda: SESSION_CALLS[name](session)) as call:
        session.cancellation_token().cancel()
        gate.open.set()
        assert isinstance(call.error(), uni_db.UniCancelledError)


def test_leaving_a_session_block_cancels_a_call_of_another_thread(session, gate):
    with pytest.raises(ValueError, match="the body failed"):
        with session:
            with held(gate, lambda: session.query(BLOCKING_QUERY)) as call:
                # Left while the call still stands at the gate.
                session.__exit__(None, None, None)
                gate.open.set()
                assert isinstance(call.error(), uni_db.UniCancelledError)
            raise ValueError("the body failed")


def test_other_session_calls_run_beside_a_query(session, gate, db):
    """Control: they share the session."""
    with held(gate, lambda: session.query(BLOCKING_QUERY)) as call:
        assert values(session.query("RETURN 1 AS v")) == [1]
        assert values(session.query_with("RETURN 1 AS v").fetch_all()) == [1]
        with session.tx() as tx:
            tx.execute("CREATE (:N {v: 4})")
            tx.commit()
        assert not session.is_pinned()
        gate.open.set()
        assert values(call.result()) == [1, 2, 3, 4, 5]
    assert count(db) == 4


@pytest.mark.parametrize(
    "change",
    [
        lambda s: s.add_hook("h", object()),
        lambda s: s.clear_hooks(),
        lambda s: s.pin_to_timestamp(4e9),
        lambda s: s.refresh(),
    ],
    ids=["add_hook", "clear_hooks", "pin_to_timestamp", "refresh"],
)
def test_the_session_is_not_changed_under_a_running_query(session, gate, change):
    """Refused, not awaited: a callback of the query itself might ask."""
    session.add_hook("kept", object())
    with held(gate, lambda: session.query(BLOCKING_QUERY)) as call:
        with pytest.raises(RuntimeError):
            change(session)
        gate.open.set()
        assert values(call.result()) == [1, 2, 3, 4, 5]
    assert session.list_hooks() == ["kept"]
    assert not session.is_pinned()


@contextmanager
def pinning(path):
    """A session that another thread is pinning to a snapshot.

    The snapshot's manifest is replaced by a named pipe. ``open(2)`` for
    writing succeeds only once the pinning thread has opened it for reading,
    that is, inside ``pin_to_version``. It is called through ``PyDLL``, which
    keeps the interpreter lock: the pinning thread needs that lock to return,
    so with ``no_thread_switch`` the pin lasts until this thread waits.
    """
    db = uni_db.UniBuilder.open(str(path)).build()
    with db.session().tx() as tx:
        tx.execute("CREATE (:N {v: 1})")
        tx.commit()
    db.flush()
    snapshot = db.create_snapshot("pinned")
    (manifest,) = path.glob(f"**/manifests/{snapshot}.json")
    manifest.unlink()
    os.mkfifo(manifest)

    session = db.session()
    call = Call(lambda: session.pin_to_version(snapshot))
    libc = ctypes.PyDLL(None, use_errno=True)
    retry = threading.Event()
    name = os.fsencode(manifest)
    while (pipe := libc.open(name, os.O_WRONLY | os.O_NONBLOCK)) < 0:
        assert ctypes.get_errno() == errno.ENXIO, os.strerror(ctypes.get_errno())
        assert call._thread.is_alive(), call.error()
        retry.wait(0.001)  # gives the interpreter lock to the other thread
    try:
        yield session
    finally:
        os.close(pipe)
        # The manifest reads as an empty file.
        assert isinstance(call.error(), uni_db.UniError)


SESSION_BUILDERS = {
    "query_with.fetch_all": lambda s: s.query_with("RETURN 1 AS v").fetch_all(),
    "query_with.cursor": lambda s: s.query_with("RETURN 1 AS v").cursor(),
    "query_with.explain": lambda s: s.query_with("RETURN 1 AS v").explain(),
    "query_with.profile": lambda s: s.query_with("RETURN 1 AS v").profile(),
    "locy_with.run": lambda s: s.locy_with(BLOCKING_PROGRAM).run(),
    "locy_with.explain": lambda s: s.locy_with(BLOCKING_PROGRAM).explain(),
    "locy_with.profile": lambda s: s.locy_with(BLOCKING_PROGRAM).profile(),
    "tx_with.start": lambda s: s.tx_with().start(),
}


@pytest.mark.skipif(
    not hasattr(os, "mkfifo"),
    reason="a named pipe holds the pin, and os.mkfifo does not exist here",
)
@pytest.mark.parametrize("name", ["query", *SESSION_BUILDERS])
def test_a_call_while_the_session_is_pinned_is_an_exception(
    tmp_path, no_thread_switch, name
):
    """Not a panic, which ``except Exception`` does not catch.

    ``query`` is the control: a plain method was refused properly.
    """
    call = SESSION_BUILDERS.get(name, lambda s: s.query("RETURN 1 AS v"))
    with pinning(tmp_path) as session:
        with pytest.raises(RuntimeError):
            call(session)


# ---------------------------------------------------------------------------
# Transaction: a statement runs in another thread
# ---------------------------------------------------------------------------


def test_leaving_a_transaction_block_ends_a_statement_of_another_thread(
    session, gate, db, no_thread_switch
):
    """The body's own error arrives, and the transaction is rolled back."""
    with pytest.raises(ValueError, match="the body failed"):
        with session.tx() as tx:
            tx.execute("CREATE (:N {v: 9})")
            gate.armed = True
            call = Call(lambda: tx.query(BLOCKING_QUERY))
            assert gate.reached.wait(WATCHDOG)
            gate.open.set()
            raise ValueError("the body failed")
    assert isinstance(call.error(), uni_db.UniCancelledError)
    assert tx.is_completed()
    # The write context is free, and nothing of the transaction is stored.
    with session.tx() as following:
        following.execute("CREATE (:N {v: 10})")
        following.commit()
    assert count(db) == 4


def test_transaction_cancel_interrupts_a_statement_of_another_thread(session, gate):
    """Control."""
    with session.tx() as tx:
        with held(gate, lambda: tx.query(BLOCKING_QUERY)) as call:
            tx.cancel()
            gate.open.set()
            assert isinstance(call.error(), uni_db.UniCancelledError)


@pytest.mark.parametrize("end", ["commit", "rollback"])
def test_a_transaction_is_not_ended_under_a_running_statement(session, gate, db, end):
    """Refused in words, and the transaction goes on as if not asked."""
    with session.tx() as tx:
        tx.execute("CREATE (:N {v: 9})")
        with held(gate, lambda: tx.query(BLOCKING_QUERY)) as call:
            with pytest.raises(RuntimeError, match="statement .* still running"):
                getattr(tx, end)()
            assert not tx.is_completed()
            gate.open.set()
            assert values(call.result()) == [1, 2, 3, 4, 5]
        getattr(tx, end)()
    assert count(db) == (4 if end == "commit" else 3)


# ---------------------------------------------------------------------------
# Transaction: another thread commits
# ---------------------------------------------------------------------------

DERIVING_PROGRAM = (
    "CREATE RULE linked AS MATCH (a:N), (b:N) WHERE a.v = 1 AND b.v = 2 "
    "DERIVE (a)-[:LINKED]->(b)\nDERIVE linked"
)

TRANSACTION_CALLS = {
    "id": lambda tx: tx.id(),
    "is_dirty": lambda tx: tx.is_dirty(),
    "cancel": lambda tx: tx.cancel(),
    "query": lambda tx: tx.query("RETURN 1 AS v"),
    "execute": lambda tx: tx.execute("CREATE (:N {v: 8})"),
    "query_with.fetch_all": lambda tx: tx.query_with("RETURN 1 AS v").fetch_all(),
    "query_with.execute": lambda tx: tx.query_with("RETURN 1 AS v").execute(),
    "query_with.cursor": lambda tx: tx.query_with("RETURN 1 AS v").cursor(),
    "query_with.profile": lambda tx: tx.query_with("RETURN 1 AS v").profile(),
    "execute_with.run": lambda tx: tx.execute_with("CREATE (:N {v: 8})").run(),
    "execute_with.profile": lambda tx: tx.execute_with("CREATE (:N {v: 8})").profile(),
    "locy_with.run": lambda tx: tx.locy_with(BLOCKING_PROGRAM).run(),
    "locy_with.profile": lambda tx: tx.locy_with(BLOCKING_PROGRAM).profile(),
    "bulk_writer.build": lambda tx: tx.bulk_writer().build(),
    "appender_builder.build": lambda tx: tx.appender_builder("N").build(),
    "commit": lambda tx: tx.commit(),
    "rollback": lambda tx: tx.rollback(),
}


@pytest.fixture
def written_tx(session, gate):
    """A transaction with one write, whose commit stops at the gate."""
    session.add_hook("gate", gate)
    tx = session.tx()
    tx.execute("CREATE (:N {v: 9})")
    return tx


@pytest.mark.parametrize("name", TRANSACTION_CALLS)
def test_a_transaction_being_committed_takes_no_more_calls(written_tx, gate, db, name):
    """It says so with its own error; the builders panicked."""
    with held(gate, written_tx.commit) as call:
        with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
            TRANSACTION_CALLS[name](written_tx)
        gate.open.set()
        call.result()
    assert count(db) == 4


def test_derived_facts_are_not_applied_to_a_transaction_being_committed(
    session, written_tx, gate
):
    derived = session.locy(DERIVING_PROGRAM).derived_fact_set
    applying = written_tx.apply_with(derived).allow_stale()
    with held(gate, written_tx.commit) as call:
        with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
            applying.run()
        gate.open.set()
        call.result()


@pytest.mark.parametrize("way", ["apply", "apply_with"])
def test_a_refused_apply_leaves_the_facts_to_the_next_transaction(session, db, way):
    """They were taken out before the transaction was looked at."""
    derived = session.locy(DERIVING_PROGRAM).derived_fact_set
    ended = session.tx()
    ended.rollback()
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        getattr(ended, way)(derived)
    with session.tx() as tx:
        tx.apply(derived)
        tx.commit()
    linked = db.session().query("MATCH ()-[r:LINKED]->() RETURN count(r) AS c")
    assert linked[0]["c"] == 1


@pytest.mark.parametrize("name", sorted(set(TRANSACTION_CALLS) - {"commit"}))
def test_calls_on_an_ended_transaction_name_it_in_their_error(session, name):
    """The builders raised a plain ``RuntimeError``, unlike the async ones."""
    tx = session.tx()
    tx.commit()
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        TRANSACTION_CALLS[name](tx)


def test_is_completed_answers_while_another_thread_commits(written_tx, gate):
    with held(gate, written_tx.commit) as call:
        assert isinstance(written_tx.is_completed(), bool)
        gate.open.set()
        call.result()
    assert written_tx.is_completed()


def test_leaving_a_transaction_block_while_another_thread_commits(
    session, gate, no_thread_switch
):
    """The caller gets the body's error."""
    session.add_hook("gate", gate)
    with pytest.raises(ValueError, match="the body failed"):
        with session.tx() as tx:
            tx.execute("CREATE (:N {v: 9})")
            gate.armed = True
            call = Call(tx.commit)
            assert gate.reached.wait(WATCHDOG)
            gate.open.set()
            raise ValueError("the body failed")
    call.end()
    assert tx.is_completed()


# ---------------------------------------------------------------------------
# Cursor: a second reader waits for its turn
# ---------------------------------------------------------------------------


@pytest.fixture
def cursor(session):
    return session.query_with(BLOCKING_QUERY).cursor()


def test_two_threads_reading_one_cursor_see_each_row_once(
    cursor, gate, no_thread_switch
):
    """``None`` means there are no more rows, and four were left."""
    with held(gate, cursor.fetch_one) as call:
        gate.open.set()
        second = cursor.fetch_one()
        first = call.result()
    assert second is not None
    assert (first["v"], second["v"]) == (1, 2)
    assert values(cursor.fetch_all()) == [3, 4, 5]
    assert cursor.fetch_one() is None


@pytest.mark.parametrize("read", ["fetch_all", "fetch_many", "iterate"])
def test_the_rest_of_a_cursor_is_read_after_the_running_call(
    cursor, gate, no_thread_switch, read
):
    with held(gate, cursor.fetch_one) as call:
        gate.open.set()
        if read == "fetch_all":
            rest = cursor.fetch_all()
        elif read == "fetch_many":
            rest = cursor.fetch_many(10)
        else:
            rest = list(cursor)
        first = call.result()
    assert first["v"] == 1
    assert values(rest) == [2, 3, 4, 5]


def test_a_cursor_closed_during_a_read_stays_closed(cursor, gate, no_thread_switch):
    with held(gate, cursor.fetch_one) as call:
        gate.open.set()
        cursor.close()
        call.end()
    assert cursor.fetch_all() == []


def test_a_closed_cursor_has_no_rows(cursor):
    """Control: nobody reads while it is closed."""
    cursor.close()
    assert cursor.fetch_all() == []


# ---------------------------------------------------------------------------
# Async cursor and commit stream
# ---------------------------------------------------------------------------


async def turn_of_the_runtime(db):
    """Two round trips through the runtime that runs the awaitables.

    Gives what was called before the time to start. That it has started, and
    waits, cannot be seen from Python: a waiting reader calls nothing. A test
    that uses this is right in either order; it only finds the old fault in
    the order that this makes all but certain.
    """
    for _ in range(2):
        await db.session().query("RETURN 1 AS v")


@pytest.fixture
async def async_db():
    return await uni_db.AsyncUni.temporary()


async def test_two_tasks_reading_one_cursor_see_each_row_once(async_db, gate):
    session = async_db.session()
    session.scalar_fn("block", args=["int"], returns="int")(gate.pass_through)
    await session.finalize_plugin("held.fn", version="0.1.0")
    cursor = await session.query_with(BLOCKING_QUERY).cursor()
    gate.armed = True
    first = asyncio.ensure_future(cursor.fetch_many(2))
    assert await asyncio.to_thread(gate.reached.wait, WATCHDOG)
    second = asyncio.ensure_future(cursor.fetch_one())
    await turn_of_the_runtime(async_db)
    gate.open.set()
    async with asyncio.timeout(WATCHDOG):
        rows = [*await first, await second, *await cursor.fetch_all()]
    assert None not in rows, "no more rows, though some were left"
    assert sorted(values(rows)) == [1, 2, 3, 4, 5]


def test_two_threads_reading_one_commit_stream_get_a_commit_each(session):
    """The second reader was told that the stream had ended.

    That both readers wait before the first commit cannot be seen from Python;
    the test is right in either order.
    """
    stream = session.watch()
    readers = [Call(lambda: next(stream)) for _ in range(2)]
    for v in (4, 5):
        with session.tx() as tx:
            tx.execute("CREATE (:N {v: $v})", {"v": v})
            tx.commit()
    versions = {reader.result().version for reader in readers}
    assert len(versions) == 2


async def test_closing_a_commit_stream_ends_a_waiting_reader(async_db):
    """``close()`` waited for the next commit, which may never come."""
    stream = await async_db.session().watch()
    reader = asyncio.ensure_future(anext(stream))
    await turn_of_the_runtime(async_db)
    async with asyncio.timeout(WATCHDOG):
        await stream.close()
    async with asyncio.timeout(WATCHDOG):
        with pytest.raises(StopAsyncIteration):
            await reader
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


async def test_a_closed_commit_stream_has_no_more_items(async_db):
    """Control: nobody reads while it is closed."""
    stream = await async_db.session().watch()
    await stream.close()
    with pytest.raises(StopAsyncIteration):
        await anext(stream)


async def test_a_refused_async_apply_leaves_the_facts_to_the_next_transaction(async_db):
    """As for the sync transaction, by both ways and by both of the builder."""
    await async_db.schema().label("N").property("v", "int").apply()
    session = async_db.session()
    async with await session.tx() as tx:
        await tx.execute("UNWIND range(1, 3) AS i CREATE (:N {v: i})")
        await tx.commit()
    derived = (await session.locy(DERIVING_PROGRAM)).derived_fact_set
    ended = await session.tx()
    await ended.rollback()
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        await ended.apply(derived)
    with pytest.raises(uni_db.UniTransactionAlreadyCompletedError):
        await ended.apply_with(derived).run()
    async with await session.tx() as tx:
        await tx.apply_with(derived).run()
        with pytest.raises(RuntimeError, match="already consumed"):
            await tx.apply(derived)
        await tx.commit()
    linked = await session.query("MATCH ()-[r:LINKED]->() RETURN count(r) AS c")
    assert linked[0]["c"] == 1


# ---------------------------------------------------------------------------
# Calls from inside a Python callback do not wait
# ---------------------------------------------------------------------------


class Inside:
    """A Python callback that makes one call the first time it runs."""

    def __init__(self):
        self.call = None
        self.outcome = None

    def __call__(self, value=None):
        call, self.call = self.call, None
        if call is not None:
            try:
                self.outcome = ("returned", call())
            except BaseException as error:  # a panic is a BaseException
                self.outcome = ("raised", error)
        return value

    def refused(self):
        """The call got a proper exception, which says why."""
        how, what = self.outcome
        assert how == "raised", what
        assert isinstance(what, RuntimeError), repr(what)
        assert "callback" in str(what)


@pytest.fixture
def inside():
    return Inside()


@pytest.fixture
def calling(db, inside):
    """A session with a plugin whose functions make the call."""
    session = db.session()
    session.scalar_fn("scalar", args=["int"], returns="int")(inside)

    @session.aggregate_fn("aggregate", args=["int"], returns="int")
    class Sum:
        @staticmethod
        def init():
            return 0

        @staticmethod
        def accumulate(state, value):
            return state + inside(value)

        @staticmethod
        def merge(left, right):
            return left + right

        @staticmethod
        def finalize(state):
            return state

    @session.procedure("procedure", args=[], yields=["int"])
    def procedure():
        return [{"col0": inside(1)}]

    @session.procedure("generator", args=[], yields=["int"])
    def generator():
        yield {"col0": inside(1)}

    session.finalize_plugin("calling.fn", version="0.1.0")
    return session


CALLING_QUERY = "UNWIND range(1, 5) AS i RETURN calling.fn.scalar(i) AS v"

ENDS = {
    "exit": lambda tx: tx.__exit__(None, None, None),
    "commit": lambda tx: tx.commit(),
    "rollback": lambda tx: tx.rollback(),
}


@pytest.mark.parametrize("end", ENDS)
def test_a_transaction_is_not_ended_from_a_function_of_its_statement(
    calling, inside, db, end
):
    """Leaving the block waited for the statement that ran the function."""
    tx = calling.tx()
    tx.execute("CREATE (:N {v: 9})")
    inside.call = lambda: ENDS[end](tx)
    result = Call(lambda: tx.query(CALLING_QUERY)).result()
    inside.refused()
    # Nothing has changed: neither the statement nor the transaction.
    assert values(result) == [1, 2, 3, 4, 5]
    assert not tx.is_completed()
    tx.commit()
    assert count(db) == 4


@pytest.mark.parametrize("end", ENDS)
def test_a_transaction_is_not_ended_from_a_hook_of_its_statement(
    db, session, inside, end
):
    """An ``after_query`` hook belongs to the statement, too."""

    class Hook:
        def after_query(self, _ctx, _metrics):
            inside()

    session.add_hook("calling", Hook())
    tx = session.tx()
    tx.execute("CREATE (:N {v: 9})")
    inside.call = lambda: ENDS[end](tx)
    assert values(Call(lambda: tx.query("RETURN 1 AS v")).result()) == [1]
    inside.refused()
    tx.commit()
    assert count(db) == 4


@pytest.mark.parametrize("end", ENDS)
def test_a_transaction_is_not_ended_from_a_classifier_of_its_program(
    db, session, inside, end
):
    """A classifier runs on another thread than the statement's caller."""
    threads = []

    def score(rows):
        threads.append(threading.get_ident())
        inside()
        return [0.7 for _ in rows]

    config = uni_db.LocyConfig()
    config.register_classifier("scorer", score)
    tx = session.tx()
    tx.execute("CREATE (:N {v: 9})")
    inside.call = lambda: ENDS[end](tx)

    def run():
        return threading.get_ident(), tx.locy_with(SCORING_PROGRAM).with_config(
            config
        ).run()

    caller, result = Call(run).result()
    inside.refused()
    assert caller not in threads
    assert len(result.rows()) == 4
    tx.commit()
    assert count(db) == 4


SCORING_PROGRAM = """CREATE MODEL scorer AS
 INPUT (n) FEATURES n.v OUTPUT PROB p
 USING xervo('local/constant-v1') VERSION 'constant-v1'
CREATE RULE scored AS MATCH (n:N) YIELD KEY n, scorer(n.v) AS p PROB
QUERY scored RETURN n.v AS v, p"""

CURSOR_CALLS = {
    "fetch_one": lambda c: c.fetch_one(),
    "fetch_many": lambda c: c.fetch_many(2),
    "fetch_all": lambda c: c.fetch_all(),
    "next": lambda c: next(c),
    "close": lambda c: c.close(),
    "exit": lambda c: c.__exit__(None, None, None),
}


@pytest.mark.parametrize("name", CURSOR_CALLS)
def test_a_cursor_is_not_used_from_a_function_of_its_query(calling, inside, name):
    cursor = calling.query_with(CALLING_QUERY).cursor()
    inside.call = lambda: CURSOR_CALLS[name](cursor)
    rows = Call(cursor.fetch_all).result()
    inside.refused()
    assert values(rows) == [1, 2, 3, 4, 5]


def run_hooked(name):
    def run(db, inside):
        session = db.session()
        hook = type("Hook", (), {name: lambda _self, *_args: inside()})()
        session.add_hook("calling", hook)
        with session.tx() as tx:
            tx.execute("CREATE (:N {v: 9})")
            tx.commit()

    return run


def run_bulk_load(db, inside):
    with db.session().tx() as tx:
        writer = tx.bulk_writer().batch_size(1).on_progress(inside).build()
        writer.insert_vertices("N", [{"v": 1}, {"v": 2}])
        writer.commit()
        tx.commit()


def run_classifier(db, inside):
    config = uni_db.LocyConfig()
    config.register_classifier("scorer", lambda rows: [inside(0.7) for _ in rows])
    db.session().locy_with(SCORING_PROGRAM).with_config(config).run()


CALLBACKS = {
    "scalar": CALLING_QUERY,
    "aggregate": "MATCH (n:N) RETURN calling.fn.aggregate(n.v) AS v",
    "procedure": "CALL calling.fn.procedure() YIELD col0 RETURN col0",
    "generator": "CALL calling.fn.generator() YIELD col0 RETURN col0",
    "before_query": run_hooked("before_query"),
    "after_query": run_hooked("after_query"),
    "before_commit": run_hooked("before_commit"),
    "after_commit": run_hooked("after_commit"),
    "on_progress": run_bulk_load,
    "classifier": run_classifier,
}


@pytest.mark.parametrize("name", CALLBACKS)
def test_no_callback_waits_for_a_cursor_that_another_thread_reads(
    db, calling, inside, cursor, gate, name
):
    """Each way into Python counts. It cannot tell whose statement it waits for."""
    run = CALLBACKS[name]
    inside.call = cursor.fetch_one
    with held(gate, cursor.fetch_all) as reading:
        if isinstance(run, str):
            Call(lambda: calling.query(run)).result()
        else:
            Call(lambda: run(db, inside)).result()
        inside.refused()
        gate.open.set()
        assert values(reading.result()) == [1, 2, 3, 4, 5]


def test_a_callback_closes_a_cursor_that_nobody_reads(calling, inside):
    """Control: only waiting is refused."""
    cursor = calling.query_with("RETURN 1 AS v").cursor()
    inside.call = cursor.close
    assert values(Call(lambda: calling.query(CALLING_QUERY)).result()) == [
        1,
        2,
        3,
        4,
        5,
    ]
    assert inside.outcome == ("returned", None)
    assert cursor.fetch_all() == []


def test_a_callback_leaves_a_transaction_that_runs_nothing(calling, inside, db):
    """Control."""
    tx = calling.tx()
    tx.execute("CREATE (:N {v: 9})")
    inside.call = lambda: tx.__exit__(None, None, None)
    Call(lambda: calling.query(CALLING_QUERY)).result()
    assert inside.outcome == ("returned", False)
    assert tx.is_completed()
    assert count(db) == 3


def test_a_hook_does_not_wait_for_a_commit_stream_that_is_being_read(session, inside):
    """The reader waits for the commit that waits for the hook.

    That the reader waits already cannot be seen from Python. If it does not,
    the hook's call ends with the error for a blocking call inside a statement,
    so only that it does not hang holds in either order.
    """

    class Hook:
        def before_commit(self, _ctx):
            inside()

    stream = session.watch()
    session.add_hook("calling", Hook())
    tx = session.tx()
    tx.execute("CREATE (:N {v: 9})")
    reading = Call(lambda: next(stream))
    inside.call = lambda: next(stream)
    committed = Call(tx.commit).result()
    assert inside.outcome[0] == "raised"
    assert reading.result().version == committed.version


# The same, async. The callback runs the awaitable in an event loop of its own.

ASYNC_ENDS = {
    "exit": lambda tx: tx.__aexit__(None, None, None),
    "commit": lambda tx: tx.commit(),
    "rollback": lambda tx: tx.rollback(),
}

ASYNC_CURSOR_CALLS = {
    "fetch_one": lambda c: c.fetch_one(),
    "fetch_many": lambda c: c.fetch_many(2),
    "fetch_all": lambda c: c.fetch_all(),
    "next": lambda c: anext(c),
    "close": lambda c: c.close(),
    "exit": lambda c: c.__aexit__(None, None, None),
}


def awaited(make):
    """A call that awaits what ``make`` returns, as a callback has to."""

    async def main():
        return await make()

    return lambda: asyncio.run(main())


@pytest.fixture
async def async_calling(async_db, inside):
    session = async_db.session()
    session.scalar_fn("scalar", args=["int"], returns="int")(inside)
    await session.finalize_plugin("calling.fn", version="0.1.0")
    return session


@pytest.mark.parametrize("end", ASYNC_ENDS)
async def test_an_async_transaction_is_not_ended_from_its_statement(
    async_calling, inside, end
):
    """A refused commit must not happen after all, once the statement is over."""
    tx = await async_calling.tx()
    await tx.execute("CREATE (:N {v: 9})")
    inside.call = awaited(lambda: ASYNC_ENDS[end](tx))
    async with asyncio.timeout(WATCHDOG):
        result = await tx.query(CALLING_QUERY)
        inside.refused()
        assert values(result) == [1, 2, 3, 4, 5]
        assert not await tx.is_completed()
        await tx.commit()


@pytest.mark.parametrize("name", ASYNC_CURSOR_CALLS)
async def test_an_async_cursor_is_not_used_from_its_query(async_calling, inside, name):
    cursor = await async_calling.query_with(CALLING_QUERY).cursor()
    inside.call = awaited(lambda: ASYNC_CURSOR_CALLS[name](cursor))
    async with asyncio.timeout(WATCHDOG):
        rows = await cursor.fetch_all()
    inside.refused()
    assert values(rows) == [1, 2, 3, 4, 5]


async def test_an_async_hook_does_not_wait_for_a_stream_that_is_being_read(
    async_db, inside
):
    """In either order the call ends with an error; see the sync test."""

    class Hook:
        def before_commit(self, _ctx):
            inside()

    session = async_db.session()
    stream = await session.watch()
    await session.add_hook("calling", Hook())
    reading = asyncio.ensure_future(anext(stream))
    await turn_of_the_runtime(async_db)
    tx = await session.tx()
    await tx.execute("CREATE (:N {v: 9})")
    inside.call = awaited(lambda: anext(stream))
    async with asyncio.timeout(WATCHDOG):
        await tx.commit()
        assert inside.outcome[0] == "raised"
        # In the other order the failed call has taken the first commit.
        async with await session.tx() as second:
            await second.execute("CREATE (:N {v: 10})")
            await second.commit()
        assert await reading is not None
