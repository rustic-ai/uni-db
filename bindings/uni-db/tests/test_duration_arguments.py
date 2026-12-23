# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Durations and sizes given by the caller are validated, never trusted.

A negative, NaN, infinite or huge number of seconds used to panic inside the
binding. Python sees a panic as `PanicException`, a `BaseException` that
`except Exception` does not catch. `fetch_many(n)` reserved memory for `n` rows
before reading any, so a large `n` aborted the process.
"""

import datetime as dt
import subprocess
import sys
import textwrap

import pytest

import uni_db

_RULE = "CREATE RULE r AS MATCH (n:X) YIELD KEY n"
_INVALID = [-1.0, float("nan"), float("inf"), float("-inf"), 1e30]

# Every setter that takes seconds, as `(object, method)` from a session `s` and
# a transaction `t`; the sync and async classes share the names.
_SETTERS = {
    "session-query": (lambda db, s, t: s.query_with("RETURN 1"), "timeout"),
    "session-locy": (lambda db, s, t: s.locy_with(_RULE), "timeout"),
    "transaction": (lambda db, s, t: s.tx_with(), "timeout"),
    "tx-query": (lambda db, s, t: t.query_with("RETURN 1"), "timeout"),
    "tx-execute": (lambda db, s, t: t.execute_with("CREATE (:X)"), "timeout"),
    "tx-locy": (lambda db, s, t: t.locy_with(_RULE), "timeout"),
    "template-query": (lambda db, s, t: db.session_template(), "query_timeout"),
    "template-tx": (lambda db, s, t: db.session_template(), "transaction_timeout"),
}


def _assert_refused(build, method, seconds):
    builder = build()
    with pytest.raises(ValueError, match="finite, non-negative"):
        getattr(builder, method)(seconds)
    # The refused value did not consume the builder.
    getattr(builder, method)(5.0)


@pytest.mark.parametrize("seconds", _INVALID, ids=str)
@pytest.mark.parametrize("name", _SETTERS)
def test_invalid_seconds_are_refused(name, seconds):
    db = uni_db.UniBuilder.temporary().build()
    session = db.session()
    tx = session.tx()
    make, method = _SETTERS[name]
    _assert_refused(lambda: make(db, session, tx), method, seconds)


@pytest.mark.parametrize("seconds", _INVALID, ids=str)
@pytest.mark.parametrize("name", _SETTERS)
async def test_invalid_seconds_are_refused_async(name, seconds):
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    tx = await session.tx()
    make, method = _SETTERS[name]
    _assert_refused(lambda: make(db, session, tx), method, seconds)


@pytest.mark.parametrize("seconds", _INVALID, ids=str)
async def test_invalid_seconds_are_refused_by_async_tx_and_debounce(seconds):
    db = await uni_db.AsyncUni.temporary()
    session = db.session()
    with pytest.raises(ValueError, match="finite, non-negative"):
        await session.tx(timeout=seconds)
    watch = await session.watch_with()
    _assert_refused(lambda: watch, "debounce", seconds)


# `1e18` seconds fit a duration but not a point in time: the deadline used to
# be computed with an addition that panics. `1.8e19` is nearly the largest.
_HUGE = [1e18, 1.8e19]


@pytest.mark.parametrize("seconds", _HUGE, ids=str)
def test_huge_timeouts_mean_no_limit(seconds):
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("X").property("i", "int").done().apply()
    session = db.session()
    assert len(session.query_with("RETURN 1 AS x").timeout(seconds).fetch_all()) == 1
    cursor = session.query_with("RETURN 1 AS x").timeout(seconds).cursor()
    assert len(cursor.fetch_all()) == 1
    session.locy_with(_RULE).timeout(seconds).run()
    with session.tx_with().timeout(seconds).start() as tx:
        tx.execute_with("CREATE (:X {i: 1})").timeout(seconds).run()
        assert len(tx.query_with("MATCH (n:X) RETURN n").timeout(seconds).fetch_all())
        tx.locy_with(_RULE).timeout(seconds).run()
        tx.commit()


def test_huge_fork_ttl_never_expires():
    db = uni_db.UniBuilder.temporary().build()
    session = db.session()
    session.fork("far").ttl(dt.timedelta.max).build()
    session.fork("near").ttl(dt.timedelta(days=1)).build()
    expiry = {f.name: f.ttl_expires_at for f in db.list_forks()}
    assert expiry["far"] is None
    assert expiry["near"] is not None


_FETCH_MANY = """
import asyncio
import uni_db
def sync():
    s = uni_db.UniBuilder.temporary().build().session()
    c = s.query_with("UNWIND range(1, 5) AS i RETURN i").cursor()
    return c.fetch_many({n})
async def run():
    s = (await uni_db.AsyncUni.temporary()).session()
    c = await s.query_with("UNWIND range(1, 5) AS i RETURN i").cursor()
    return await c.fetch_many({n})
rows = {call}
assert [r["i"] for r in rows] == [1, 2, 3, 4, 5], rows
print("DONE")
"""


@pytest.mark.parametrize("n", [2**45, 2**63 - 1])
@pytest.mark.parametrize("call", ["sync()", "asyncio.run(run())"])
def test_fetch_many_reserves_nothing_for_the_requested_count(call, n):
    """In a child: the failed reservation aborts the process."""
    out = subprocess.run(
        [sys.executable, "-c", textwrap.dedent(_FETCH_MANY.format(call=call, n=n))],
        capture_output=True,
        text=True,
        timeout=180,
    )
    assert "DONE" in out.stdout, f"exit {out.returncode}: {out.stderr[-1500:]}"
