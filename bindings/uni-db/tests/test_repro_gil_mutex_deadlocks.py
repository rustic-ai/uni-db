# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team
#
# Regression guards for GIL/std-Mutex lock-order-inversion deadlocks in the
# PyO3 binding layer, now FIXED. Correctness-scan region R13 found three:
#
#   [4] types.rs   PyPreparedQuery.execute  — outer Mutex removed (Arc handle),
#                  so no lock is held across py.detach(block_on).
#   [5] types.rs   PyCommitStream.__next__  — stream taken out of the mutex for
#                  the await; close() signals a wakeup + is uncontended.
#   [8] sync_api.rs QueryCursor.next_row    — cursor taken out by value for the
#                  await, then written back (mirrors fetch_all).
#
# The writers had the same defect: BulkWriter, StreamingAppender and their async
# twins held a mutex across the operation while other threads (and the event
# loop, through the getters) waited for it with the GIL held. Their state now
# lives in `shared.rs`'s `Shared`, which releases the GIL before it locks.
#
# Each defect used to FREEZE the whole interpreter, so every scenario runs in an
# isolated subprocess. With the fix the child completes and prints
# DONE_NO_DEADLOCK; a regressed lock order re-freezes it and the guard fails on
# timeout.
#
# The hang timeout covers only the phase that can deadlock. The child prints
# READY once its setup (database, schema, data) is done, and the clock starts
# then; setup gets its own, much larger budget and failing it is reported as
# slow setup, never as a deadlock. The timeout used to cover the setup too, so
# 5000 single CREATEs on a debug build under a parallel run (6-16 s measured)
# tripped the 12 s deadlock detector with no deadlock anywhere.

import subprocess
import sys
import textwrap
import threading
from dataclasses import dataclass

import pytest

# Deadlock manifests within a couple of seconds once the contended phase
# starts; give generous headroom, then treat a timeout as the reproduction
# signal.
_HANG_TIMEOUT = 12.0
# Setup does no contended work: only a broken environment takes this long.
_SETUP_TIMEOUT = 180.0
_READY = "READY"


@dataclass
class ChildResult:
    returncode: int
    stdout: str
    stderr: str


def _run_child(src: str, hang_timeout: float = _HANG_TIMEOUT) -> ChildResult | None:
    """Run `src` in a subprocess; time it from its READY line.

    Returns the completed child, or None if it hung after READY (deadlock
    reproduced). A child that does not reach READY within the setup budget
    fails the test as slow setup.
    """
    proc = subprocess.Popen(
        [sys.executable, "-c", textwrap.dedent(src)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    out: list[str] = []
    err: list[str] = []
    ready = threading.Event()

    def read_stdout() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            out.append(line)
            if line.strip() == _READY:
                ready.set()
        ready.set()  # EOF: the child exited (or crashed) before or after READY

    def read_stderr() -> None:
        assert proc.stderr is not None
        err.extend(proc.stderr)

    readers = [
        threading.Thread(target=f, daemon=True) for f in (read_stdout, read_stderr)
    ]
    for r in readers:
        r.start()
    try:
        if not ready.wait(_SETUP_TIMEOUT):
            proc.kill()
            proc.wait()
            raise AssertionError(
                f"child setup did not finish within {_SETUP_TIMEOUT}s (not a deadlock "
                f"verdict): {''.join(err)}"
            )
        try:
            proc.wait(timeout=hang_timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            return None
    finally:
        for r in readers:
            r.join(timeout=5)
    return ChildResult(proc.returncode, "".join(out), "".join(err))


def _assert_no_deadlock(result: ChildResult | None) -> None:
    """Assert the child completed cleanly and reached its DONE sentinel."""
    assert result is not None, "deadlock regressed: child hung past the timeout"
    detail = result.stdout + result.stderr
    assert result.returncode == 0, detail
    assert "DONE_NO_DEADLOCK" in result.stdout, detail


# ---------------------------------------------------------------------------
# [4] PyPreparedQuery.execute — types.rs
# A single prepared query shared by two threads. 100 executes single-threaded
# take ~1.4s, so a >12s hang would be the ABBA deadlock, not slowness.
# ---------------------------------------------------------------------------
def test_prepared_query_shared_across_threads_no_deadlock():
    child = """
    import threading
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("N").property("v", "int").done().apply()
    s = db.session(); tx = s.tx()
    tx.execute("UNWIND range(0, 299) AS i CREATE (:N {v: i})")
    tx.commit()
    pq = s.prepare("MATCH (a:N),(b:N) RETURN count(*) AS c")
    print("READY", flush=True)
    def worker():
        for _ in range(50):
            pq.execute()
    ts = [threading.Thread(target=worker) for _ in range(2)]
    for t in ts: t.start()
    for t in ts: t.join()
    print("DONE_NO_DEADLOCK")
    """
    result = _run_child(child)
    # FIXED: the shared Arc handle means no lock is held across py.detach, so
    # both threads make progress instead of deadlocking on the GIL/mutex. (types.rs)
    _assert_no_deadlock(result)


# ---------------------------------------------------------------------------
# [5] PyCommitStream.__next__ / close() — types.rs
# Reader thread parks in __next__ waiting for a commit; main thread calls
# close(). close() now signals a wakeup and never contends the mutex, so it
# returns promptly and interrupts the parked reader.
# ---------------------------------------------------------------------------
def test_commit_stream_close_during_iteration_no_deadlock():
    child = """
    import threading, time
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("N").property("v", "int").done().apply()
    s = db.session()
    stream = s.watch()          # no commits will ever arrive
    print("READY", flush=True)
    def reader():
        for _ in stream:        # __next__ parks in block_on holding the mutex
            pass
    threading.Thread(target=reader, daemon=True).start()
    time.sleep(1.0)             # ensure the reader is parked
    stream.close()              # locks the same std mutex while holding the GIL
    print("DONE_NO_DEADLOCK")
    """
    result = _run_child(child)
    # FIXED: close() signals close_notify (waking the parked reader) and finds
    # the mutex uncontended, so it returns promptly. (types.rs)
    _assert_no_deadlock(result)


# ---------------------------------------------------------------------------
# [8] QueryCursor.next_row — sync_api.rs
# One cursor shared by two threads. 5000 rows single-threaded fetch in ~0.04s,
# so a >12s hang would be the lock-order inversion, not slowness.
# ---------------------------------------------------------------------------
def test_shared_cursor_next_row_no_deadlock():
    child = """
    import threading
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("N").property("v", "int").done().apply()
    s = db.session(); tx = s.tx()
    tx.execute("UNWIND range(0, 4999) AS i CREATE (:N {v: i})")
    tx.commit()
    cur = s.query_with("MATCH (n:N) RETURN n.v AS v").cursor()
    print("READY", flush=True)
    def worker():
        while True:
            try:
                r = cur.fetch_one()
            except Exception:
                return
            if r is None:
                return
    ts = [threading.Thread(target=worker) for _ in range(2)]
    for t in ts: t.start()
    for t in ts: t.join()
    print("DONE_NO_DEADLOCK")
    """
    result = _run_child(child)
    # FIXED: next_row takes the cursor out by value for the await (holding no
    # mutex across block_on), so both fetchers make progress. (sync_api.rs)
    _assert_no_deadlock(result)


# ---------------------------------------------------------------------------
# Writers shared between threads, tasks and their own progress callback.
#
# Each child works for about 2 s on an unloaded machine. The operations flush,
# so a busy one needs longer; a deadlock never ends.
# ---------------------------------------------------------------------------
_WRITER_HANG_TIMEOUT = 60.0

_TWO_THREADS = """
import threading, time
import uni_db
db = uni_db.UniBuilder.temporary().build()
db.schema().label("P").property("k", "int").done().apply()
tx = db.session().tx()
w = {make}
rows = [{{"k": i}} for i in range(200)]
errors = []
print("READY", flush=True)
stop = time.monotonic() + 2.0
def loop(op):
    try:
        while time.monotonic() < stop:
            op()
    except BaseException as e:
        errors.append(repr(e))
        raise
ts = [threading.Thread(target=loop, args=(f,)) for f in (lambda: {op}, lambda: {op2})]
for t in ts: t.start()
for t in ts: t.join()
assert not errors, errors
print("DONE_NO_DEADLOCK")
"""

_BULK = "tx.bulk_writer().batch_size(100).build()"
_APPENDER = 'tx.appender_builder("P").batch_size(10).build()'


@pytest.mark.parametrize(
    ("make", "op", "op2"),
    [
        (_BULK, 'w.insert_vertices("P", rows)', "w.stats()"),
        (_BULK, 'w.insert_vertices("P", rows)', "w.touched_labels()"),
        (_BULK, 'w.insert_vertices("P", rows)', 'w.insert_vertices("P", rows)'),
        (_APPENDER, 'w.append({"k": 1})', 'w.append({"k": 1})'),
        (_APPENDER, 'w.append({"k": 1})', "w.buffered_count()"),
    ],
    ids=[
        "bulk-insert-and-stats",
        "bulk-insert-and-touched-labels",
        "bulk-two-inserts",
        "appender-two-appends",
        "appender-append-and-buffered-count",
    ],
)
def test_two_threads_share_a_writer_without_deadlock(make, op, op2):
    child = _TWO_THREADS.format(make=make, op=op, op2=op2)
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))


def test_threads_sharing_a_writer_lose_no_rows():
    """Calls on one writer run one after the other, each in full."""
    child = """
    import threading
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("P").property("k", "int").done().apply()
    s = db.session()
    tx = s.tx()
    w = tx.bulk_writer().batch_size(50).build()
    vids = []
    print("READY", flush=True)
    def load(base):
        for i in range(5):
            vids.extend(w.insert_vertices("P", [{"k": base + i}] * 40))
    ts = [threading.Thread(target=load, args=(b,)) for b in (0, 100, 200)]
    for t in ts: t.start()
    for t in ts: t.join()
    w.commit()
    assert len(set(vids)) == 600, len(set(vids))
    assert s.query("MATCH (p:P) RETURN count(p) AS c")[0]["c"] == 600
    print("DONE_NO_DEADLOCK")
    """
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))


def test_progress_callback_calling_its_own_writer_is_refused():
    """The callback runs inside the insert, so waiting for it would never end."""
    child = """
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("P").property("k", "int").done().apply()
    tx = db.session().tx()
    seen = []
    def progress(_p):
        try:
            w.stats()
        except RuntimeError as e:
            seen.append(str(e))
    w = tx.bulk_writer().batch_size(10).on_progress(progress).build()
    print("READY", flush=True)
    w.insert_vertices("P", [{"k": i} for i in range(50)])
    assert seen and all("same object" in m for m in seen), seen
    w.stats()  # refused only while the insert runs
    w.commit()
    print("DONE_NO_DEADLOCK")
    """
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))


def test_progress_callback_error_is_reported_and_the_load_goes_on():
    child = """
    import sys
    import uni_db
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("P").property("k", "int").done().apply()
    s = db.session()
    tx = s.tx()
    reported = []
    sys.unraisablehook = lambda u: reported.append(repr(u.exc_value))
    def progress(_p):
        raise ValueError("from the callback")
    w = tx.bulk_writer().batch_size(10).on_progress(progress).build()
    print("READY", flush=True)
    w.insert_vertices("P", [{"k": i} for i in range(50)])
    w.commit()
    assert reported and "from the callback" in reported[0], reported
    assert s.query("MATCH (p:P) RETURN count(p) AS c")[0]["c"] == 50
    print("DONE_NO_DEADLOCK")
    """
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))


_ASYNC_WRITER = """
import asyncio, time
import uni_db
async def main():
    db = await uni_db.AsyncUni.temporary()
    await db.schema().label("P").property("k", "int").apply()
    s = db.session()
    tx = await s.tx()
    seen = []
    def progress(_p):
        {in_callback}
    w = await tx.bulk_writer().batch_size(100).on_progress(progress).build()
    rows = [{{"k": i}} for i in range(500)]
    print("READY", flush=True)
    async def load():
        stop = time.monotonic() + 2.0
        while time.monotonic() < stop:
            await w.insert_vertices("P", rows)
    task = asyncio.create_task(load())
    while not task.done():
        await asyncio.sleep(0)
        {on_loop}
    await task
    {check}
    await w.commit()
asyncio.run(main())
print("DONE_NO_DEADLOCK")
"""


@pytest.mark.parametrize(
    "getter", ["w.stats()", "w.touched_labels()", "w.touched_edge_types()"]
)
def test_async_getter_during_an_insert_with_a_progress_callback(getter):
    """The getter waits for the insert, whose callback needs the GIL."""
    child = _ASYNC_WRITER.format(
        in_callback="seen.append(1)", on_loop=getter, check="assert seen"
    )
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))


def test_async_progress_callback_calling_its_own_writer_is_refused():
    child = _ASYNC_WRITER.format(
        in_callback="""try:
            w.stats()
        except RuntimeError as e:
            seen.append(str(e))""",
        on_loop="await asyncio.sleep(0.05)",
        check='assert seen and all("same object" in m for m in seen), seen',
    )
    _assert_no_deadlock(_run_child(child, _WRITER_HANG_TIMEOUT))
