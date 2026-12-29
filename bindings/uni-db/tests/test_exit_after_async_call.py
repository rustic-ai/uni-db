# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A program may end right after its last async call.

The thread that hands over a result is still inside Python when the event loop
has the result. An interpreter that ended meanwhile crashed the process.
"""

import subprocess
import sys

# The event loop holds the thread that hands over the last result. It is let go
# only once the exit has begun. The first handler registered is the last to run.
PROGRAM = """
import asyncio, atexit, sys, threading, time

handing_over = threading.Event()
exiting = threading.Event()
let_go = threading.Event()
handed_over = threading.Event()
last_call = threading.Event()


def after_the_bindings():
    print("waited" if handed_over.is_set() else "did not wait", flush=True)
    let_go.set()
    handed_over.wait()


atexit.register(after_the_bindings)
import uni_db


class Loop(asyncio.SelectorEventLoop):
    def call_soon_threadsafe(self, *args, **kwargs):
        held = last_call.is_set() and not handing_over.is_set()
        if held:
            handing_over.set()
        handle = super().call_soon_threadsafe(*args, **kwargs)
        if held:
            let_go.wait()
            handed_over.set()
        return handle


def let_go_at_exit():
    exiting.wait()
    time.sleep(0.5)
    let_go.set()


threading.Thread(target=let_go_at_exit, daemon=True).start()
atexit.register(exiting.set)


async def main():
    db = await uni_db.AsyncUni.in_memory()
    session = db.session()
    last_call.set()
    result = await session.query("RETURN 1 AS one")
    assert result.rows[0]["one"] == 1


with asyncio.Runner(loop_factory=Loop) as runner:
    runner.run(main())
assert handing_over.is_set() and not handed_over.is_set()
"""

LATE_CALL = """
import asyncio, atexit


async def query():
    db = await uni_db.AsyncUni.in_memory()
    print((await db.session().query("RETURN 1 AS one")).rows[0]["one"], flush=True)


atexit.register(lambda: asyncio.run(query()))
import uni_db
"""


def run(program):
    child = subprocess.run(
        [sys.executable, "-c", program], capture_output=True, text=True, timeout=120
    )
    assert child.returncode == 0, (child.returncode, child.stderr[-2000:])
    return child.stdout.strip()


def test_the_exit_waits_for_the_thread_that_hands_over_a_result():
    assert run(PROGRAM) == "waited"


def test_an_exit_handler_that_runs_last_can_still_make_a_call():
    assert run(LATE_CALL) == "1"
