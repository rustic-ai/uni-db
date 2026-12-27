# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Objects that nest without a limit are refused, not walked.

The conversion recurses on the native stack, whose overflow ends the process,
so every way in is run in a child process first.
"""

import asyncio
import json
import subprocess
import sys

import pytest

import uni_db

DEEPEST = 200


def nested(levels, inner=0):
    for _ in range(levels):
        inner = [inner]
    return inner


def nested_dict(levels):
    inner = 0
    for _ in range(levels):
        inner = {"k": inner}
    return inner


def ring():
    items = []
    items.append(items)
    return items


def loop():
    outer = {}
    outer["inner"] = [outer]
    return outer


HOSTILE = {
    "list_201": lambda: nested(DEEPEST + 1),
    "dict_201": lambda: nested_dict(DEEPEST + 1),
    "list_100k": lambda: nested(100_000),
    "dict_100k": lambda: nested_dict(100_000),
    "ring": ring,
    "loop": loop,
}


def _db():
    db = uni_db.Uni.in_memory()
    db.schema().label("N").property_nullable("v", "json").apply()
    return db


def query(value):
    _db().session().query("RETURN 1 AS n", {"v": value})


def query_with(value):
    _db().session().query_with("RETURN 1 AS n").param("v", value).fetch_all()


def session_param(value):
    _db().session().params().set("v", value)


def execute(value):
    with _db().session().tx() as tx:
        tx.execute("CREATE (:N {v: $v})", {"v": value})


def locy(value):
    _db().session().locy_with("QUERY p WHERE x = $v").param("v", value).run()


def appender(value):
    with _db().session().tx() as tx:
        tx.appender("N").append({"v": value})


def bulk_writer(value):
    with _db().session().tx() as tx:
        writer = tx.bulk_writer().build()
        writer.insert_vertices("N", [{"v": value}])


def index_options(value):
    _db().schema().label("M").property("e", "vector:4").index(
        "e", {"type": "vector", "m": value}
    )


def async_query(value):
    async def run():
        db = await uni_db.AsyncUni.in_memory()
        await db.session().query("RETURN 1 AS n", {"v": value})

    asyncio.run(run())


def async_bulk_writer(value):
    async def run():
        db = await uni_db.AsyncUni.in_memory()
        tx = await db.session().tx()
        writer = await tx.bulk_writer().build()
        await writer.insert_vertices("N", [{"v": value}])

    asyncio.run(run())


WAYS_IN = {
    f.__name__: f
    for f in (
        query,
        query_with,
        session_param,
        execute,
        locy,
        appender,
        bulk_writer,
        index_options,
        async_query,
        async_bulk_writer,
    )
}


@pytest.mark.parametrize("way", WAYS_IN)
def test_a_hostile_object_is_refused_by_every_way_in(way):
    child = subprocess.run(
        [sys.executable, __file__, way], capture_output=True, text=True, timeout=120
    )
    assert child.returncode == 0, child.stderr[-2000:]
    answers = json.loads(child.stdout)
    assert set(answers) == set(HOSTILE)
    for name, (kind, message) in answers.items():
        assert kind == "UniInvalidArgumentError", f"{name}: {kind}: {message}"
        wanted = "contains itself" if name in ("ring", "loop") else "ValueTooDeep"
        assert wanted in message, f"{name}: {message}"


@pytest.mark.parametrize("make", [nested, nested_dict])
def test_the_deepest_value_goes_in_and_comes_back(make):
    db = _db()
    value = make(DEEPEST - 1)
    with db.session().tx() as tx:
        tx.execute("CREATE (:N {v: $v})", {"v": value})
        tx.commit()
    for flushed in (False, True):
        if flushed:
            db.flush()
        [row] = db.session().query("MATCH (n:N) RETURN n.v AS v, n AS n")
        assert row["v"] == value
        assert row["n"].properties["v"] == value
        assert repr(row["n"])
        assert json.loads(json.dumps(row["v"])) == value


def test_one_object_used_twice_is_not_a_cycle():
    shared = [1, {"a": 2}]
    [row] = _db().session().query("RETURN $v AS v", {"v": [shared, shared]})
    assert row["v"] == [shared, shared]


@pytest.mark.parametrize("spec", ["list:", "map:string:"])
def test_a_data_type_nested_too_deep_is_refused(spec):
    for levels in (33, 100_000):
        with pytest.raises(Exception, match="a data type nests at most 32"):
            _db().schema().label("T").property("v", spec * levels + "int64").apply()


def _run(way):
    answers = {}
    for name, make in HOSTILE.items():
        try:
            WAYS_IN[way](make())
            answers[name] = ("accepted", "")
        except Exception as e:  # the test asserts on the type
            answers[name] = (type(e).__name__, str(e))
    print(json.dumps(answers))


if __name__ == "__main__":
    _run(sys.argv[1])
