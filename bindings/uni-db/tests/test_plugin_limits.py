# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""The limits a Python host sets on the plugins it loads.

`limits` of a load and `plugin_limits` of the config take the same keys. A
Python host could name the quota of a Rhai script but give it no number (#377),
and a Python plugin function that never returned hung its query for good.
"""

from concurrent.futures import ThreadPoolExecutor

import pytest

import uni_db

RHAI = """
fn uni_manifest() {
    #{ id: "t.rhai", version: "0.1.0", determinism: "volatile",
       scalar_fns: [#{ name: "work", args: ["int"], returns: "int" }] }
}
// About six operations for each step up to n.
fn work(n) { let i = 0; while i < n { i += 1; } i }
"""

PYTHON = """
@db.scalar_fn("spin", args=["int"], returns="int", determinism="volatile")
def spin(x):
    while True:
        pass

@db.scalar_fn("same", args=["int"], returns="int", determinism="volatile")
def same(x):
    return x
"""

# The probe of #377, whose quota named no number.
PROBE = """
fn uni_manifest() {
    #{id:"probe.fuel", version:"0.1.0", determinism:"pure",
      algorithms:[#{name:"count_nodes", args:[], yields:["value:float"]}]}
}
fn count_nodes(gc) { gc.emit("value", gc.zero_map(gc.graph())); }
"""
PROBE_GRANTS = ["Algorithm", "GraphCompute", "HostQuery", "FuelPerCall"]

# Over the default budget of 10 million operations.
LONG = "RETURN t.rhai.work(4000000) AS n"


@pytest.fixture
def db():
    database = uni_db.Uni.in_memory()
    yield database
    database.shutdown()


def scalar(session, query):
    return session.query(query)[0]["n"]


def test_a_bare_quota_name_stands_for_the_default(db):
    outcome = db.load_rhai_plugin(PROBE, grants=PROBE_GRANTS)
    assert outcome["algorithms_registered"] == ["probe.fuel.count_nodes"]
    assert outcome["limits"]["fuel_per_call"] == 10_000_000


def test_the_host_raises_the_operation_budget(db):
    outcome = db.load_rhai_plugin(RHAI, limits={"fuel_per_call": 60_000_000})
    assert outcome["limits"]["fuel_per_call"] == 60_000_000
    assert scalar(db.session(), LONG) == 4_000_000


@pytest.mark.parametrize("limits", [None, {"fuel_per_call": 1_000}])
def test_a_call_over_its_budget_is_a_typed_error(db, limits):
    db.load_rhai_plugin(RHAI, limits=limits)
    session = db.session()
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        session.query(LONG)
    assert failure.value.plugin == "t.rhai"
    assert failure.value.limit == "fuel_per_call"
    assert scalar(session, "RETURN t.rhai.work(5) AS n") == 5


@pytest.mark.parametrize(
    ("limits", "error"),
    [
        ({"fuel_per_call": 0}, uni_db.UniInvalidArgumentError),
        ({"fuel_per_call": -1}, OverflowError),
        ({"fuel_per_call": 2**64}, OverflowError),
        ({"fuel_per_call": True}, TypeError),
        ({"fuel_per_call": "many"}, TypeError),
        ({"fuel": 1_000}, ValueError),
        ({"max_call_depth": 2**32}, OverflowError),
        ({"max_call_depth": 65}, uni_db.UniInvalidArgumentError),
        ([("fuel_per_call", 1)], TypeError),
    ],
)
def test_a_value_that_is_no_limit_is_refused(db, limits, error):
    with pytest.raises(error):
        db.load_rhai_plugin(RHAI, limits=limits)
    assert "t.rhai" not in [plugin for plugin, _, _ in db.plugins()]


def test_the_config_is_the_default_and_the_ceiling():
    db = (
        uni_db.UniBuilder.in_memory()
        .config({"plugin_limits": {"fuel_per_call": 100_000}})
        .build()
    )
    try:
        assert db.config()["plugin_limits"]["fuel_per_call"] == 100_000
        with pytest.raises(uni_db.UniInvalidArgumentError):
            db.load_rhai_plugin(RHAI, limits={"fuel_per_call": 100_001})
        outcome = db.load_rhai_plugin(RHAI)
        assert outcome["limits"]["fuel_per_call"] == 100_000
        with pytest.raises(uni_db.UniPluginLimitError):
            db.session().query("RETURN t.rhai.work(100000) AS n")
    finally:
        db.shutdown()


def test_a_limit_can_be_lifted_for_one_runtime():
    limits = {"plugin_limits": {"fuel_per_call": 100_000}}
    strict = uni_db.UniBuilder.in_memory().config(limits).build()
    lifted = {"plugin_runtime_limits": {"python": {"fuel_per_call": None}}}
    try:
        with pytest.raises(uni_db.UniInvalidArgumentError) as refused:
            strict.load_python_plugin(PYTHON, "t.py")
        # The message is the config to use.
        assert '{"plugin_runtime_limits": {"python": {"fuel_per_call": None}}}' in str(
            refused.value
        )
    finally:
        strict.shutdown()
    db = uni_db.UniBuilder.in_memory().config({**limits, **lifted}).build()
    try:
        db.load_python_plugin(PYTHON, "t.py")
        assert scalar(db.session(), "RETURN t.py.same(3) AS n") == 3
        outcome = db.load_rhai_plugin(RHAI)
        assert outcome["limits"]["fuel_per_call"] == 100_000
    finally:
        db.shutdown()


@pytest.mark.parametrize(
    ("limits", "error"),
    [
        ({"lua": {}}, ValueError),
        ({"python": {"fuel": 1}}, ValueError),
        ({"rhai": {"fuel_per_call": True}}, TypeError),
        ({"rhai": 5}, TypeError),
    ],
)
def test_a_runtime_limit_that_means_nothing_is_refused(limits, error):
    with pytest.raises(error):
        uni_db.UniBuilder.in_memory().config({"plugin_runtime_limits": limits})


def test_a_config_without_room_for_a_call_is_refused():
    with pytest.raises((ValueError, uni_db.UniError)):
        uni_db.UniBuilder.in_memory().config(
            {"plugin_limits": {"max_output_bytes": 0}}
        ).build()


@pytest.mark.parametrize("runtime", ["rhai", "python"])
def test_calls_over_the_concurrency_limit_wait(db, runtime):
    limits = {"max_concurrent_calls": 2}
    if runtime == "rhai":
        db.load_rhai_plugin(RHAI, grants=["ScalarFn"], limits=limits)
        query = "RETURN t.rhai.work({}) AS n"
    else:
        db.load_python_plugin(PYTHON, "t.py", grants=["ScalarFn"], limits=limits)
        query = "RETURN t.py.same({}) AS n"
    with ThreadPoolExecutor(max_workers=64) as threads:
        answers = threads.map(
            lambda n: scalar(db.session(), query.format(n)), range(256)
        )
        assert list(answers) == list(range(256))


def test_a_python_function_is_limited_in_time(db):
    outcome = db.load_python_plugin(PYTHON, "t.py", limits={"call_timeout": 0.3})
    assert outcome["limits"]["call_timeout"] == pytest.approx(0.3)
    assert outcome["limits"]["fuel_per_call"] is None
    session = db.session()
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        session.query("RETURN t.py.spin(1) AS n")
    assert (failure.value.plugin, failure.value.limit) == ("t.py", "call_timeout")
    assert scalar(session, "RETURN t.py.same(3) AS n") == 3


def test_a_python_function_has_thirty_seconds_by_default(db):
    outcome = db.load_python_plugin(PYTHON, "t.py")
    assert outcome["limits"]["call_timeout"] == pytest.approx(30.0)


@pytest.mark.parametrize(
    "limit", ["fuel_per_call", "max_memory_bytes", "max_call_depth"]
)
def test_a_limit_python_cannot_keep_to_is_refused(db, limit):
    with pytest.raises(uni_db.UniInvalidArgumentError, match=limit):
        db.load_python_plugin(PYTHON, "t.py", limits={limit: 10})
    with pytest.raises(ValueError):
        db.load_python_plugin(PYTHON, "t.py", grants=["ScalarFn", "FuelPerCall"])


def test_decorated_functions_are_limited_too(db):
    session = db.session()

    @session.scalar_fn("spin", args=["int"], returns="int", determinism="volatile")
    def spin(x):
        while True:
            pass

    outcome = session.finalize_plugin("t.live", limits={"call_timeout": 0.3})
    assert outcome["limits"]["call_timeout"] == pytest.approx(0.3)
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        session.query("RETURN t.live.spin(1) AS n")
    assert (failure.value.plugin, failure.value.limit) == ("t.live", "call_timeout")


TEMPORALS = """
@db.scalar_fn("spin", args=["date"], returns="date", determinism="volatile")
def spin(d):
    while True:
        pass

@db.scalar_fn("same", args=["duration"], returns="duration", determinism="volatile")
def same(d):
    return d

@db.procedure("days", args=["date", "int"], yields=["day:date"], mode="read")
def days(first, n):
    return [{"day": first}] * n

@db.aggregate_fn("hang", args=["date"], returns="date")
class Hang:
    init = staticmethod(lambda: None)
    accumulate = staticmethod(lambda state, d: spin(d))
    merge = staticmethod(lambda a, b: b)
    finalize = staticmethod(lambda state: state)
"""


@pytest.mark.parametrize("call", ["t.when.spin(date())", "t.when.hang(date())"])
def test_functions_of_dates_are_limited_in_time(db, call):
    db.load_python_plugin(TEMPORALS, "t.when", limits={"call_timeout": 0.3})
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        db.session().query(f"RETURN {call} AS n")
    assert failure.value.limit == "call_timeout"


@pytest.mark.parametrize(
    "query",
    [
        "UNWIND range(1, {n}) AS x RETURN t.when.same(duration({{days: x}})) AS n",
        "CALL t.when.days(date(), {n}) YIELD day RETURN day",
    ],
)
def test_dates_and_durations_count_as_output(db, query):
    db.load_python_plugin(TEMPORALS, "t.when", limits={"max_output_bytes": 2000})
    session = db.session()
    assert len(session.query(query.format(n=5))) == 5
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        session.query(query.format(n=1000))
    assert failure.value.limit == "max_output_bytes"


@pytest.mark.asyncio
async def test_async_loads_take_the_same_limits(tmp_path):
    db = await uni_db.AsyncUni.open(str(tmp_path / "limits"))
    outcome = await db.load_rhai_plugin(RHAI, limits={"fuel_per_call": 60_000_000})
    assert outcome["limits"]["fuel_per_call"] == 60_000_000
    session = db.session()
    rows = await session.query(LONG)
    assert rows[0]["n"] == 4_000_000

    outcome = await session.load_python_plugin(
        PYTHON, "t.apy", limits={"call_timeout": 0.3}
    )
    assert outcome["limits"]["call_timeout"] == pytest.approx(0.3)
    with pytest.raises(uni_db.UniPluginLimitError) as failure:
        await session.query("RETURN t.apy.spin(1) AS n")
    assert (failure.value.plugin, failure.value.limit) == ("t.apy", "call_timeout")
    with pytest.raises(uni_db.UniInvalidArgumentError):
        await db.load_rhai_plugin(
            RHAI.replace("t.rhai", "t.other"), limits={"fuel_per_call": 0}
        )
    await db.shutdown()
