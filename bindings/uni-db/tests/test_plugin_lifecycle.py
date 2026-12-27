"""Plugin lifecycle from Python: list and remove loaded plugins.

A plugin loaded with ``load_python_plugin`` / ``load_rhai_plugin`` is listed by
``plugins()`` and unloaded by ``remove_plugin(plugin_id)``; refusals raise
``UniPluginError`` subclasses carrying ``plugin`` and ``reason``.
"""

import asyncio

import pytest

import uni_db

RHAI = """
fn uni_manifest() {
    #{
        id: "pylc.rhai",
        version: "0.1.0",
        determinism: "pure",
        scalar_fns: [ #{ name: "twice", args: ["int"], returns: "int" } ],
    }
}
fn twice(x) { x * 2 }
"""

PY = """
db.set_plugin_id("pylc.py")

@db.scalar_fn("inc", args=["float"], returns="float", determinism="pure")
def inc(x):
    return x + 1.0
"""


def _ids(db):
    return [p[0] for p in db.plugins()]


def test_rhai_plugin_listed_and_removed():
    db = uni_db.Uni.temporary()
    db.load_rhai_plugin(RHAI)
    listed = {p[0]: p for p in db.plugins()}
    assert "pylc.rhai" in listed
    plugin_id, generation, state = listed["pylc.rhai"]
    assert generation == 0
    assert state == "active"
    assert db.session().query("RETURN pylc.rhai.twice(4) AS v")[0]["v"] == 8

    db.remove_plugin("pylc.rhai")
    assert "pylc.rhai" not in _ids(db)
    with pytest.raises(Exception):
        db.session().query("RETURN pylc.rhai.twice(4) AS v")


def test_duplicate_load_is_refused_with_typed_error():
    db = uni_db.Uni.temporary()
    db.load_rhai_plugin(RHAI)
    with pytest.raises(uni_db.UniPluginError) as info:
        db.load_rhai_plugin(RHAI)
    assert info.value.plugin == "pylc.rhai"
    assert info.value.reason == "already_installed"


def test_remove_unknown_plugin_raises():
    db = uni_db.Uni.temporary()
    with pytest.raises(uni_db.UniPluginError) as info:
        db.remove_plugin("pylc.absent")
    assert info.value.reason == "not_installed"


def test_python_plugin_listed_and_removed():
    db = uni_db.Uni.temporary()
    db.load_python_plugin(PY, "pylc_mod")
    assert "pylc.py" in _ids(db)
    assert db.session().query("RETURN pylc.py.inc(1.0) AS v")[0]["v"] == 2.0
    db.remove_plugin("pylc.py")
    assert "pylc.py" not in _ids(db)
    with pytest.raises(Exception):
        db.session().query("RETURN pylc.py.inc(1.0) AS v")


def test_async_plugins_and_remove():
    async def run():
        db = await uni_db.AsyncUni.temporary()
        await db.load_rhai_plugin(RHAI)
        assert "pylc.rhai" in [p[0] for p in await db.plugins()]
        await db.remove_plugin("pylc.rhai")
        assert "pylc.rhai" not in [p[0] for p in await db.plugins()]
        with pytest.raises(uni_db.UniPluginError):
            await db.remove_plugin("pylc.rhai")

    asyncio.run(run())


def test_plugin_error_subclasses_exist():
    for name in (
        "UniPluginInitError",
        "UniPluginInUseError",
        "UniPluginDependencyError",
        "UniPluginAbiError",
    ):
        cls = getattr(uni_db, name)
        assert issubclass(cls, uni_db.UniPluginError)
    assert issubclass(uni_db.UniPluginError, uni_db.UniError)
