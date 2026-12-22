# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Inputs the Python surface used to accept and then ignore.

Every input is honoured or refused with an error naming it:

- ``UniBuilder.schema_file(path)`` was stored and never loaded.
- ``explain()`` dropped the bound params (Cypher) and ``with_config`` (Locy).
- Plugin ``grants`` dropped names it did not know.
- Index config dicts dropped unknown keys, and an unknown vector
  ``algorithm`` or full-text ``tokenizer`` fell back to a default.
- A session template's ``query_timeout`` applied to ``query(c, params)``
  but not to ``query(c)``.
- ``Xervo.generate`` dropped unknown keys of a message dict.
"""

import os

import pytest

import uni_db

SLOW = "UNWIND range(1, 1000000) AS x WITH x WHERE x % 7 = 0 RETURN count(x) AS c"

CREATE_MODEL = """CREATE MODEL supplier_risk AS
    INPUT (s:Supplier)
    OUTPUT PROB risk
    USING xervo('classify/supplier-risk-v3')"""

PY_SCALAR_SRC = """
db.set_plugin_id("ai.example.grants")
db.set_version("0.1.0")

@db.scalar_fn("twice", args=["float"], returns="float", determinism="pure")
def twice(x):
    return x * 2
"""


def _schema_json(tmp_path):
    """A schema file holding label Person(name), as the catalog writes it."""
    src = str(tmp_path / "src")
    db = uni_db.Uni.open(src)
    db.schema().label("Person").property("name", "string").apply()
    del db
    path = os.path.join(src, "catalog", "schema.json")
    assert os.path.exists(path), path
    return path


# --- schema_file -----------------------------------------------------------


def test_schema_file_is_loaded(tmp_path):
    path = _schema_json(tmp_path)
    db = uni_db.UniBuilder.temporary().schema_file(path).build()
    rows = db.session().query("CALL uni.schema.labels() YIELD label RETURN label")
    assert "Person" in [r["label"] for r in rows]


@pytest.mark.asyncio
async def test_schema_file_is_loaded_async(tmp_path):
    path = _schema_json(tmp_path)
    db = await uni_db.AsyncUniBuilder.temporary().schema_file(path).build()
    rows = await db.session().query("CALL uni.schema.labels() YIELD label RETURN label")
    assert "Person" in [r["label"] for r in rows]


# --- explain forwards params and config ------------------------------------


def test_explain_forwards_params():
    db = uni_db.Uni.temporary()
    s = db.session()
    out = (
        s.query_with("UNWIND range(1, 10) AS x RETURN x LIMIT $n")
        .param("n", 3)
        .explain()
    )
    assert out is not None


@pytest.mark.asyncio
async def test_explain_forwards_params_async():
    db = await uni_db.AsyncUni.temporary()
    s = db.session()
    out = await (
        s.query_with("UNWIND range(1, 10) AS x RETURN x LIMIT $n")
        .param("n", 3)
        .explain()
    )
    assert out is not None


def test_locy_explain_forwards_config():
    db = uni_db.Uni.temporary()
    s = db.session()
    with pytest.raises(uni_db.UniError):
        s.locy_with(CREATE_MODEL).with_config(
            {"neural_predicates_preview": False}
        ).explain()
    # The default config compiles it.
    s.locy_with(CREATE_MODEL).explain()


@pytest.mark.asyncio
async def test_locy_explain_forwards_config_async():
    db = await uni_db.AsyncUni.temporary()
    s = db.session()
    with pytest.raises(uni_db.UniError):
        await (
            s.locy_with(CREATE_MODEL)
            .with_config({"neural_predicates_preview": False})
            .explain()
        )


# --- plugin grants ---------------------------------------------------------


def test_unknown_plugin_grant_is_refused():
    db = uni_db.Uni.temporary()
    s = db.session()
    with pytest.raises(ValueError, match="netwrok"):
        s.load_python_plugin(PY_SCALAR_SRC, "ai.example.grants", grants=["netwrok"])
    with pytest.raises(ValueError, match="netwrok"):
        db.load_python_plugin(PY_SCALAR_SRC, "ai.example.grants", grants=["netwrok"])


@pytest.mark.asyncio
async def test_unknown_plugin_grant_is_refused_async():
    db = await uni_db.AsyncUni.temporary()
    s = db.session()
    with pytest.raises(ValueError, match="netwrok"):
        await s.load_python_plugin(
            PY_SCALAR_SRC, "ai.example.grants", grants=["netwrok"]
        )


# --- index config dicts ----------------------------------------------------


@pytest.mark.parametrize(
    "config, needle",
    [
        ({"type": "vector", "metrc": "l2"}, "metrc"),
        ({"type": "vector", "algorithm": "hsnw"}, "hsnw"),
        ({"type": "vector", "algorithm": "ivf_pq", "m": 16}, "'m'"),
        ({"type": "vector", "partitions": "many"}, "partitions"),
        ({"type": "btree", "name": "x"}, "name"),
        ({"type": "fulltext", "tokenizer": "standrad"}, "standrad"),
    ],
)
def test_index_config_dict_refuses_unread_input(config, needle):
    db = uni_db.Uni.temporary()
    with pytest.raises(ValueError, match=needle):
        (
            db.schema()
            .label("Item")
            .property("emb", "vector:4")
            .property("code", "string")
            .index("emb" if config["type"] == "vector" else "code", config)
            .apply()
        )


# --- session template timeouts --------------------------------------------


def test_template_query_timeout_applies_with_and_without_params():
    db = uni_db.Uni.temporary()
    template = db.session_template().query_timeout(0.001).build()
    s = template.create()
    slow_with_param = SLOW.replace("% 7", "% $k")
    with pytest.raises(uni_db.UniTimeoutError):
        s.query(slow_with_param, {"k": 7})
    with pytest.raises(uni_db.UniTimeoutError):
        s.query(SLOW)


# --- Xervo message dicts ---------------------------------------------------


def test_generate_refuses_unknown_message_keys():
    db = uni_db.Uni.temporary()
    with pytest.raises(ValueError, match="nmae"):
        db.xervo().generate(
            "llm/none", [{"role": "user", "content": "hi", "nmae": "x"}]
        )
