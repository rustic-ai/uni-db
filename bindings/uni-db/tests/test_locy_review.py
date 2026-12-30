# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""Locy from Python: exception classes, `LocyConfig` and what a result carries.

Each case runs over the sync and the async API, which have their own converters.
"""

import pytest

import uni_db

SETUP = (
    "CREATE (a:P {name: 'A'}), (b:P {name: 'B'}), (c:P {name: 'C'}), (d:P {name: 'D'}), "
    "(a)-[:Q {p: 0.5}]->(b), (b)-[:Q {p: 0.4}]->(c), (c)-[:Q {p: 0.6}]->(d), "
    "(a)-[:Q {p: 0.3}]->(c)"
)
REACH = (
    "CREATE RULE reach AS MATCH (a:P)-[e:Q]->(b:P) "
    "FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob\n"
    "CREATE RULE reach AS MATCH (a:P)-[e:Q]->(m:P) WHERE m IS reach TO b "
    "FOLD prob = MNOR(e.p) YIELD KEY a, KEY b, prob\n"
    "QUERY reach WHERE a.name = 'A' AND b.name = 'D' RETURN prob"
)
EXACT = 0.6 * (1 - (1 - 0.5 * 0.4) * (1 - 0.3))

NOT_COMPILED = "CREATE RULE r AS MATCH (a:P) WHERE a IS missing YIELD KEY a"
SCHEMA_STATEMENT = "CREATE LABEL Other (x INT)"
REFUSED = [
    pytest.param(SCHEMA_STATEMENT, id="program"),
    pytest.param(
        "ASSUME { CREATE (:P) } THEN { CALL uni.schema.dropLabel('P') }",
        id="assume-body",
    ),
]
RETURNED = [("none", []), (["other"], []), (["reach"], ["reach"]), ("all", ["reach"])]


@pytest.fixture
def db():
    db = uni_db.Uni.temporary()
    tx = db.session().tx()
    tx.execute(SETUP)
    tx.commit()
    return db


@pytest.fixture
async def async_db():
    db = await uni_db.AsyncUni.temporary()
    tx = await db.session().tx()
    await tx.execute(SETUP)
    await tx.commit()
    return db


def test_the_locy_errors_are_query_errors():
    for error in (uni_db.UniLocyCompileError, uni_db.UniLocyRuntimeError):
        assert issubclass(error, uni_db.UniQueryError)
    assert not issubclass(uni_db.UniLocyCompileError, uni_db.UniLocyRuntimeError)


def test_a_program_that_does_not_compile(db):
    session = db.session()
    with pytest.raises(uni_db.UniLocyCompileError, match="missing"):
        session.locy(NOT_COMPILED)
    with pytest.raises(uni_db.UniLocyCompileError, match="missing"):
        session.locy_with(NOT_COMPILED).run()
    with pytest.raises(uni_db.UniLocyCompileError, match="missing"):
        session.compile_locy(NOT_COMPILED)


async def test_async_a_program_that_does_not_compile(async_db):
    session = async_db.session()
    with pytest.raises(uni_db.UniLocyCompileError, match="missing"):
        await session.locy(NOT_COMPILED)
    with pytest.raises(uni_db.UniLocyCompileError, match="missing"):
        await session.locy_with(NOT_COMPILED).run()


@pytest.mark.parametrize("program", REFUSED)
def test_a_refused_command_is_a_runtime_error(db, program):
    with pytest.raises(uni_db.UniLocyRuntimeError, match="schema"):
        db.session().locy(program)


@pytest.mark.parametrize("program", REFUSED)
async def test_async_a_refused_command_is_a_runtime_error(async_db, program):
    with pytest.raises(uni_db.UniLocyRuntimeError, match="schema"):
        await async_db.session().locy(program)


def test_a_parse_error_stays_a_parse_error(db):
    with pytest.raises(uni_db.UniParseError):
        db.session().locy("CREATE RULE r AS MATCH (a YIELD KEY a")


def test_the_exact_semiring_alone_computes_exactly(db):
    for config in ({"semiring": "bdd_exact"}, uni_db.LocyConfig(semiring="bdd_exact")):
        result = db.session().locy_with(REACH).with_config(config).run()
        assert result.rows()[0]["prob"] == pytest.approx(EXACT)
        assert not result.has_warning("shared_probabilistic_dependency")


async def test_async_the_exact_semiring_alone_computes_exactly(async_db):
    builder = async_db.session().locy_with(REACH)
    result = await builder.with_config({"semiring": "bdd_exact"}).run()
    assert result.rows()[0]["prob"] == pytest.approx(EXACT)
    assert not result.has_warning("shared_probabilistic_dependency")


@pytest.mark.parametrize(("returned", "want"), RETURNED)
def test_returned_rules_holds_on_the_first_read(db, returned, want):
    config = {"returned_rules": returned}
    result = db.session().locy_with(REACH).with_config(config).run()
    assert sorted(result.derived) == want


@pytest.mark.parametrize(("returned", "want"), RETURNED)
async def test_async_returned_rules_holds_on_the_first_read(async_db, returned, want):
    config = {"returned_rules": returned}
    result = await async_db.session().locy_with(REACH).with_config(config).run()
    assert sorted(await result.derived_async()) == want


def test_a_config_reads_back_what_was_set():
    config = uni_db.LocyConfig()
    assert config.timeout_secs is None
    assert config.allow_partial is False
    assert "timeout=None" in repr(config)
    config = uni_db.LocyConfig(timeout_secs=2.5, allow_partial=True)
    assert config.timeout_secs == 2.5
    assert config.allow_partial is True
