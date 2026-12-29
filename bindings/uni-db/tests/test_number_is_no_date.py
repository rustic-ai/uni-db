# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A number written to a ``DATE`` property is refused by every write route.

It was stored as a number of days since 1970: 2020 read back as 1975-07-14.
"""

import datetime as dt

import pytest

import uni_db

DAY = dt.date(2020, 1, 2)
SCHEMA = (
    "CREATE LABEL T (k INT, day DATE, days LIST<DATE>)",
    "CREATE EDGE TYPE R (day DATE, days LIST<DATE>) FROM T TO T",
)
BAD = [{"day": 2020}, {"day": 0}, {"day": 2020.0}, {"days": [2020]}, {"days": [DAY, 1]}]
GOOD = [{"day": DAY}, {"days": [DAY]}, {"day": None}]
STATEMENTS = [
    "CREATE (:T {%s: $v})",
    "MERGE (:T {%s: $v})",
    "MATCH (t:T {k: 1}) SET t.%s = $v",
    "MATCH (t:T {k: 1}) SET t += {%s: $v}",
    "MATCH ()-[r:R]->() SET r.%s = $v",
]
bad = pytest.mark.parametrize("row", BAD, ids=str)
good = pytest.mark.parametrize("row", GOOD, ids=str)
READ = "MATCH (t:T) WHERE t.k IS NULL RETURN t.day AS day, t.days AS days"


@pytest.fixture
def db():
    db = uni_db.Uni.in_memory()
    with db.session().tx() as tx:
        for statement in SCHEMA:
            tx.execute(statement)
        tx.commit()
    with db.session().tx() as tx:
        tx.execute("CREATE (:T {k: 1})-[:R]->(:T {k: 2})")
        tx.commit()
    return db


def _ends(db):
    rows = db.session().query("MATCH (t:T) RETURN id(t) AS v ORDER BY v")
    return rows[0]["v"], rows[1]["v"]


def _stored(db, row):
    """The new row, as far as `row` names its properties."""
    [stored] = db.session().query(READ)
    return {name: stored[name] for name in row}


def _load(tx, route, row, ends):
    if route == "appender":
        appender = tx.appender("T")
        appender.append(row)
        appender.finish()
        return
    writer = tx.bulk_writer().build()
    try:
        if route == "bulk writer":
            writer.insert_vertices("T", [row])
        else:
            writer.insert_edges("R", [(*ends, row)])
    except uni_db.UniError:
        writer.abort()
        raise
    writer.commit()


@bad
@pytest.mark.parametrize("statement", STATEMENTS)
def test_a_statement_refuses_a_number(db, statement, row):
    [(name, value)] = row.items()
    tx = db.session().tx()
    with pytest.raises(uni_db.UniTypeError, match=name):
        tx.execute(statement % name, {"v": value})
    tx.rollback()
    # Null in the two rows of the fixture, and no third one.
    rows = db.session().query("MATCH (t:T) RETURN t.day AS day, t.days AS days")
    assert [(r["day"], r["days"]) for r in rows] == [(None, None)] * 2


@bad
@pytest.mark.parametrize("route", ["bulk writer", "bulk edges", "appender"])
def test_a_bulk_load_refuses_a_number(db, route, row):
    ends = _ends(db)
    tx = db.session().tx()
    [name] = row
    with pytest.raises(uni_db.UniTypeError, match=name):
        _load(tx, route, row, ends)
    tx.rollback()
    assert len(db.session().query(READ)) == 0


@good
@pytest.mark.parametrize("route", ["statement", "bulk writer", "appender"])
def test_a_date_is_stored(db, route, row):
    ends = _ends(db)
    with db.session().tx() as tx:
        if route == "statement":
            [(name, value)] = row.items()
            tx.execute(f"CREATE (:T {{{name}: $v}})", {"v": value})
        else:
            _load(tx, route, row, ends)
        tx.commit()
    assert _stored(db, row) == row
    db.flush()
    assert _stored(db, row) == row


@good
def test_an_edge_with_a_date_is_loaded(db, row):
    ends = _ends(db)
    with db.session().tx() as tx:
        _load(tx, "bulk edges", row, ends)
        tx.commit()
    rows = db.session().query("MATCH ()-[r:R]->() RETURN r.day AS day, r.days AS days")
    assert len(rows) == 2
    # The edge of the fixture has neither.
    [(name, value)] = row.items()
    stored = [r[name] for r in rows if r[name] is not None]
    assert stored == ([] if value is None else [value])


@pytest.mark.asyncio
async def test_the_async_routes_do_the_same():
    db = await uni_db.AsyncUni.in_memory()
    tx = await db.session().tx()
    for statement in SCHEMA:
        await tx.execute(statement)
    await tx.commit()

    tx = await db.session().tx()
    with pytest.raises(uni_db.UniTypeError, match="day"):
        await tx.execute("CREATE (:T {day: $v})", {"v": 2020})
    await tx.rollback()
    tx = await db.session().tx()
    writer = await tx.bulk_writer().build()
    with pytest.raises(uni_db.UniTypeError, match="day"):
        await writer.insert_vertices("T", [{"day": 2020}])
    await writer.abort()
    await tx.rollback()

    tx = await db.session().tx()
    await tx.execute("CREATE (:T {day: $v})", {"v": DAY})
    writer = await tx.bulk_writer().build()
    await writer.insert_vertices("T", [{"day": DAY}])
    await writer.commit()
    await tx.commit()
    rows = await db.session().query("MATCH (t:T) RETURN t.day AS day")
    assert [row["day"] for row in rows] == [DAY, DAY]
