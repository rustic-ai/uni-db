# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A datetime a declared property cannot hold is refused, never lost.

A ``DATETIME`` property holds nanoseconds since 1970 in 64 bits, 1677 to 2262.
Every route raises before anything is stored: ``UniTypeError`` for a value of
the database, ``OverflowError`` for a Python ``datetime``, which is converted on
the way in.
"""

import datetime as dt

import pytest

import uni_db

OLD = "1600-01-01T00:00:00Z"
OLD_PY = dt.datetime(1600, 1, 1, tzinfo=dt.timezone.utc)


@pytest.fixture
def db():
    db = uni_db.Uni.in_memory()
    (
        db.schema()
        .label("Event")
        .property_nullable("at", "datetime")
        .property_nullable("day", "date")
        .apply()
    )
    return db


def _count(db):
    return db.session().query("MATCH (e:Event) RETURN count(e) AS c")[0]["c"]


@pytest.mark.parametrize(
    "cypher",
    [
        "CREATE (:Event {at: datetime($text)})",
        "CREATE (:Event {at: $text})",
        "MERGE (:Event {at: datetime($text)})",
        "CREATE (e:Event) SET e.at = datetime($text)",
    ],
)
def test_a_statement_is_refused(db, cypher):
    tx = db.session().tx()
    with pytest.raises(uni_db.UniTypeError, match="'at'.*1600.*1677.*2262"):
        tx.execute(cypher, {"text": OLD})
    tx.rollback()
    db.flush()
    assert _count(db) == 0


def test_typed_writes_are_refused(db):
    tx = db.session().tx()
    appender = tx.appender("Event")
    with pytest.raises(uni_db.UniTypeError, match="'at'.*1600"):
        appender.append({"at": OLD})
        appender.finish()
    tx.rollback()
    tx = db.session().tx()
    writer = tx.bulk_writer().build()
    with pytest.raises(uni_db.UniTypeError, match="'at'.*1600"):
        writer.insert_vertices("Event", [{"at": OLD}])
    writer.abort()
    tx.rollback()
    db.flush()
    assert _count(db) == 0


def test_a_python_datetime_is_refused(db):
    tx = db.session().tx()
    with pytest.raises(OverflowError):
        tx.execute("CREATE (:Event {at: $at})", {"at": OLD_PY})
    tx.rollback()
    assert _count(db) == 0


def test_a_date_of_the_same_year_is_stored(db):
    tx = db.session().tx()
    tx.execute("CREATE (:Event {day: $day})", {"day": dt.date(1600, 1, 1)})
    tx.commit()
    db.flush()
    rows = db.session().query("MATCH (e:Event) RETURN e.day AS day")
    assert rows[0]["day"] == dt.date(1600, 1, 1)
