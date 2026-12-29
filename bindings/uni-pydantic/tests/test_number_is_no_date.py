# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""The database refuses a number for a model's ``date``, whatever let it through.

A model takes a number only as the seconds of a whole day, and turns it into a
date. An update of a query, a node built without validation and a model that
calls the property an ``int`` hand the number on. It was stored as a number of
days since 1970: 2020 read back as 1975-07-14.
"""

from __future__ import annotations

import datetime as dt

import pytest
import uni_db
from pydantic import ValidationError

from uni_pydantic import AsyncUniSession, BulkLoadError, UniNode, UniSession

DAY = dt.date(2020, 1, 2)
OTHER = dt.date(2021, 3, 4)


class Event(UniNode):
    __label__ = "Event"
    name: str
    day: dt.date | None = None


class EventByNumber(UniNode):
    """A model of the same label with another idea of ``day``."""

    __label__ = "Event"
    name: str
    day: int | None = None


@pytest.fixture
def db():
    return uni_db.Uni.in_memory()


@pytest.fixture
def session(db):
    session = UniSession(db)
    session.register(Event)
    session.sync_schema()
    session.add(Event(name="a", day=DAY))
    session.commit()
    return session


def _days(db):
    rows = db.session().query("MATCH (e:Event) RETURN e.day AS day")
    return [row["day"] for row in rows]


def test_a_model_refuses_a_number_that_is_no_day(session, db):
    with pytest.raises(ValidationError):
        Event(name="b", day=2020)
    event = session.query(Event).first()
    with pytest.raises(ValidationError):
        event.day = 2020
    assert _days(db) == [DAY]


def test_an_update_of_a_query_refuses_a_number(session, db):
    with pytest.raises(uni_db.UniTypeError, match="day"):
        session.query(Event).filter(Event.name == "a").update(day=2020)
    session.rollback()
    assert _days(db) == [DAY]


def test_a_node_built_without_validation_is_refused(session, db):
    session.add(Event.model_construct(name="b", day=2020))
    with pytest.raises(uni_db.UniTypeError, match="day"):
        session.commit()
    session.rollback()
    assert _days(db) == [DAY]


def test_a_bulk_add_refuses_a_number(session, db):
    with pytest.raises(BulkLoadError, match="day") as refused:
        session.bulk_add([Event.model_construct(name="b", day=2020)])
    assert isinstance(refused.value.__cause__, uni_db.UniTypeError)
    session.rollback()
    assert _days(db) == [DAY]


def test_a_model_with_a_number_for_the_date_is_refused(session, db):
    other = UniSession(db)
    other.register(EventByNumber)
    other.add(EventByNumber(name="b", day=2020))
    with pytest.raises(uni_db.UniTypeError, match="day"):
        other.commit()
    other.rollback()
    assert _days(db) == [DAY]


def test_a_date_is_stored_by_each_route(session, db):
    session.add(Event(name="b", day=DAY))
    session.commit()
    session.bulk_add([Event(name="c", day=DAY)])
    assert _days(db) == [DAY] * 3
    session.query(Event).update(day=OTHER)
    assert _days(db) == [OTHER] * 3
    event = session.query(Event).filter(Event.name == "a").first()
    event.day = DAY
    session.commit()
    assert sorted(_days(db)) == [DAY, OTHER, OTHER]


@pytest.mark.asyncio
async def test_the_async_session_does_the_same():
    db = await uni_db.AsyncUni.in_memory()
    session = AsyncUniSession(db)
    session.register(Event)
    await session.sync_schema()
    session.add(Event(name="a", day=DAY))
    await session.commit()
    with pytest.raises(uni_db.UniTypeError, match="day"):
        await session.query(Event).update(day=2020)
    with pytest.raises(BulkLoadError, match="day") as refused:
        await session.bulk_add([Event.model_construct(name="b", day=2020)])
    assert isinstance(refused.value.__cause__, uni_db.UniTypeError)
    session.add(Event.model_construct(name="b", day=2020))
    with pytest.raises(uni_db.UniTypeError, match="day"):
        await session.commit()
    await session.rollback()
    [event] = await session.query(Event).all()
    assert event.day == DAY
