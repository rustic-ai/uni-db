# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A model's ``datetime`` outside 1677 to 2262 is refused, never lost."""

from __future__ import annotations

import datetime as dt

import pytest
import uni_db

from uni_pydantic import UniNode, UniSession

UTC = dt.timezone.utc


class Event(UniNode):
    __label__ = "Event"
    name: str
    at: dt.datetime
    day: dt.date | None = None


@pytest.fixture
def session():
    session = UniSession(uni_db.Uni.in_memory())
    session.register(Event)
    session.sync_schema()
    return session


@pytest.mark.parametrize("year", [1600, 2300])
def test_a_new_node_out_of_range_is_refused(session, year):
    session.add(Event(name="old", at=dt.datetime(year, 1, 1, tzinfo=UTC)))
    with pytest.raises((OverflowError, uni_db.UniTypeError)):
        session.commit()
    session.rollback()
    assert session.query(Event).count() == 0


def test_an_update_out_of_range_is_refused(session):
    now = dt.datetime(2000, 1, 1, tzinfo=UTC)
    event = Event(name="e", at=now, day=dt.date(1600, 1, 1))
    session.add(event)
    session.commit()
    event.at = dt.datetime(1600, 1, 1, tzinfo=UTC)
    with pytest.raises((OverflowError, uni_db.UniTypeError)):
        session.commit()
    session.rollback()
    stored = session.query(Event).first()
    assert stored.at == now
    assert stored.day == dt.date(1600, 1, 1)
