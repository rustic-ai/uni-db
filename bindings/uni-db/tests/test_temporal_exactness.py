# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""No date, time or duration changes on its way to Python or back.

A value Python's own type holds exactly is of that type. A finer one is of a
subclass of it (``Duration``, ``Time``, ``DateTime``), so the type a caller
tests for does not depend on the value. Only a duration with months and a date
past the year 9999 are of types of their own.
"""

import datetime as dt
from zoneinfo import ZoneInfo

import pytest

import uni_db
from uni_db import (
    CalendarDuration,
    DateTime,
    Duration,
    Time,
    WideDate,
    ZoneOffset,
)

UTC = dt.timezone.utc


@pytest.fixture(scope="module")
def session():
    return uni_db.Uni.in_memory().session()


def ask(session, expression, **params):
    return session.query(f"RETURN {expression} AS v", params)[0]["v"]


def text_of(session, value):
    return ask(session, "toString($v)", v=value)


@pytest.mark.parametrize(
    ("expression", "expected"),
    [
        ("duration('P1D')", dt.timedelta(days=1)),
        ("duration('PT1H')", dt.timedelta(hours=1)),
        ("duration('PT-1H')", dt.timedelta(hours=-1)),
        ("duration('P-1DT-1S')", dt.timedelta(days=-1, seconds=-1)),
        (
            "time('12:30:00.000001+01:00')",
            dt.time(12, 30, 0, 1, dt.timezone(dt.timedelta(hours=1))),
        ),
        ("datetime('2024-05-06T12:30Z')", dt.datetime(2024, 5, 6, 12, 30, tzinfo=UTC)),
        (
            "datetime('1969-12-31T23:59:59.999999Z')",
            dt.datetime(1969, 12, 31, 23, 59, 59, 999999, UTC),
        ),
        ("date('9999-12-31')", dt.date(9999, 12, 31)),
    ],
)
def test_what_python_holds_is_pythons_own(session, expression, expected):
    got = ask(session, expression)
    assert type(got) is type(expected)
    assert got == expected


@pytest.mark.parametrize(
    ("constructor", "expected"),
    [
        ("localtime", Time(12, 30, nanosecond=1)),
        ("time", Time(12, 30, 0, 5, dt.timezone(dt.timedelta(hours=1)), nanosecond=1)),
        ("localdatetime", DateTime(2024, 5, 6, 12, 30, 0, 123456, nanosecond=789)),
        ("datetime", DateTime(2024, 5, 6, 12, tzinfo=UTC, nanosecond=789)),
        ("datetime", DateTime(1969, 12, 31, 23, 59, 59, 999999, UTC, nanosecond=999)),
    ],
)
def test_nanoseconds_come_back(session, constructor, expected):
    got = ask(session, f"{constructor}($t)", t=expected.isoformat())
    assert type(got) is type(expected)
    assert isinstance(got, (dt.time, dt.datetime))
    assert (got, got.nanosecond) == (expected, expected.nanosecond)
    assert ask(session, "$v", v=got) == got
    assert ask(session, "$v", v=got).nanosecond == expected.nanosecond
    query = f"$v = {constructor}($t)"
    assert ask(session, query, v=got, t=expected.isoformat()) is True


def test_a_named_zone_and_nanoseconds_come_back(session):
    paris = ZoneInfo("Europe/Paris")
    # The hour that comes twice, both times.
    for fold in (0, 1):
        value = DateTime(2024, 10, 27, 2, 30, tzinfo=paris, fold=fold, nanosecond=1)
        got = ask(session, "$v", v=value)
        assert got == value
        assert (got.tzinfo, got.fold, got.nanosecond) == (paris, fold, 1)


@pytest.mark.parametrize(
    ("text", "class_", "parts"),
    [
        ("PT23H", dt.timedelta, None),
        # A day and 24 hours are two durations to the database.
        ("PT24H", Duration, (0, 0, 86_400, 0)),
        ("PT25H", Duration, (0, 0, 90_000, 0)),
        ("P1DT-1H", Duration, (0, 1, -3_600, 0)),
        ("PT0.000000001S", Duration, (0, 0, 0, 1)),
        ("PT-0.000000001S", Duration, (0, 0, 0, -1)),
        ("P1M", CalendarDuration, (1, 0, 0, 0)),
        ("P1Y2M3DT4S", CalendarDuration, (14, 3, 4, 0)),
        ("P2147483647M", CalendarDuration, (2147483647, 0, 0, 0)),
        # Three million years.
        ("P1000000000D", CalendarDuration, (0, 1_000_000_000, 0, 0)),
    ],
)
def test_a_duration_keeps_its_parts(session, text, class_, parts):
    got = ask(session, "duration($t)", t=text)
    assert type(got) is class_
    # Whatever Python can measure is a timedelta, however it was written.
    assert isinstance(got, dt.timedelta) == (class_ is not CalendarDuration)
    if parts is not None:
        assert got.parts == parts
        assert got.isoformat() == ask(session, "toString(duration($t))", t=text)
        assert class_.fromisoformat(text).parts == parts
    assert ask(session, "$v = duration($t)", v=got, t=text) is True
    assert text_of(session, got) == ask(session, "toString(duration($t))", t=text)


def test_hours_are_a_timedelta_on_both_sides_of_a_day(session):
    for hours in (23, 24, 25, 48):
        got = ask(session, "duration({hours: $h})", h=hours)
        assert isinstance(got, dt.timedelta)
        assert got == dt.timedelta(hours=hours)
        assert hash(got) == hash(dt.timedelta(hours=hours))
        assert got.total_seconds() == hours * 3600
        assert dt.datetime(2024, 1, 1) + got == dt.datetime(2024, 1, 1) + (
            dt.timedelta(hours=hours)
        )


def test_months_are_added_by_the_database(session):
    month = CalendarDuration(months=1)
    got = ask(session, "$d + $m", d=dt.date(2024, 1, 31), m=month)
    assert got == dt.date(2024, 2, 29)


@pytest.mark.parametrize(
    ("delta", "text"),
    [
        (dt.timedelta(0), "PT0S"),
        (dt.timedelta(days=1, hours=2), "P1DT2H"),
        (dt.timedelta(hours=-1), "PT-1H"),
        (dt.timedelta(microseconds=-1), "PT-0.000001S"),
        (dt.timedelta(days=-1, hours=-2), "P-1DT-2H"),
        (dt.timedelta.max, None),
        (dt.timedelta.min, None),
    ],
)
def test_a_timedelta_is_a_duration(session, delta, text):
    if text is not None:
        assert text_of(session, delta) == text
    assert ask(session, "$v", v=delta) == delta
    assert ask(session, "$v", v=Duration.of(delta)) == delta


def test_a_zone_keeps_its_name(session):
    paris = ZoneInfo("Europe/Paris")
    # The hour that comes twice, both times.
    for fold in (0, 1):
        value = dt.datetime(2024, 10, 27, 2, 30, tzinfo=paris, fold=fold)
        got = ask(session, "$v", v=value)
        assert got.tzinfo is paris
        assert (got.fold, got.utcoffset()) == (fold, value.utcoffset())
        assert ask(session, "$v.timezone", v=value) == "Europe/Paris"
    got = ask(session, "datetime('2024-07-01T12:00[Europe/Paris]')")
    assert got == dt.datetime(2024, 7, 1, 12, tzinfo=paris)
    assert got.tzinfo is paris


def test_a_fixed_offset_has_no_name(session):
    for zone in (
        UTC,
        dt.timezone(dt.timedelta(hours=1)),
        dt.timezone(dt.timedelta(hours=1), "CET"),
    ):
        value = dt.datetime(2024, 1, 1, tzinfo=zone)
        assert "[" not in text_of(session, value)
        assert ask(session, "$v", v=value).utcoffset() == value.utcoffset()


class Rules(dt.tzinfo):
    """A zone with rules and no name."""

    def utcoffset(self, when):
        return None if when is None else dt.timedelta(hours=2)

    def dst(self, when):
        return None

    def tzname(self, when):
        return "CEST"


def test_a_zone_that_would_be_lost_is_refused(session):
    with pytest.raises(ValueError, match="no name to store"):
        ask(session, "$v", v=dt.datetime(2024, 1, 1, tzinfo=Rules()))


class Finer(dt.datetime):
    """A datetime with nanoseconds, as data frame libraries have them."""

    nanosecond = 789


def test_nanoseconds_of_a_subclass_are_kept(session):
    value = Finer(2024, 5, 6, 12, 30, 0, 123456)
    assert text_of(session, value) == "2024-05-06T12:30:00.123456789"


@pytest.mark.parametrize("flushed", [False, True])
@pytest.mark.parametrize("declared", [False, True])
def test_exact_values_survive_storage(declared, flushed):
    db = uni_db.Uni.in_memory()
    values = {
        "at": DateTime(
            2024, 5, 6, 12, 30, 0, 123456, ZoneInfo("Europe/Paris"), nanosecond=789
        ),
        "clock": Time(12, 30, tzinfo=dt.timezone(dt.timedelta(hours=1)), nanosecond=1),
        "every": CalendarDuration(years=1, months=2, days=3, nanoseconds=1),
        "day": Duration(hours=24),
    }
    if declared:
        (
            db.schema()
            .label("E")
            .property_nullable("at", "datetime")
            .property_nullable("clock", "time")
            .property_nullable("every", "duration")
            .property_nullable("day", "duration")
            .apply()
        )
    tx = db.session().tx()
    tx.execute("CREATE (:E {at: $at, clock: $clock, every: $every, day: $day})", values)
    tx.commit()
    if flushed:
        db.flush()
    row = db.session().query(
        "MATCH (e:E) RETURN e.at AS at, e.every AS every, e.clock AS clock, e.day AS day"
    )[0]
    for name, value in values.items():
        assert type(row[name]) is type(value), name
        assert row[name] == value, name
    assert row["day"].parts == values["day"].parts
    assert row["at"].tzinfo is values["at"].tzinfo


def test_a_date_python_has_no_year_for(session):
    got = ask(session, "date({year: 12024, month: 1, day: 1})")
    assert got == WideDate(12024, 1, 1)
    assert str(got) == ask(session, "toString(date({year: 12024, month: 1, day: 1}))")
    assert ask(session, "$v", v=got) == got
    assert ask(session, "$v", v=WideDate(2024, 5, 6)) == dt.date(2024, 5, 6)
    before = ask(session, "date({year: 0, month: 2, day: 29})")
    assert before == WideDate(0, 2, 29)
    assert str(before) == ask(session, "toString($v)", v=before)


def test_an_offset_pythons_rules_do_not_have(session):
    odd = ZoneOffset("Europe/Paris", dt.timedelta(hours=5))
    got = ask(session, "$v", v=dt.datetime(2024, 5, 6, 12, tzinfo=odd))
    assert type(got) is dt.datetime
    assert got.tzinfo == odd
    assert (got.hour, got.utcoffset()) == (12, dt.timedelta(hours=5))


def test_text_that_looks_like_a_date_is_text(session):
    assert ask(session, "'2020-01-01' + 'P1D'") == "2020-01-01P1D"
    assert ask(session, "$a < $b", a="10", b="9") is True


@pytest.mark.parametrize("seconds", [float("nan"), float("inf"), 1e300])
def test_a_pin_to_no_instant_is_refused(seconds):
    with pytest.raises(ValueError, match="Invalid timestamp"):
        uni_db.Uni.in_memory().session().pin_to_timestamp(seconds)


@pytest.mark.asyncio
async def test_the_async_api_answers_the_same():
    db = await uni_db.AsyncUni.in_memory()
    session = db.session()
    paris = dt.datetime(2024, 7, 1, tzinfo=ZoneInfo("Europe/Paris"))
    params = {
        "m": CalendarDuration(months=1),
        "d": Duration(hours=24),
        "t": Time(12, nanosecond=1),
        "p": paris,
    }
    row = (await session.query("RETURN $m AS m, $d AS d, $t AS t, $p AS p", params))[0]
    assert row["m"] == params["m"]
    assert row["d"].parts == params["d"].parts
    assert row["t"] == params["t"]
    assert row["p"] == paris and row["p"].tzinfo is paris.tzinfo
