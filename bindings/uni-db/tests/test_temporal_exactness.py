# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""No date, time or duration changes on its way to Python or back.

Python's own types count microseconds, end at the year 9999 and have no months.
Whatever they cannot hold comes back as ``uni_db.Temporal`` or
``uni_db.Duration``, never rounded.
"""

import datetime as dt
from zoneinfo import ZoneInfo

import pytest

import uni_db
from uni_db import Duration, Temporal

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
    ("constructor", "text"),
    [
        ("localtime", "12:30:00.000000001"),
        ("time", "12:30:00.000000001+01:00"),
        ("localdatetime", "2024-05-06T12:30:00.123456789"),
        ("datetime", "2024-05-06T12:30:00.123456789Z"),
        ("datetime", "2024-05-06T12:30:00.123456789+02:00[Europe/Paris]"),
        ("datetime", "1969-12-31T23:59:59.999999999Z"),
    ],
)
def test_nanoseconds_come_back(session, constructor, text):
    got = ask(session, f"{constructor}($t)", t=text)
    assert isinstance(got, Temporal)
    assert str(got) == text
    assert got == Temporal(text)
    assert ask(session, "$v", v=got) == got
    assert ask(session, f"$v = {constructor}($t)", v=got, t=text) is True
    with pytest.raises(ValueError, match="lossy"):
        got.to_python()
    assert got.to_python(lossy=True).microsecond == got.nanosecond // 1000


@pytest.mark.parametrize(
    ("text", "parts"),
    [
        ("P1M", (1, 0, 0)),
        ("P1Y2M3DT4S", (14, 3, 4_000_000_000)),
        # A day and 24 hours are two durations to the database.
        ("PT24H", (0, 0, 86_400_000_000_000)),
        ("PT0.000000001S", (0, 0, 1)),
        ("P1DT-1H", (0, 1, -3_600_000_000_000)),
        ("P2147483647M", (2147483647, 0, 0)),
    ],
)
def test_a_duration_keeps_its_parts(session, text, parts):
    got = ask(session, "duration($t)", t=text)
    assert isinstance(got, Duration)
    assert (got.months, got.days, got.nanoseconds) == parts
    months, days, nanoseconds = parts
    assert got == Duration.from_parts(months=months, days=days, nanoseconds=nanoseconds)
    assert hash(got) == hash(Duration(text))
    assert ask(session, "$v = duration($t)", v=got, t=text) is True


def test_a_month_has_no_length_in_days(session):
    month = ask(session, "duration('P1M')")
    with pytest.raises(ValueError, match="months"):
        month.to_timedelta()
    with pytest.raises(ValueError, match="microsecond"):
        Duration("PT0.000000001S").to_timedelta()
    with pytest.raises(OverflowError):
        Duration.from_parts(days=10**12).to_timedelta()
    assert Duration("PT25H").to_timedelta() == dt.timedelta(hours=25)
    assert Duration("PT25H").total_seconds() == 90_000.0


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
    assert Duration(delta).to_timedelta() == delta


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
        "at": Temporal("2024-05-06T12:30:00.123456789+02:00[Europe/Paris]"),
        "clock": Temporal("12:30:00.000000001+01:00"),
        "every": Duration("P1Y2M3DT0.000000001S"),
    }
    if declared:
        (
            db.schema()
            .label("E")
            .property_nullable("at", "datetime")
            .property_nullable("clock", "time")
            .property_nullable("every", "duration")
            .apply()
        )
    tx = db.session().tx()
    tx.execute("CREATE (:E {at: $at, clock: $clock, every: $every})", values)
    tx.commit()
    if flushed:
        db.flush()
    row = db.session().query(
        "MATCH (e:E) RETURN e.at AS at, e.every AS every, e.clock AS clock"
    )[0]
    assert row["at"] == values["at"]
    assert row["every"] == values["every"]
    assert row["clock"].nanosecond == 1


def test_a_temporal_reads_text_and_pythons_types():
    assert Temporal(dt.date(2024, 5, 6)) == Temporal("2024-05-06")
    assert Temporal(dt.time(12, 30)).kind == "LOCAL TIME"
    at = Temporal("2024-05-06T12:30:00.5+02:00[Europe/Paris]")
    assert (at.kind, at.year, at.month, at.day) == ("DATETIME", 2024, 5, 6)
    assert (at.hour, at.minute, at.second, at.nanosecond) == (12, 30, 0, 500_000_000)
    assert (at.offset_seconds, at.timezone) == (7200, "Europe/Paris")
    assert repr(at) == 'Temporal("2024-05-06T12:30:00.5+02:00[Europe/Paris]")'
    assert at.to_python() == dt.datetime(
        2024, 5, 6, 12, 30, 0, 500_000, ZoneInfo("Europe/Paris")
    )
    for text in ("tomorrow", "P1D", "2024-02-30", "12:00[Europe/Paris]"):
        with pytest.raises(ValueError):
            Temporal(text)
    with pytest.raises(OverflowError):
        Temporal("1600-01-01T00:00Z")
    for value in (1, None, dt.timedelta(1)):
        with pytest.raises(TypeError):
            Temporal(value)
    with pytest.raises(TypeError):
        Duration(dt.date(2024, 5, 6))


def test_a_date_python_has_no_year_for(session):
    got = ask(session, "date({year: 12024, month: 1, day: 1})")
    assert isinstance(got, Temporal)
    assert (got.kind, got.year) == ("DATE", 12024)
    with pytest.raises(OverflowError):
        got.to_python(lossy=True)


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
    params = {"d": Duration("P1M"), "t": Temporal("12:00:00.000000001"), "p": paris}
    row = (await session.query("RETURN $d AS d, $t AS t, $p AS p", params))[0]
    assert row["d"] == params["d"]
    assert row["t"] == params["t"]
    assert row["p"] == paris and row["p"].tzinfo is paris.tzinfo
