# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""The types for what Python's own dates, times and durations cannot hold.

They stand in for Python's own everywhere, so every rule of those holds: equal
objects have equal hashes, order and arithmetic go by the instant or the
length, and a copy or a pickle is the same value.
"""

import copy
import datetime as dt
import itertools
import pickle
import random
from zoneinfo import ZoneInfo

import pytest

from uni_db import (
    CalendarDuration,
    DateTime,
    Duration,
    Time,
    WideDate,
    ZoneOffset,
)

UTC = dt.timezone.utc
PARIS = ZoneInfo("Europe/Paris")
DAY = 86_400 * 10**9

EVERY = [
    Duration(hours=24),
    Duration(days=1, hours=-1),
    Duration(nanoseconds=-1),
    CalendarDuration(months=-1, days=2, nanoseconds=3),
    Time(12, 30, 0, 5, nanosecond=7),
    Time(12, 30, tzinfo=UTC, nanosecond=7, fold=1),
    DateTime(2024, 5, 6, 12, 30, nanosecond=7),
    DateTime(2024, 10, 27, 2, 30, tzinfo=PARIS, nanosecond=7, fold=1),
    DateTime(2024, 5, 6, tzinfo=ZoneOffset("Mars/Base", dt.timedelta(hours=1))),
    WideDate(12024, 2, 29),
    WideDate(-44, 3, 15),
]


@pytest.mark.parametrize("value", EVERY, ids=repr)
def test_copies_and_pickles_are_the_same_value(value):
    made = [copy.copy(value), copy.deepcopy(value)]
    made += [
        pickle.loads(pickle.dumps(value, protocol))
        for protocol in range(pickle.HIGHEST_PROTOCOL + 1)
    ]
    for other in made:
        assert type(other) is type(value)
        assert other == value
        assert hash(other) == hash(value)
        assert repr(other) == repr(value)
        assert getattr(other, "parts", None) == getattr(value, "parts", None)
        assert getattr(other, "tzinfo", None) == getattr(value, "tzinfo", None)


@pytest.mark.parametrize("value", EVERY, ids=repr)
def test_a_repr_makes_the_value(value):
    import uni_db

    names = {"uni_db": uni_db, "datetime": dt, "zoneinfo": __import__("zoneinfo")}
    made = eval(repr(value), names)  # noqa: S307 - the text is our own
    assert made == value
    assert getattr(made, "parts", None) == getattr(value, "parts", None)


def test_a_duration_is_a_timedelta():
    day = Duration(hours=24)
    assert isinstance(day, dt.timedelta)
    assert day == dt.timedelta(days=1) == Duration(days=1)
    assert hash(day) == hash(dt.timedelta(days=1)) == hash(Duration(days=1))
    assert (day.days, day.seconds, day.microseconds, day.nanoseconds) == (1, 0, 0, 0)
    assert day.parts == (0, 0, 86_400, 0)
    assert Duration(days=1).parts == (0, 1, 0, 0)
    assert day.total_seconds() == 86_400.0
    assert str(day) == "1 day, 0:00:00"
    assert {dt.timedelta(days=1): "found"}[day] == "found"


def test_a_duration_keeps_nanoseconds():
    short = Duration(microseconds=1, nanoseconds=2)
    assert (short.microseconds, short.nanoseconds) == (1, 2)
    assert str(short) == "0:00:00.000001002"
    assert str(Duration(nanoseconds=5)) == "0:00:00.000000005"
    assert short.total_seconds() == 1.002e-06
    assert bool(Duration(nanoseconds=1)) and not Duration()
    assert Duration(nanoseconds=1) != dt.timedelta(0) != Duration(nanoseconds=1)
    back = Duration(nanoseconds=-1)
    assert back.parts == (0, 0, 0, -1)
    # A timedelta counts forward from its days, and so do these.
    assert (back.days, back.microseconds, back.nanoseconds) == (-1, 999_999, 999)
    assert back < dt.timedelta(0) < -back
    assert abs(back) == -back


def test_a_duration_takes_what_a_timedelta_takes():
    for arguments in (
        {"days": 1.5},
        {"weeks": 1, "hours": -3},
        {"weeks": 0.5, "minutes": 0.25},
        {"days": -1.25, "milliseconds": 2.5},
        {"seconds": 1e6},
    ):
        assert Duration(**arguments) == dt.timedelta(**arguments), arguments
    assert Duration(1, 2, 3, 4, 5, 6, 7) == dt.timedelta(1, 2, 3, 4, 5, 6, 7)
    for wrong in ("1", None):
        with pytest.raises(TypeError):
            Duration(days=wrong)
    with pytest.raises(OverflowError):
        Duration(days=10**9)
    # The database counts the time in 64 bits of nanoseconds.
    with pytest.raises(OverflowError):
        Duration(nanoseconds=2**63)
    assert Duration(days=999_999_999).parts.days == 999_999_999


def test_arithmetic_keeps_the_counts_of_a_duration():
    day, hours = Duration(days=1), Duration(hours=24)
    assert (day + hours).parts == (0, 1, 86_400, 0)
    assert (dt.timedelta(days=1) + hours).parts == (0, 1, 86_400, 0)
    assert (dt.timedelta(days=1) - hours).parts == (0, 1, -86_400, 0)
    assert (hours - dt.timedelta(days=1)).parts == (0, -1, 86_400, 0)
    assert (3 * hours).parts == (0, 0, 3 * 86_400, 0)
    assert (-hours).parts == (0, 0, -86_400, 0)
    assert sum([hours, hours], dt.timedelta()).parts == (0, 0, 2 * 86_400, 0)


def test_arithmetic_agrees_with_timedelta():
    chosen = random.Random(7)
    micros = [0, 1, -1, 3, 86_400_000_000, -90_000_000_001]
    micros += [chosen.randrange(-(10**13), 10**13) for _ in range(12)]
    plain = [dt.timedelta(microseconds=m) for m in micros]
    by = [1, -1, 2, 7, -3, 0.5, 1.7, -2.25]
    for a, b in itertools.product(plain, plain):
        for x, y in ((Duration.of(a), b), (a, Duration.of(b))):
            assert (x + y, x - y) == (a + b, a - b)
            assert (x < y, x <= y, x == y, x > y, x >= y, x != y) == (
                (a < b, a <= b, a == b, a > b, a >= b, a != b)
            )
            assert (hash(x) == hash(y)) or x != y
            if b:
                assert (x / y, x // y, x % y) == (a / b, a // b, a % b)
                assert divmod(x, y) == divmod(a, b)
    for a, n in itertools.product(plain, by):
        # Finer than a microsecond there is nothing to agree on.
        finest = dt.timedelta(microseconds=1)
        assert abs(Duration.of(a) * n - a * n) < finest
        assert abs(n * Duration.of(a) - n * a) < finest
        assert abs(Duration.of(a) / n - a / n) < finest
        if isinstance(n, int):
            assert Duration.of(a) * n == a * n
    with pytest.raises(ZeroDivisionError):
        Duration(1) / dt.timedelta(0)
    for wrong in (lambda: Duration(1) + 1, lambda: Duration(1) < 1):
        with pytest.raises(TypeError):
            wrong()
    assert Duration(1) != 1


def test_a_duration_reads_and_writes_text():
    for text, parts in (
        ("PT24H", (0, 0, 86_400, 0)),
        ("P1DT-1H", (0, 1, -3_600, 0)),
        ("PT-0.000000001S", (0, 0, 0, -1)),
    ):
        read = Duration.fromisoformat(text)
        assert read.parts == parts
        assert Duration.fromisoformat(read.isoformat()).parts == parts
        assert Duration.of(text).parts == parts
    with pytest.raises(ValueError, match="CalendarDuration"):
        Duration.fromisoformat("P1M")
    for wrong in (1, dt.date(2024, 1, 1), CalendarDuration(months=1)):
        with pytest.raises(TypeError):
            Duration.of(wrong)


def test_a_duration_with_months_is_no_timedelta():
    month = CalendarDuration.fromisoformat("P1M")
    assert not isinstance(month, dt.timedelta)
    assert month == CalendarDuration(months=1) != CalendarDuration(days=30)
    assert (month.months, month.days, month.seconds, month.nanoseconds) == (1, 0, 0, 0)
    assert str(month) == month.isoformat() == "P1M"
    more = CalendarDuration(years=1, weeks=1, hours=-1, nanoseconds=-1)
    assert more.parts == (12, 7, -3_600, -1)
    assert (month + dt.timedelta(hours=24)).parts == (1, 1, 0, 0)
    assert (Duration(hours=24) + month).parts == (1, 0, 86_400, 0)
    assert (dt.timedelta(1) - month).parts == (-1, 1, 0, 0)
    assert (2 * month - month) == month == -(-month)
    assert month and not CalendarDuration()
    assert CalendarDuration.of(Duration(hours=24)).parts == (0, 0, 86_400, 0)
    with pytest.raises(TypeError):
        month < more  # noqa: B015 - a month has no length to order by
    with pytest.raises(TypeError):
        dt.datetime(2024, 1, 31) + month
    with pytest.raises(AttributeError):
        month._months = 2
    with pytest.raises(OverflowError):
        CalendarDuration(months=2**63)


def test_a_datetime_with_nanoseconds_is_a_datetime():
    at = DateTime(2024, 5, 6, 12, 30, 0, 123_456, nanosecond=789)
    plain = dt.datetime(2024, 5, 6, 12, 30, 0, 123_456)
    assert isinstance(at, dt.datetime)
    assert (at.microsecond, at.nanosecond) == (123_456, 789)
    assert at != plain and plain != at
    assert plain < at and at > plain and not at <= plain
    exact = at.replace(nanosecond=0)
    assert exact == plain and plain == exact
    assert hash(exact) == hash(plain) != hash(at)
    assert at.isoformat() == "2024-05-06T12:30:00.123456789"
    assert at.isoformat(" ", "seconds") == "2024-05-06 12:30:00"
    assert str(at) == f"{at}" == "2024-05-06 12:30:00.123456789"
    assert exact.isoformat(timespec="nanoseconds") == "2024-05-06T12:30:00.123456000"
    assert at.date() == plain.date()
    assert at.time() == Time(12, 30, 0, 123_456, nanosecond=789)
    assert at.replace(year=2025).nanosecond == 789
    with pytest.raises(ValueError, match="nanosecond"):
        at.replace(nanosecond=1_000)


def test_nanoseconds_carry():
    last = DateTime(2024, 12, 31, 23, 59, 59, 999_999, nanosecond=999)
    step = Duration(nanoseconds=1)
    assert last + step == step + last == dt.datetime(2025, 1, 1)
    assert last + step - step == last
    assert last - dt.datetime(2025, 1, 1) == -step
    assert dt.datetime(2025, 1, 1) - last == step
    assert last - last == Duration()
    # A plain datetime first is Python's own sum, to the microsecond.
    assert step + dt.datetime(2025, 1, 1) == DateTime(2025, 1, 1, nanosecond=1)
    assert last + dt.timedelta(days=1) == last.replace(year=2025, month=1, day=1)
    assert dt.timedelta(days=1) + last == last + dt.timedelta(days=1)
    with pytest.raises(OverflowError):
        DateTime(9999, 12, 31, 23, 59, 59, 999_999, nanosecond=999) + step


def test_zones_compare_as_pythons_do():
    paris = DateTime(2024, 7, 1, 12, tzinfo=PARIS, nanosecond=5)
    utc = paris.astimezone(UTC)
    assert (type(utc), utc.hour, utc.nanosecond) == (DateTime, 10, 5)
    assert utc == paris and hash(utc) == hash(paris)
    assert utc - paris == dt.timedelta(0)
    assert utc != utc.replace(tzinfo=None)
    with pytest.raises(TypeError):
        utc < utc.replace(tzinfo=None)  # noqa: B015
    # The hour that comes twice.
    second = DateTime(2024, 10, 27, 2, 30, tzinfo=PARIS, fold=1, nanosecond=5)
    assert second.utcoffset() == dt.timedelta(hours=1)
    assert second.replace(day=26).fold == 1
    assert DateTime.now(PARIS).tzinfo is PARIS
    assert DateTime.fromtimestamp(0, UTC) == dt.datetime(1970, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    "text",
    [
        "2024-05-06T12:30:00.123456789",
        "2024-05-06T12:30:00.123456789+02:00",
        "2024-05-06T12:30:00.000000001-00:30",
        "2024-05-06T12:30:00",
    ],
)
def test_a_datetime_reads_what_it_writes(text):
    assert DateTime.fromisoformat(text).isoformat() == text
    clock = text.partition("T")[2]
    assert Time.fromisoformat(clock).isoformat() == clock


def test_text_finer_than_a_nanosecond_is_refused():
    assert DateTime.of("2024-05-06T12:30:00.1234567Z").nanosecond == 700
    for wrong in ("2024-05-06T12:30:00.1234567891", "tomorrow"):
        with pytest.raises(ValueError):
            DateTime.of(wrong)
    for wrong in (1, dt.date(2024, 5, 6)):
        with pytest.raises(TypeError):
            DateTime.of(wrong)


def test_a_time_with_nanoseconds_is_a_time():
    at = Time(12, 30, nanosecond=1)
    plain = dt.time(12, 30)
    assert isinstance(at, dt.time)
    assert at != plain and plain < at
    exact = at.replace(nanosecond=0)
    assert exact == plain and hash(exact) == hash(plain)
    assert str(at) == at.isoformat() == "12:30:00.000000001"
    day = dt.date(2024, 5, 6)
    assert DateTime.combine(day, at) == DateTime(2024, 5, 6, 12, 30, nanosecond=1)
    zoned = DateTime.combine(day, at, tzinfo=UTC)
    assert zoned.timetz() == at.replace(tzinfo=UTC)
    assert zoned.time() == at


def test_a_wide_date_orders_with_dates():
    far, old = WideDate(12024, 1, 31), WideDate(0, 2, 29)
    assert (far.year, far.month, far.day) == (12024, 1, 31)
    assert (str(far), str(old)) == ("+12024-01-31", "0000-02-29")
    assert str(WideDate(-44, 3, 15)) == "-0044-03-15"
    assert old < dt.date.min <= dt.date.max < far
    # 306 days before the last day of year 0.
    assert old.toordinal() == -306
    same = WideDate(2024, 5, 6)
    assert same == dt.date(2024, 5, 6) == same
    assert hash(same) == hash(dt.date(2024, 5, 6))
    assert same.toordinal() == dt.date(2024, 5, 6).toordinal()
    assert same != dt.datetime(2024, 5, 6)
    for date in (far, old, same, WideDate(-400, 12, 31), WideDate(10_000, 1, 1)):
        assert WideDate.fromordinal(date.toordinal()) == date
        assert WideDate.of(str(date)) == date
    assert WideDate(10_000, 1, 1).toordinal() == dt.date.max.toordinal() + 1
    for wrong in ((2023, 2, 29), (12023, 2, 29), (2024, 13, 1)):
        with pytest.raises(ValueError):
            WideDate(*wrong)
    with pytest.raises(OverflowError):
        WideDate(10**7, 1, 1)
