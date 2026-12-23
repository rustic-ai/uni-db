# SPDX-License-Identifier: Apache-2.0
# Copyright 2024-2026 Dragonscale Team

"""A Python value is stored as it is or refused, never rounded or wrapped.

An integer beyond 64 bits was stored as the nearest float, a ``Decimal`` or a
``Fraction`` likewise, and a datetime past 2262 wrapped around to the 1700s.
"""

import datetime as dt
from decimal import Decimal
from fractions import Fraction

import pytest

import uni_db

AWKWARD_STRINGS = [
    "123",
    "007",
    "true",
    "null",
    "NaN",
    "1e5",
    "[1,2]",
    '{"a":1}',
    '"x"',
    "",
    "caf\u00e9 \U0001f600",
    "abc",
]


@pytest.fixture
def session():
    return uni_db.Uni.in_memory().session()


def echo(session, value):
    return session.query("RETURN $v AS v", {"v": value})[0]["v"]


@pytest.mark.parametrize("wrap", [lambda v: v, lambda v: [v], lambda v: {"a": v}])
@pytest.mark.parametrize(
    "value",
    [2**63, 2**63 + 1, 2**64, -(2**63) - 1, pytest.param(10**400, id="10**400")],
)
def test_integer_beyond_64_bits_is_refused(session, value, wrap):
    with pytest.raises(OverflowError, match="64-bit"):
        echo(session, wrap(value))


@pytest.mark.parametrize("value", [2**63 - 1, -(2**63), 2**53 + 1, 0, True])
def test_integer_of_64_bits_is_kept(session, value):
    got = echo(session, value)
    assert got == value and type(got) is type(value)


@pytest.mark.parametrize(
    "value",
    [Decimal("0.1"), Decimal("12345678901234567890.123"), Fraction(1, 3)],
)
def test_number_without_an_exact_float_is_refused(session, value):
    with pytest.raises(ValueError, match="exact"):
        echo(session, value)


@pytest.mark.parametrize(
    "value", [Decimal("1.5"), Fraction(3, 4), Decimal("Infinity"), 0.1, 1e308]
)
def test_number_with_an_exact_float_is_kept(session, value):
    got = echo(session, value)
    assert type(got) is float and got == value


def test_nan_is_kept(session):
    for value in (float("nan"), Decimal("NaN")):
        got = echo(session, value)
        assert got != got


UTC = dt.timezone.utc
PLUS_ONE = dt.timezone(dt.timedelta(hours=1))


@pytest.mark.parametrize(
    "value",
    [
        dt.datetime(2300, 1, 1),
        dt.datetime(2262, 4, 11, 23, 47, 16, 854776),
        dt.datetime(1677, 9, 21, 0, 12, 43, 145224),
        dt.datetime(1, 1, 1),
        dt.datetime(9999, 12, 31, tzinfo=UTC),
        # In range as a wall clock, out of range as an instant.
        dt.datetime(1677, 9, 21, 0, 30, tzinfo=PLUS_ONE),
    ],
)
def test_datetime_outside_the_range_is_refused(session, value):
    with pytest.raises(OverflowError, match="outside the supported range"):
        echo(session, value)


@pytest.mark.parametrize(
    "value",
    [
        dt.datetime(2262, 4, 11, 23, 47, 16, 854775),
        dt.datetime(1677, 9, 21, 0, 12, 43, 145225),
        dt.datetime(1969, 12, 31, 23, 59, 59, 999999, tzinfo=PLUS_ONE),
        dt.date(1, 1, 1),
        dt.date(9999, 12, 31),
        dt.time(23, 59, 59, 999999),
        dt.time(1, 2, 3, tzinfo=PLUS_ONE),
    ],
)
def test_temporal_inside_the_range_is_kept(session, value):
    assert echo(session, value) == value


def test_offset_with_a_fraction_of_a_second_is_refused(session):
    zone = dt.timezone(dt.timedelta(seconds=1, microseconds=5))
    for value in (dt.datetime(2020, 1, 1, tzinfo=zone), dt.time(1, tzinfo=zone)):
        with pytest.raises(ValueError, match="whole number of seconds"):
            echo(session, value)


def test_json_looking_strings_stay_strings():
    db = uni_db.Uni.in_memory()
    db.schema().label("D").property_nullable("p", "string").done().apply()
    session = db.session()
    for label in ("S", "D"):
        with session.tx() as tx:
            tx.execute(
                f"UNWIND $xs AS x CREATE (:{label} {{p: x}})", {"xs": AWKWARD_STRINGS}
            )
            tx.commit()
    for _ in ("unflushed", "flushed"):
        for label in ("S", "D"):
            rows = session.query(f"MATCH (n:{label}) RETURN n.p AS p ORDER BY id(n)")
            assert [r["p"] for r in rows] == AWKWARD_STRINGS
        db.flush()
    rows = session.query("UNWIND $xs AS x RETURN x", {"xs": [*AWKWARD_STRINGS, 1]})
    assert [r["x"] for r in rows] == [*AWKWARD_STRINGS, 1]
