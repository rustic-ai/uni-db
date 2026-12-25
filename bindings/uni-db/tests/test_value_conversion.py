"""Every stored ``Value`` variant must survive the Python boundary.

``convert.rs::value_to_py`` matches on ``uni_common::Value``, which is
``#[non_exhaustive]``. Because uni-db is a separate crate the match needs a
wildcard, so rustc cannot warn when a variant is added upstream. That wildcard
used to return ``None`` — and the ``SparseVector`` and ``BinaryVector`` arms
above it exist only because each was added *after* a release had already shipped
silently dropping that property.

The wildcard now raises. This file is the behavioural half: it pins that the
variants reachable from Python round-trip to real values rather than ``None``,
so a regression surfaces as a failing assert instead of a quietly missing field.
"""

import datetime

import pytest

import uni_db


def _one_row(query: str):
    db = uni_db.UniBuilder.temporary().build()
    result = db.session().query(query)
    assert len(result) == 1
    return result[0]


def test_scalar_variants_do_not_become_none():
    row = _one_row("RETURN 'hello' AS s, 42 AS i, 1.5 AS f, true AS b, null AS n")
    assert row["s"] == "hello", f"String became {row['s']!r}"
    assert row["i"] == 42, f"Int became {row['i']!r}"
    assert row["f"] == 1.5, f"Float became {row['f']!r}"
    assert row["b"] is True, f"Bool became {row['b']!r}"
    # Null is the one variant that legitimately converts to None.
    assert row["n"] is None


def test_list_and_map_variants_do_not_become_none():
    row = _one_row("RETURN [1, 2, 3] AS lst, {a: 1, b: 'x'} AS m")
    assert row["lst"] == [1, 2, 3], f"List became {row['lst']!r}"
    assert row["m"] == {"a": 1, "b": "x"}, f"Map became {row['m']!r}"


def test_temporal_variant_does_not_become_none():
    row = _one_row("RETURN date('2024-01-15') AS d")
    assert row["d"] is not None, "Temporal became None at the Python boundary"
    assert row["d"] == datetime.date(2024, 1, 15), f"Temporal became {row['d']!r}"


def test_vector_variant_does_not_become_none():
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("V").property("v", uni_db.DataType.vector(3)).apply()

    session = db.session()
    tx = session.tx()
    tx.execute("CREATE (:V {v: [1.0, 2.0, 3.0]})")
    tx.commit()

    result = session.query("MATCH (n:V) RETURN n.v AS v")
    got = result[0]["v"]
    assert got is not None, "Vector became None at the Python boundary"
    assert list(got) == [1.0, 2.0, 3.0], f"Vector became {got!r}"


def test_bytes_variant_does_not_become_none():
    db = uni_db.UniBuilder.temporary().build()
    db.schema().label("B").property("raw", uni_db.DataType.BYTES()).apply()

    session = db.session()
    tx = session.tx()
    tx.execute("CREATE (:B {raw: $v})", {"v": b"\x00\x01\xff"})
    tx.commit()

    result = session.query("MATCH (n:B) RETURN n.raw AS raw")
    got = result[0]["raw"]
    assert got is not None, "Bytes became None at the Python boundary"
    assert bytes(got) == b"\x00\x01\xff", f"Bytes became {got!r}"


EVERY_VALUE = [
    None,
    True,
    0,
    -(2**63),
    2**63 - 1,
    -0.0,
    1.0,
    float("inf"),
    "123",
    "[1]",
    "2024-01-01",
    b"\x02\x05",
    [2, 5],
    [1, None, "a"],
    datetime.date(1969, 12, 31),
    datetime.time(12, 30, 0, 1),
    datetime.datetime(2024, 1, 1, 12, 0, 0, 1),
    datetime.datetime(
        2024, 1, 1, tzinfo=datetime.timezone(datetime.timedelta(hours=1))
    ),
    datetime.timedelta(days=1, seconds=2, microseconds=3),
    uni_db.Duration(hours=24),
    uni_db.CalendarDuration(months=1, days=2, nanoseconds=3),
    uni_db.DateTime(2024, 1, 1, 12, 0, 0, 1, nanosecond=2),
    uni_db.Time(12, 30, nanosecond=1),
    uni_db.WideDate(12024, 1, 1),
]


def _same(a, b):
    """Equal, of one type, and with one sign of zero."""
    return type(a) is type(b) and a == b and repr(a) == repr(b)


@pytest.mark.parametrize("flushed", [False, True])
@pytest.mark.parametrize("declared", [False, True])
def test_every_value_comes_back_from_storage(declared, flushed):
    db = uni_db.UniBuilder.temporary().build()
    if declared:
        db.schema().label("P").property_nullable("p", uni_db.DataType.JSON()).apply()
    session = db.session()
    tx = session.tx()
    for i, value in enumerate(EVERY_VALUE):
        tx.execute_with("CREATE (:P {i: $i, p: $v})").param("i", i).param(
            "v", value
        ).run()
    tx.commit()
    if flushed:
        db.flush()
    rows = session.query("MATCH (n:P) RETURN n.p AS p ORDER BY n.i")
    changed = [
        (want, row["p"])
        for want, row in zip(EVERY_VALUE, rows, strict=True)
        if not _same(want, row["p"])
    ]
    assert not changed


@pytest.mark.parametrize("nested", [False, True])
def test_every_value_comes_back_from_a_statement(nested):
    session = uni_db.UniBuilder.temporary().build().session()
    changed = []
    for value in EVERY_VALUE:
        value = {"a": [value]} if nested else value
        got = session.query("UNWIND [$v] AS x RETURN x", {"v": value})[0]["x"]
        if not _same(value, got):
            changed.append((value, got))
    assert not changed


def test_a_map_with_the_keys_of_a_path_is_a_dict():
    session = uni_db.UniBuilder.temporary().build().session()
    value = {"nodes": [1], "relationships": [2]}
    assert session.query("RETURN $v AS v", {"v": value})[0]["v"] == value


def test_a_duration_beyond_a_timedelta_is_kept():
    session = uni_db.UniBuilder.temporary().build().session()
    got = session.query("RETURN duration({months: 2147483647}) AS d")[0]["d"]
    assert got == uni_db.CalendarDuration(months=2147483647)
