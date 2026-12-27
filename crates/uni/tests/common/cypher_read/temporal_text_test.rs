// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Text that looks like a date is text, and temporal arithmetic is checked.
//!
//! openCypher 9 compares strings by their characters (Comparison3) and has no
//! arithmetic between a string and a duration but concatenation.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context, Result};
use uni_db::{DataType, IndexType, ScalarType, Uni, Value};

/// Text of every shape a temporal value has, in ascending order.
const TEXT: &[&str] = &[
    "+12:00",
    "10",
    "10:00Z",
    "11:00+05:00",
    "2019-W52-7",
    "2020-01-01",
    "2020-01-01T09:00-05:00",
    "2020-01-01T10:00Z",
    "20200101",
    "9",
    "P1M",
    "P30D",
    "P4D",
    "PT1H",
    "PT60M",
    "p1d",
];

async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db
        .session()
        .query(cypher)
        .await
        .with_context(|| cypher.to_string())?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

async fn one(db: &Uni, cypher: &str) -> Result<Value> {
    Ok(rows(db, cypher).await?.remove(0).remove(0))
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

#[tokio::test]
async fn text_that_looks_like_a_date_is_ordered_as_text() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Declared")
        .property("t", DataType::String)
        .apply()
        .await?;
    let descending: Vec<Value> = TEXT.iter().rev().map(|t| text(t)).collect();
    let params = HashMap::from([("ts", Value::List(descending))]);
    let tx = db.session().tx().await?;
    tx.execute_with("UNWIND $ts AS t CREATE (:Declared {t: t}), (:Loose {t: t})")
        .params(params)
        .run()
        .await?;
    tx.commit().await?;

    let ascending: Vec<Vec<Value>> = TEXT.iter().map(|t| vec![text(t)]).collect();
    let all_but_greatest = i64::try_from(TEXT.len() - 1)?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for label in ["Declared", "Loose"] {
            let sorted = format!("MATCH (n:{label}) RETURN n.t AS t ORDER BY t");
            let sorted = rows(&db, &sorted).await?;
            assert_eq!(sorted, ascending, "{label}, flushed: {flushed}");

            let ends = format!("MATCH (n:{label}) RETURN min(n.t), max(n.t)");
            let ends = rows(&db, &ends).await?;
            assert_eq!(ends, [[text("+12:00"), text("p1d")]], "{label}");

            let below = format!("MATCH (n:{label}) WHERE n.t < 'p1d' RETURN count(n)");
            let below = one(&db, &below).await?;
            assert_eq!(below, Value::Int(all_but_greatest), "{label}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn an_operator_takes_text_for_text() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expression, want) in [
        ("'2020-01-01' + 'P1D'", "2020-01-01P1D"),
        ("'P1D' + 'P1D'", "P1DP1D"),
        ("date('2020-01-01') + 'P1D'", "2020-01-01P1D"),
        ("'2020-01-01' + duration('P1D')", "2020-01-01P1D"),
    ] {
        // Folded as a constant, and evaluated on a row.
        for q in [
            format!("RETURN {expression} AS v"),
            format!("UNWIND [1, 2] AS i WITH i, {expression} AS v RETURN DISTINCT v"),
        ] {
            assert_eq!(rows(&db, &q).await?, [[text(want)]], "{q}");
        }
    }
    for expression in [
        "'P1D' * 2",
        "'P1D' / 2",
        "'2020-01-02' - '2020-01-01'",
        "'2020-01-02' - duration('P1D')",
    ] {
        let q = format!("RETURN {expression} AS v");
        assert!(rows(&db, &q).await.is_err(), "{q}");
    }
    Ok(())
}

#[tokio::test]
async fn temporal_arithmetic_is_the_same_on_columns_and_literals() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("E")
        .property("day", DataType::Date)
        .property("at", DataType::DateTime)
        .property("by", DataType::Duration)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:E {day: date('2020-01-31'), at: datetime('2020-01-31T12:00Z'), \
         by: duration('P1M1DT36H')})",
    )
    .await?;
    tx.commit().await?;
    db.flush().await?;
    for (over_column, over_literal, want) in [
        (
            "e.day + e.by",
            "date('2020-01-31') + duration('P1M1DT36H')",
            "2020-03-02",
        ),
        (
            "e.day - e.by",
            "date('2020-01-31') - duration('P1M1DT36H')",
            "2019-12-29",
        ),
        (
            "e.at + e.by",
            "datetime('2020-01-31T12:00Z') + duration('P1M1DT36H')",
            "2020-03-03T00:00Z",
        ),
        (
            "e.by + e.by",
            "duration('P1M1DT36H') + duration('P1M1DT36H')",
            "P2M2DT72H",
        ),
        (
            "e.by * 1.5",
            "duration('P1M1DT36H') * 1.5",
            // Half of a month is 15 days and 5:14:33.
            "P1M16DT71H14M33S",
        ),
    ] {
        for expression in [over_column, over_literal] {
            let q = format!("MATCH (e:E) RETURN toString({expression}) AS v");
            assert_eq!(one(&db, &q).await?, text(want), "{q}");
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_duration_out_of_range_is_an_error() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for expression in [
        "duration({nanoseconds: 9223372036854775807}) + duration({nanoseconds: 1})",
        "-duration({nanoseconds: -9223372036854775807}) + duration({nanoseconds: 1})",
        "duration({nanoseconds: 9223372036854775807}) * 2",
        "duration('P1D') / 0",
        "duration('P1D') * (0.0 / 0.0)",
        "datetime.fromepoch(9223372036854775807, 0)",
    ] {
        for q in [
            format!("RETURN {expression} AS v"),
            format!("UNWIND [1] AS i WITH i, {expression} AS v RETURN v"),
        ] {
            let error = rows(&db, &q).await.expect_err(&q);
            let said = format!("{error:#}").to_lowercase();
            assert!(!said.contains("panic"), "{q}: {said}");
        }
    }
    Ok(())
}

/// A datetime no value can hold is text in a result, and a datetime to `+`,
/// `-` and `ORDER BY`.
#[tokio::test]
async fn a_datetime_out_of_range_moves_and_sorts_as_one() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (expression, want) in [
        (
            "datetime('3000-01-01T00:00Z') + duration('P1D')",
            "3000-01-02T00:00Z",
        ),
        (
            "datetime('3000-01-01T00:00Z') - duration('P1Y')",
            "2999-01-01T00:00Z",
        ),
        // Into the range and out of it.
        (
            "datetime('2263-01-01T00:00Z') - duration('P2Y')",
            "2261-01-01T00:00Z",
        ),
        (
            "datetime('2261-01-01T00:00Z') + duration('P2Y')",
            "2263-01-01T00:00Z",
        ),
        (
            "datetime('3000-01-02T00:00Z') - datetime('3000-01-01T00:00Z')",
            "PT24H",
        ),
    ] {
        let q = format!("RETURN toString({expression}) AS v");
        assert_eq!(one(&db, &q).await?, text(want), "{q}");
    }
    let sorted = rows(
        &db,
        "UNWIND [datetime('3000-01-01T00:00Z'), datetime('2020-01-01T00:00Z'), \
         datetime('1600-01-01T00:00Z')] AS at WITH at ORDER BY at RETURN toString(at)",
    )
    .await?;
    assert_eq!(
        sorted,
        [
            [text("1600-01-01T00:00Z")],
            [text("2020-01-01T00:00Z")],
            [text("3000-01-01T00:00Z")],
        ]
    );
    Ok(())
}

/// Every operator takes a datetime out of range on either side, as a constant
/// and as a column.
#[tokio::test]
async fn every_operator_takes_a_datetime_out_of_range() -> Result<()> {
    const OLD: &str = "datetime('1600-01-01T00:00Z')";
    // 05:00Z, so after `OLD`; its characters are before those of `OLD`.
    const OLD_WEST: &str = "datetime('1600-01-01T00:00-05:00')";
    const LAST: &str = "datetime('2262-01-01T00:00Z')";
    const NEXT: &str = "datetime('2263-01-01T00:00Z')";
    // Five digits, whose `+` is before any digit.
    const FAR: &str = "datetime({year: 12000, month: 1, day: 1})";
    const LOCAL: &str = "localdatetime('1600-01-01T00:00')";
    const LOCAL_NOW: &str = "localdatetime('2020-01-01T00:00')";

    let db = Uni::in_memory().build().await?;
    let truth = |b| Value::Bool(b);
    let mut cases: Vec<(String, Value)> = Vec::new();
    for (less, greater) in [
        (OLD, LAST),
        (LAST, NEXT),
        (OLD, NEXT),
        (OLD, OLD_WEST),
        (NEXT, FAR),
        (LAST, FAR),
        (LOCAL, LOCAL_NOW),
    ] {
        for (l, op, r, holds) in [
            (less, "<", greater, true),
            (less, "<=", greater, true),
            (less, ">", greater, false),
            (less, ">=", greater, false),
            (less, "=", greater, false),
            (less, "<>", greater, true),
            (greater, "<", less, false),
            (greater, ">=", less, true),
        ] {
            cases.push((format!("{l} {op} {r}"), truth(holds)));
        }
    }
    cases.extend([
        (format!("{OLD} = {OLD}"), truth(true)),
        (format!("{OLD} <= {OLD}"), truth(true)),
        (format!("{OLD} < {OLD}"), truth(false)),
        // One with an offset and one without.
        (format!("{OLD} < {LOCAL_NOW}"), Value::Null),
        (format!("{LAST} > {LOCAL}"), Value::Null),
        (format!("{OLD} < 1"), Value::Null),
        (format!("toString({NEXT} - {LAST})"), text("P1Y")),
        (format!("toString({LAST} - {NEXT})"), text("P-1Y")),
        (format!("toString({OLD_WEST} - {OLD})"), text("PT5H")),
        (
            format!("toString({NEXT} + duration('P1D'))"),
            text("2263-01-02T00:00Z"),
        ),
        (
            format!("toString(duration('P1D') + {NEXT})"),
            text("2263-01-02T00:00Z"),
        ),
        (
            format!("toString({NEXT} - duration('P1D'))"),
            text("2262-12-31T00:00Z"),
        ),
    ]);
    for (expression, want) in &cases {
        for q in in_every_place(expression) {
            assert_eq!(&one(&db, &q).await?, want, "{q}");
        }
    }
    for expression in [
        format!("{NEXT} * 2"),
        format!("2 * {NEXT}"),
        format!("{NEXT} / 2"),
        format!("{NEXT} % 2"),
        format!("{NEXT} * {NEXT}"),
        format!("{NEXT} - 1"),
        format!("{NEXT} - '2020-01-01'"),
    ] {
        for q in in_every_place(&expression) {
            let error = rows(&db, &q).await.expect_err(&q);
            let said = format!("{error:#}").to_lowercase();
            assert!(!said.contains("panic"), "{q}: {said}");
        }
    }
    Ok(())
}

/// `a - b` is `duration.between(b, a)`, in range or not and on every route:
/// months, days and time for dates; months and time for datetimes, as in the
/// examples of TCK Temporal10.
#[tokio::test]
async fn subtraction_has_one_meaning_for_every_instant() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (from, to) in [
        ("2019-01-01T00:00", "2020-03-04T04:00"),
        // Into the range of a value, out of it, and outside on either side.
        ("1677-01-01T00:00", "1678-03-04T04:00"),
        ("2261-06-01T00:00", "2262-08-04T04:00"),
        ("1500-01-01T00:00", "1501-03-04T04:00"),
        ("3000-01-01T00:00", "3001-03-04T04:00"),
    ] {
        let date = |at: &str| format!("date('{}')", &at[..10]);
        for (from, to, forward, back) in [
            (
                format!("datetime('{from}Z')"),
                format!("datetime('{to}Z')"),
                "P1Y2MT76H",
                "P-1Y-2MT-76H",
            ),
            (
                format!("localdatetime('{from}')"),
                format!("localdatetime('{to}')"),
                "P1Y2MT76H",
                "P-1Y-2MT-76H",
            ),
            (date(from), date(to), "P1Y2M3D", "P-1Y-2M-3D"),
        ] {
            for (expression, want) in [
                (format!("toString({to} - {from})"), forward),
                (format!("toString(duration.between({from}, {to}))"), forward),
                (format!("toString({from} - {to})"), back),
                (format!("toString(duration.between({to}, {from}))"), back),
            ] {
                for q in in_every_place(&expression) {
                    assert_eq!(one(&db, &q).await?, text(want), "{q}");
                }
            }
        }
    }
    Ok(())
}

/// `expression` over constants, over columns, and over values whose type is
/// known only when the statement runs.
fn in_every_place(expression: &str) -> [String; 3] {
    // `date('` or `datetime('`. Each constructor's text becomes a column of texts, which it then reads.
    let mut body = String::new();
    let mut texts = Vec::new();
    for (i, part) in expression.split("e('").enumerate() {
        if i == 0 {
            body.push_str(part);
            continue;
        }
        let (literal, rest) = part.split_once('\'').expect("a closing quote");
        body.push_str(&format!("e(t[{}]", texts.len()));
        body.push_str(rest);
        texts.push(format!("'{literal}'"));
    }
    [
        format!("RETURN {expression} AS v"),
        format!("UNWIND [1] AS i WITH i, {expression} AS v RETURN v"),
        format!("UNWIND [[{}]] AS t RETURN {body} AS v", texts.join(", ")),
    ]
}

/// The two sides as columns of one row, typed when the statement is planned.
#[tokio::test]
async fn projected_datetimes_out_of_range_compare_and_subtract() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (l, r) in [
        ("1600-01-01T00:00Z", "1600-01-01T00:00-05:00"),
        ("1600-01-01T19:00Z", "1600-01-02T00:00Z"),
        ("2262-01-01T00:00Z", "2262-01-01T05:00Z"),
        ("2263-01-01T00:00Z", "2263-01-01T05:00Z"),
        // One in range and one out of it.
        ("1677-09-21T00:00Z", "1677-09-21T05:00Z"),
        ("2262-04-11T23:00Z", "2262-04-12T04:00Z"),
    ] {
        let q = format!(
            "UNWIND [1] AS i WITH i, datetime('{l}') AS l, datetime('{r}') AS r \
             RETURN l < r, l > r, r >= l, l = r, toString(r - l), \
                    l < datetime('{r}'), datetime('{l}') < r, toString(r - datetime('{l}'))"
        );
        let want = [
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(false),
            text("PT5H"),
            Value::Bool(true),
            Value::Bool(true),
            text("PT5H"),
        ];
        assert_eq!(rows(&db, &q).await?, [want], "{q}");
    }
    Ok(())
}

/// A bound out of range on a property keeps every row it holds for, whether the
/// row is in memory or in storage, with an index or without.
#[tokio::test]
async fn a_bound_out_of_range_keeps_every_row() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("E")
        .property_nullable("at", DataType::DateTime)
        .property_nullable("stamp", DataType::Timestamp)
        .property_nullable("spelled", DataType::String)
        .property_nullable("indexed", DataType::String)
        .index("indexed", IndexType::Scalar(ScalarType::BTree))
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    // 05:00Z: after midnight, though `-` is before `Z`.
    tx.execute(
        "CREATE (:E {at: datetime('2020-01-01T00:00Z'), stamp: datetime('2020-01-01T00:00Z'), \
         spelled: '1600-01-01T00:00-05:00', indexed: '1600-01-01T00:00-05:00', \
         loose: datetime('1600-01-01T00:00-05:00'), now: datetime('2020-01-01T00:00Z')})",
    )
    .await?;
    tx.commit().await?;
    for flushed in [false, true] {
        if flushed {
            db.flush().await?;
        }
        for (filter, count) in [
            ("e.at > datetime('1600-01-01T00:00Z')", 1),
            ("e.at < datetime('1600-01-01T00:00Z')", 0),
            ("datetime('3000-01-01T00:00Z') > e.at", 1),
            ("e.at <> datetime('3000-01-01T00:00Z')", 1),
            ("e.at = datetime('3000-01-01T00:00Z')", 0),
            ("e.stamp > datetime('1600-01-01T00:00Z')", 1),
            ("e.stamp < datetime('3000-01-01T00:00Z')", 1),
            ("datetime('3000-01-01T00:00Z') < e.stamp", 0),
            ("e.stamp <> datetime('3000-01-01T00:00Z')", 1),
            ("e.stamp = datetime('3000-01-01T00:00Z')", 0),
            ("e.now < datetime('3000-01-01T00:00Z')", 1),
            ("e.loose < e.now", 1),
            ("e.loose < e.at", 1),
            ("e.loose > datetime('1600-01-01T00:00Z')", 1),
            ("e.loose < datetime('1600-01-01T00:00Z')", 0),
            ("e.spelled > datetime('1600-01-01T00:00Z')", 1),
            ("datetime('1600-01-01T00:00Z') < e.spelled", 1),
            ("e.spelled < '1600-01-01T00:00Z'", 0),
            ("e.indexed > '1600-01-01T00:00Z'", 1),
            ("e.indexed < '1600-01-01T00:00Z'", 0),
            ("e.indexed >= e.spelled", 1),
            // Other text compares by its characters.
            ("e.indexed < '1600-01-01T00:00Zulu'", 1),
        ] {
            let q = format!("MATCH (e:E) WHERE {filter} RETURN count(e) AS c");
            assert_eq!(
                one(&db, &q).await?,
                Value::Int(count),
                "{q} flushed={flushed}"
            );
        }
        let q = "MATCH (e:E) WHERE e.indexed > $bound RETURN count(e) AS c";
        let result = db
            .session()
            .query_with(q)
            .param("bound", "1600-01-01T00:00Z")
            .fetch_all()
            .await?;
        assert_eq!(result.rows()[0].get::<i64>("c")?, 1, "flushed={flushed}");
    }
    Ok(())
}
