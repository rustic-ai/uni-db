// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which value an operation answers with once equal values have become one, and
//! the shapes the tables of `value_semantics` do not have: batches of `MERGE`,
//! a join of two zoned columns, windows over a column of any value.
//!
//! openCypher compares zoned datetimes by their instant and points by their
//! coordinates, and `DISTINCT`, grouping, `MERGE` and window peers follow.

// Rust guideline compliant

use anyhow::Result;
use uni_common::core::schema::PointType;
use uni_db::{DataType, Uni, Value};

const UTC: &str = "datetime('2020-01-01T10:00:00Z')";
const OFFSET: &str = "datetime('2020-01-01T11:00:00+01:00')";
/// Makes the row executor run the whole statement.
const ROW_PLAN: &str = "CALL uni.admin.compactionStatus() YIELD l1_runs ";

async fn column(db: &Uni, query: &str) -> Result<Vec<Value>> {
    let result = db.session().query(query).await?;
    Ok(result
        .rows()
        .iter()
        .map(|row| row.values()[0].clone())
        .collect())
}

async fn run(db: &Uni, statement: &str) -> Result<()> {
    let tx = db.session().tx().await?;
    tx.execute(statement).await?;
    tx.commit().await?;
    Ok(())
}

/// Every row of a batch finds the node the first one made or that was stored,
/// flushed or not, with a declared property or without.
#[tokio::test]
async fn merge_finds_a_point_and_an_instant() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Declared")
        .property_nullable("at", DataType::Point(PointType::Cartesian2D))
        .property_nullable("t", DataType::DateTime)
        .done()
        .apply()
        .await?;
    let point = "point({x: 1.0, y: 2.0})";
    for label in ["Declared", "Loose"] {
        for (key, stored, sought) in [("at", point, point), ("t", UTC, OFFSET)] {
            let merge = format!("UNWIND range(1, 3) AS i MERGE (n:{label} {{{key}: {sought}}})");
            let count = format!("MATCH (n:{label}) WHERE n.{key} IS NOT NULL RETURN count(*)");
            run(&db, &format!("CREATE (:{label} {{{key}: {stored}}})")).await?;
            run(&db, &merge).await?;
            assert_eq!(column(&db, &count).await?, [Value::Int(1)], "{merge}");
            db.flush().await?;
            run(&db, &merge).await?;
            assert_eq!(
                column(&db, &count).await?,
                [Value::Int(1)],
                "{merge}, flushed"
            );
        }
        run(
            &db,
            &format!("MERGE (:{label} {{at: point({{x: 2.0, y: 1.0}})}})"),
        )
        .await?;
        let points = format!("MATCH (n:{label}) WHERE n.at IS NOT NULL RETURN count(*)");
        assert_eq!(column(&db, &points).await?, [Value::Int(2)], "{label}");
    }
    Ok(())
}

/// One instant in two offsets is one row, which shows the first of the two and
/// not its UTC form.
#[tokio::test]
async fn one_instant_is_one_row_and_keeps_its_offset() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property("t", DataType::DateTime)
        .done()
        .apply()
        .await?;
    let first = column(&db, &format!("RETURN {OFFSET}")).await?;
    let second = column(&db, &format!("RETURN {UTC}")).await?;
    for prefix in ["", ROW_PLAN] {
        for tail in ["WITH DISTINCT t RETURN t", "WITH t, count(*) AS c RETURN t"] {
            let query = format!("{prefix}UNWIND [{OFFSET}, {UTC}] AS t {tail}");
            assert_eq!(column(&db, &query).await?, first, "{query}");
        }
    }

    run(
        &db,
        &format!("CREATE (:T {{t: {OFFSET}}}), (:T {{t: {UTC}}})"),
    )
    .await?;
    for query in [
        "MATCH (n:T) RETURN DISTINCT n.t",
        "MATCH (n:T) RETURN n.t, count(*)",
        "MATCH (n:T) RETURN n.t UNION MATCH (n:T) RETURN n.t",
    ] {
        let got = column(&db, query).await?;
        assert!(got == first || got == second, "{query}: {got:?}");
    }
    Ok(())
}

/// Two zoned columns join by the instant, and a null joins nothing.
#[tokio::test]
async fn zoned_columns_join_by_instant() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("A")
        .property("id", DataType::Int64)
        .property_nullable("t", DataType::DateTime)
        .done()
        .label("B")
        .property("id", DataType::Int64)
        .property_nullable("t", DataType::DateTime)
        .done()
        .apply()
        .await?;
    run(
        &db,
        &format!(
            "CREATE (:A {{id: 1, t: {UTC}}}), (:A {{id: 2}}), \
             (:B {{id: 10, t: {OFFSET}}}), (:B {{id: 20, t: {UTC}}}), (:B {{id: 30}}), \
             (:B {{id: 40, t: datetime('2020-01-01T10:00:00+01:00')}})"
        ),
    )
    .await?;
    let ids = "RETURN a.id * 100 + b.id AS v ORDER BY v";
    let want = [Value::Int(110), Value::Int(120)];
    for filter in ["a.t = b.t", "CASE WHEN a.t = b.t THEN true ELSE false END"] {
        let query = format!("MATCH (a:A), (b:B) WHERE {filter} {ids}");
        assert_eq!(column(&db, &query).await?, want, "{query}");
    }
    Ok(())
}

/// A window over values of several types ranks and picks as `ORDER BY` orders:
/// text before numbers, and `1` beside `1.0`.
#[tokio::test]
async fn windows_order_values_of_any_type() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run(
        &db,
        "CREATE (:W {v: 2.5}), (:W {v: 1.0}), (:W {v: 1}), (:W {v: -1}), (:W {v: 'b'})",
    )
    .await?;
    let ranks = [1, 2, 3, 3, 5].map(Value::Int);
    for prefix in ["", ROW_PLAN] {
        let rank =
            format!("{prefix}MATCH (n:W) WITH rank() OVER (ORDER BY n.v) AS r RETURN r ORDER BY r");
        assert_eq!(column(&db, &rank).await?, ranks, "{rank}");
    }
    let extremes = db
        .session()
        .query("MATCH (n:W) RETURN min(n.v) OVER () AS lo, max(n.v) OVER () AS hi")
        .await?;
    assert_eq!(extremes.rows().len(), 5);
    for row in extremes.rows() {
        assert_eq!(
            row.values(),
            [Value::String("b".into()), Value::Float(2.5)],
            "min and max of a window"
        );
    }
    Ok(())
}

/// A simple `CASE` chooses by `=`, for values that Arrow compares by their
/// cells: `[null] = [null]` is null and chooses nothing.
#[tokio::test]
async fn simple_case_compares_values() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE (:C {l: [1, 2], m: {a: 1}, n: 1})").await?;
    for (subject, when, same) in [
        ("c.l", "[1.0, 2]", true),
        ("c.l", "[1, 3]", false),
        ("c.m", "{a: 1.0}", true),
        ("c.n", "1.0", true),
        ("c.n", "'1'", false),
        ("[null]", "[null]", false),
        (UTC, OFFSET, true),
    ] {
        let query = format!("MATCH (c:C) RETURN CASE {subject} WHEN {when} THEN 1 ELSE 0 END");
        let want = [Value::Int(i64::from(same))];
        assert_eq!(column(&db, &query).await?, want, "{query}");
    }
    Ok(())
}

/// Two vectors that differ only in the sign of a zero are equal.
#[tokio::test]
async fn vectors_compare_by_their_numbers() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("V")
        .property("id", DataType::Int64)
        .property("e", DataType::Vector { dimensions: 2 })
        .done()
        .apply()
        .await?;
    run(
        &db,
        "CREATE (:V {id: 1, e: [0.0, 1.0]}), (:V {id: 2, e: [-0.0, 1.0]}), \
         (:V {id: 3, e: [1.0, 1.0]})",
    )
    .await?;
    let query = "MATCH (a:V {id: 1}), (b:V) WHERE a.e = b.e RETURN b.id AS v ORDER BY v";
    assert_eq!(column(&db, query).await?, [Value::Int(1), Value::Int(2)]);
    Ok(())
}

/// A condition of the row executor takes a boolean or null, as in a plan that
/// runs on columns; anything else dropped the row in silence.
#[tokio::test]
async fn a_condition_that_is_no_boolean_is_an_error() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    run(&db, "CREATE (:K {s: 'true', i: 1, b: true})").await?;
    for condition in ["n.s", "n.i"] {
        for with in ["", "WITH n "] {
            let query = format!("{ROW_PLAN}MATCH (n:K) {with}WHERE {condition} RETURN count(*)");
            let error = column(&db, &query).await.expect_err(&query).to_string();
            assert!(error.contains("boolean"), "{query}: {error}");
        }
    }
    for (condition, kept) in [("n.b", 1), ("n.missing", 0)] {
        let query = format!("{ROW_PLAN}MATCH (n:K) WITH n WHERE {condition} RETURN count(*)");
        assert_eq!(column(&db, &query).await?, [Value::Int(kept)], "{query}");
    }
    Ok(())
}
