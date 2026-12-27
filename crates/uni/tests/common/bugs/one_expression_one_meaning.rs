// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An expression means the same in every clause and over every carrier.
//!
//! Text cut out of other text is text to every string predicate, a write
//! computes what a projection returns, a date inside a map argument is still a
//! date, and a window groups equal instants as an aggregation does.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

fn int(i: i64) -> Value {
    Value::Int(i)
}

/// The rows of `cypher`, as value vectors.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// The single value of a one-row, one-column query.
async fn scalar(db: &Uni, cypher: &str) -> Result<Value> {
    let rows = rows(db, cypher).await?;
    anyhow::ensure!(
        rows.len() == 1 && rows[0].len() == 1,
        "{cypher}: expected one cell, got {rows:?}"
    );
    Ok(rows[0][0].clone())
}

/// Commits each statement in one transaction.
async fn write(db: &Uni, statements: &[&str]) -> Result<()> {
    let tx = db.session().tx().await?;
    for statement in statements {
        tx.execute(statement).await?;
    }
    tx.commit().await?;
    Ok(())
}

/// String predicates over the output of `trim`, `left` and `right`.
#[tokio::test]
async fn string_predicates_read_text_cut_from_text() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE (:S {v: ' abc '})"]).await?;
    let mut wrong = Vec::new();
    for v in ["' abc '", "n.v"] {
        for expr in [
            "trim(V) CONTAINS 'b'",
            "trim(V) STARTS WITH 'a'",
            "trim(V) ENDS WITH 'c'",
            "ltrim(V) STARTS WITH 'a'",
            "rtrim(V) ENDS WITH 'c'",
            "left(V, 2) ENDS WITH 'a'",
            "right(V, 2) STARTS WITH 'c'",
            "trim(V) =~ 'a.c'",
            "trim(V) IN ['abc']",
            "trim(V) = 'abc'",
            "size(trim(V)) = 3",
            "toUpper(trim(V)) = 'ABC'",
            "trim(V) + 'd' = 'abcd'",
            "reverse(left(V, 2)) = 'a '",
        ] {
            let q = format!("MATCH (n:S) RETURN {}", expr.replace('V', v));
            match scalar(&db, &q).await {
                Ok(Value::Bool(true)) => {}
                other => wrong.push(format!("{q} => {other:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "want true\n{}", wrong.join("\n"));
    Ok(())
}

/// `None` as the expected value asks only that both agree.
#[tokio::test]
async fn a_write_computes_what_a_projection_returns() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    write(&db, &["CREATE (:In {i: 1, f: 1.0, neg: -1, s: 'abc', ws: '\\u2003a\\u2003', z: 0, n: 9007199254740992, m: 9007199254740993})"]).await?;
    let t = Value::Bool(true);
    let mut wrong = Vec::new();
    for (expr, want) in [
        ("nullIf(n.i, n.f)", Some(Value::Null)),
        ("toString(sqrt(n.neg))", None),
        ("sqrt(n.neg) IS NULL", None),
        ("trim(n.ws)", None),
        ("size(trim(n.ws))", None),
        ("left(n.s, n.neg)", None),
        ("ln(n.i)", None),
        ("log(n.z)", None),
        ("[null, n.i] < [null, 2]", Some(Value::Null)),
        ("n.i = n.f", Some(t.clone())),
        ("n.n = n.m", Some(Value::Bool(false))),
        ("[n.i] = [n.f]", Some(t.clone())),
        ("n.i IN [n.f]", Some(t)),
        ("toInteger(' 12 ')", None),
        ("substring(n.s, n.neg)", None),
        ("n.i / n.z", None),
        ("toString(n.f)", Some(Value::String("1.0".to_owned()))),
        ("round(-1.5)", None),
        ("n.i ^ 2", Some(Value::Float(1.0))),
        ("n.neg % 3", Some(int(-1))),
        ("split(n.s, '')", None),
        ("sign(n.neg)", Some(int(-1))),
    ] {
        let read = scalar(&db, &format!("MATCH (n:In) RETURN {expr}")).await;
        let session = db.session();
        let tx = session.tx().await?;
        let wrote = tx
            .query(&format!(
                "MATCH (n:In) CREATE (o:Out) SET o.v = {expr} RETURN o.v AS v"
            ))
            .await
            .map_err(anyhow::Error::from)
            .map(|r| r.rows()[0].values()[0].clone());
        tx.rollback();
        let show = |r: &Result<Value>| match r {
            Ok(v) => format!("{v:?}"),
            Err(e) => {
                eprintln!("{expr}: {e}");
                "error".to_string()
            }
        };
        let (r, w) = (show(&read), show(&wrote));
        let want = want.map(|v| format!("{v:?}"));
        if r != w || want.as_ref().is_some_and(|x| *x != r) {
            wrong.push(format!("{expr}: RETURN {r}, SET {w}, want {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Two spellings of one instant are one partition, and one group.
#[tokio::test]
async fn a_window_partitions_datetimes_as_grouping_does() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("E")
        .property("t", DataType::DateTime)
        .apply()
        .await?;
    write(
        &db,
        &[
            "CREATE (:E {t: datetime('2020-01-01T00:00:00Z')})",
            "CREATE (:E {t: datetime('2020-01-01T01:00:00+01:00')})",
            "CREATE (:E {t: datetime('2021-01-01T00:00:00Z')})",
        ],
    )
    .await?;
    let sizes = |rows: Vec<Vec<Value>>| {
        let mut v: Vec<String> = rows.iter().map(|r| format!("{:?}", r[0])).collect();
        v.sort();
        v
    };
    let mut grouped = Vec::new();
    for row in rows(&db, "MATCH (e:E) RETURN count(*) AS c, e.t AS t").await? {
        let Value::Int(c) = row[0] else {
            anyhow::bail!("count is not an int: {row:?}")
        };
        for _ in 0..c {
            grouped.push(vec![int(c)]);
        }
    }
    let windowed = rows(
        &db,
        "MATCH (e:E) RETURN count(*) OVER (PARTITION BY e.t) AS c",
    )
    .await?;
    assert_eq!(sizes(windowed), sizes(grouped));
    Ok(())
}

/// A date inside a map argument reaches a procedure as a date.
#[tokio::test]
async fn a_date_nested_in_a_procedure_argument_is_a_date() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let want = scalar(&db, "RETURN date('2020-01-01')").await?;
    let mut wrong = Vec::new();
    for value in ["date('2020-01-01')", "[date('2020-01-01')][0]"] {
        let q =
            format!("CALL uni.create.vNode(['P'], {{born: {value}}}) YIELD node RETURN node.born");
        match scalar(&db, &q).await {
            Ok(got) if got == want => {}
            other => wrong.push(format!("{q} => {other:?}, want {want:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
