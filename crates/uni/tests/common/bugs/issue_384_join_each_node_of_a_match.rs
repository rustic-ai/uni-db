// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! #384: every node that a `MATCH` ties to earlier rows by an equality is
//! joined on it, however many the clause has.
//!
//! `UNWIND $e AS e MATCH (a), (b) WHERE id(a) = e.a AND id(b) = e.b` joined
//! `b` on its key and multiplied the rows with every `a`; a third node made it
//! cubic. The key did not have to be an `id()`.

use std::collections::HashMap;

use anyhow::{Result, ensure};
use uni_db::{DataType, Uni, Value};

const N: i64 = 40;

async fn fixture(flushed: bool) -> Result<(Uni, Value)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("C")
        .property("k", DataType::Int64)
        .property("s", DataType::String)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "UNWIND range(0, {}) AS i CREATE (:C {{k: i, s: 's' + i}}), (:Loose {{k: i}})",
        N - 1
    ))
    .await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    let ids = db
        .session()
        .query("MATCH (c:C) RETURN id(c) AS v ORDER BY c.k")
        .await?;
    let ids: Vec<i64> = ids
        .rows()
        .iter()
        .map(|row| row.get("v"))
        .collect::<Result<_, _>>()?;
    let rows = (0..ids.len()).map(|i| {
        let to = i / 10;
        Value::Map(HashMap::from([
            ("a".to_string(), Value::Int(ids[i])),
            ("b".to_string(), Value::Int(ids[to])),
            ("ka".to_string(), Value::Int(i as i64)),
            ("kb".to_string(), Value::Int(to as i64)),
            ("sa".to_string(), Value::String(format!("s{i}"))),
        ]))
    });
    Ok((db, Value::List(rows.collect())))
}

/// Each `WHERE` finds, for the row `i` of `$e`, the nodes `i` and `i / 10`.
const CASES: &[(&str, &str)] = &[
    ("(a:C), (b:C)", "id(a) = e.a AND id(b) = e.b"),
    ("(a:C), (b:C)", "id(b) = e.b AND id(a) = e.a"),
    ("(a:C), (b:C)", "e.a = id(a) AND e.b = id(b)"),
    ("(a:C), (b:C)", "a.k = e.ka AND b.k = e.kb"),
    ("(a:C), (b:C)", "a.s = e.sa AND b.k = e.kb"),
    ("(a:C), (b:C)", "id(a) = e.a AND b.k = e.kb AND a.k >= b.k"),
    ("(a:C), (b:C)", "id(a) = e.a AND b.k = a.k / 10"),
    ("(a:Loose), (b:Loose)", "a.k = e.ka AND b.k = e.kb"),
    ("(a), (b)", "id(a) = e.a AND id(b) = e.b"),
    (
        "(a:C), (b:C), (c:C)",
        "id(a) = e.a AND id(b) = e.b AND id(c) = e.a",
    ),
    (
        "(a:C), (b:C), (c:C)",
        "a.k = e.ka AND c.k = a.k AND b.k = e.kb",
    ),
    (
        "(c:C), (b:C), (a:C)",
        "a.k = e.ka AND c.k = a.k AND b.k = e.kb",
    ),
];

#[tokio::test]
async fn each_node_of_a_match_is_joined_on_its_key() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let (db, rows) = fixture(flushed).await?;
        for (pattern, condition) in CASES {
            for head in [
                "UNWIND $e AS e",
                "UNWIND $e AS x WITH x AS e",
                "UNWIND $e AS x WITH x.a AS a0, x AS e",
            ] {
                let query = format!(
                    "{head} MATCH {pattern} WHERE {condition} \
                     RETURN e.ka AS i, a.k AS a, b.k AS b ORDER BY i"
                );
                let (read, profile) = db
                    .session()
                    .query_with(&query)
                    .param("e", rows.clone())
                    .profile()
                    .await?;
                let got: Vec<(i64, i64, i64)> = read
                    .rows()
                    .iter()
                    .map(|r| Ok((r.get("i")?, r.get("a")?, r.get("b")?)))
                    .collect::<Result<_>>()?;
                let want: Vec<_> = (0..N).map(|i| (i, i, i / 10)).collect();
                if got != want {
                    wrong.push(format!("flushed={flushed} {query}: {got:?}"));
                }
                let widest = profile
                    .runtime_stats
                    .iter()
                    .filter_map(|op| op.actual_rows.map(|rows| (rows, op.operator.clone())))
                    .max();
                if widest
                    .as_ref()
                    .is_some_and(|(rows, _)| *rows > 2 * N as usize)
                {
                    wrong.push(format!(
                        "flushed={flushed} {query}: {widest:?}, declined {:?}",
                        read.metrics().rewrites_declined_by_reason
                    ));
                }
            }
        }
    }
    ensure!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
