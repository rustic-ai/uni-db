// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `SET n:Label` holds the vertex to the label's constraints, and
//! `REMOVE n:Label` releases them.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, Value};

use super::{rows, write};

async fn db() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    write(
        &db,
        &[
            "CREATE LABEL P (k STRING, age INT)",
            "CREATE LABEL Q (k STRING, age INT)",
            "CREATE CONSTRAINT pk ON (n:P) ASSERT n.k IS UNIQUE",
            "CREATE CONSTRAINT page ON (n:P) ASSERT n.age >= 18",
            "CREATE CONSTRAINT phas ON (n:P) ASSERT EXISTS(n.age)",
        ],
    )
    .await?;
    Ok(db)
}

/// Adding a label is refused when the vertex breaks one of its constraints.
#[tokio::test]
async fn adding_a_label_checks_its_constraints() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        for (what, props, want) in [
            ("a key that is held", "k: 'a', age: 20", false),
            ("a failing CHECK", "k: 'b', age: 3", false),
            ("a missing property", "k: 'c'", false),
            ("a valid vertex", "k: 'd', age: 20", true),
        ] {
            let db = db().await?;
            write(&db, &["CREATE (:P {k: 'a', age: 20})"]).await?;
            write(&db, &[&format!("CREATE (:Q {{{props}}})")]).await?;
            if flushed {
                db.flush().await?;
            }
            let got = write(&db, &["MATCH (n:Q) SET n:P"]).await;
            if got.is_ok() != want {
                wrong.push(format!("{what}, flushed {flushed}: {got:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The key of a vertex that got its label by `SET` is held like any other.
#[tokio::test]
async fn a_relabeled_vertex_holds_its_key() -> Result<()> {
    let mut wrong = Vec::new();
    for flushed in [false, true] {
        let db = db().await?;
        write(&db, &["CREATE (:Q {k: 'a', age: 20})"]).await?;
        write(&db, &["MATCH (n:Q) SET n:P"]).await?;
        if flushed {
            db.flush().await?;
        }
        if write(&db, &["CREATE (:P {k: 'a', age: 20})"]).await.is_ok() {
            wrong.push(flushed);
        }
    }
    assert!(wrong.is_empty(), "duplicate accepted, flushed: {wrong:?}");
    Ok(())
}

/// A vertex that lost the label no longer holds a key under it.
#[tokio::test]
async fn removing_a_label_frees_the_key() -> Result<()> {
    let mut wrong = Vec::new();
    for (before, after) in [(false, false), (true, false), (true, true), (false, true)] {
        let db = db().await?;
        write(&db, &["CREATE (:P:Q {k: 'a', age: 20})"]).await?;
        if before {
            db.flush().await?;
        }
        write(&db, &["MATCH (n:Q) REMOVE n:P"]).await?;
        if after {
            db.flush().await?;
        }
        if let Err(e) = write(&db, &["CREATE (:P {k: 'a', age: 20})"]).await {
            wrong.push(format!(
                "flushed before the REMOVE {before}, after it {after}: {e}"
            ));
        }
        assert_eq!(rows(&db, "MATCH (n:Q) RETURN labels(n)").await?.len(), 1);
    }
    assert!(wrong.is_empty(), "'a' is free:\n{}", wrong.join("\n"));
    Ok(())
}

/// A clause that adds a label and the properties it requires is one change,
/// in either order.
#[tokio::test]
async fn a_label_and_its_properties_are_set_together() -> Result<()> {
    for set in [
        "SET n:P, n.k = 'a', n.age = 20",
        "SET n.k = 'a', n.age = 20, n:P",
        "SET n:P, n += {k: 'a', age: 20}",
    ] {
        let db = db().await?;
        write(&db, &["CREATE (:Q)"]).await?;
        write(&db, &[&format!("MATCH (n:Q) {set}")])
            .await
            .map_err(|e| anyhow::anyhow!("{set}: {e}"))?;
        write(&db, &["CREATE (:P {k: 'a', age: 20})"])
            .await
            .expect_err("the key is held");
    }
    Ok(())
}

/// A label is refused to a vertex with a value its declared type cannot hold.
/// Accepted, the row could not be stored: every other write of its flush was
/// refused with it.
#[tokio::test]
async fn a_label_that_cannot_store_a_value_is_refused() -> Result<()> {
    for flushed in [false, true] {
        let db = Uni::in_memory().build().await?;
        write(
            &db,
            &[
                "CREATE LABEL A (v INT)",
                "CREATE LABEL B (v STRING)",
                "CREATE LABEL C (v FLOAT)",
                "CREATE (:A {v: 5})",
            ],
        )
        .await?;
        if flushed {
            db.flush().await?;
        }
        let refused = write(&db, &["MATCH (n:A) SET n:B"])
            .await
            .expect_err("5 is not a string");
        assert!(
            refused.to_string().contains("declared String"),
            "flushed {flushed}: {refused}"
        );
        // One that fits after conversion, or that the same clause replaces, is
        // no obstacle.
        write(&db, &["MATCH (n:A) SET n:C"]).await?;
        write(&db, &["MATCH (n:A) REMOVE n:A, n:C SET n:B, n.v = 'five'"]).await?;
        db.flush().await?;
        assert_eq!(
            rows(&db, "MATCH (n:B) RETURN labels(n), n.v").await?,
            [[Value::List(vec!["B".into()]), "five".into()]],
            "flushed {flushed}"
        );
    }
    Ok(())
}

/// A property written once its node has other labels is any value, whatever
/// the label of the `MATCH` declared, for the clauses after the write too.
/// It does not matter which of them are in a `CALL` or `FOREACH` body.
#[tokio::test]
async fn a_property_written_after_a_relabel_is_returned() -> Result<()> {
    for flushed in [false, true] {
        for query in [
            "MATCH (n:A) REMOVE n:A SET n.v = 'five' RETURN n.v",
            "MATCH (n:A) REMOVE n:A SET n = {v: 'five'} RETURN n.v",
            "MATCH (n:A) REMOVE n:A SET n += {v: 'five'} RETURN n.v",
            "MATCH (n:A) REMOVE n:A SET n:B, n.v = 'five' RETURN n.v",
            "MATCH (n:A), (m:A) REMOVE n:A SET n.v = 'five' RETURN m.v",
            "MATCH (n:A) REMOVE n:A SET n.v = 'five' WITH n WHERE n.v = 'five' RETURN n.v",
            "MATCH (n:A) REMOVE n:A MERGE (m:M {k: 1}) ON CREATE SET n.v = 'five' RETURN n.v",
            // In a `CALL` body: both writes, the second alone, the first
            // alone, and nested ones.
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' } RETURN n.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n = {v: 'five'} } RETURN n.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' } RETURN n.v ORDER BY n.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' } WITH n WHERE n.v = 'five' \
             RETURN n.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' RETURN n.v AS x } RETURN x",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' RETURN n AS m } RETURN m.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A SET n.v = 'five' RETURN 1 AS one } RETURN n.v",
            "MATCH (n:A), (m:A) CALL { WITH n REMOVE n:A SET n.v = 'five' } RETURN m.v",
            "MATCH (n:A) REMOVE n:A WITH n CALL { WITH n SET n.v = 'five' } RETURN n.v",
            "MATCH (n:A) CALL { WITH n REMOVE n:A } SET n.v = 'five' RETURN n.v",
            "MATCH (n:A) CALL { WITH n CALL { WITH n REMOVE n:A SET n.v = 'five' } } RETURN n.v",
            "MATCH (n:A) CALL { WITH n FOREACH (i IN [1] | REMOVE n:A SET n.v = 'five') } \
             RETURN n.v",
            "CALL { MATCH (n:A) REMOVE n:A SET n.v = 'five' RETURN n.v AS x } RETURN x",
            // In a `FOREACH` body, likewise.
            "MATCH (n:A) FOREACH (i IN [1, 2] | REMOVE n:A SET n.v = 'five') RETURN n.v",
            "MATCH (n:A), (m:A) FOREACH (i IN [1] | REMOVE n:A SET n.v = 'five') RETURN m.v",
            "MATCH (n:A) REMOVE n:A FOREACH (i IN [1] | SET n.v = 'five') RETURN n.v",
            "MATCH (n:A) FOREACH (i IN [1] | REMOVE n:A) SET n.v = 'five' RETURN n.v",
            "MATCH (n:A) FOREACH (i IN [1] | FOREACH (j IN [1] | REMOVE n:A SET n.v = 'five')) \
             RETURN n.v",
            "MATCH (n:A) FOREACH (i IN [1] | REMOVE n:A MERGE (m:M {k: 1}) \
             ON CREATE SET n.v = 'five') RETURN n.v",
        ] {
            let db = Uni::in_memory().build().await?;
            write(
                &db,
                &[
                    "CREATE LABEL A (v INT)",
                    "CREATE LABEL B (v STRING)",
                    "CREATE (:A {v: 5})",
                ],
            )
            .await?;
            if flushed {
                db.flush().await?;
            }
            let tx = db.session().tx().await?;
            let got = tx
                .query(query)
                .await
                .map_err(|e| anyhow::anyhow!("{query}, flushed {flushed}: {e}"))?;
            tx.commit().await?;
            let got: Vec<_> = got.rows().iter().map(|r| r.values().to_vec()).collect();
            assert_eq!(got, [[Value::from("five")]], "{query}, flushed {flushed}");
            assert_eq!(
                rows(&db, "MATCH (n) WHERE n.v IS NOT NULL RETURN n.v").await?,
                [[Value::from("five")]],
                "{query}, flushed {flushed}"
            );
        }
    }
    Ok(())
}

/// Every row that binds a node sees the value a body wrote for another row,
/// and the columns the body leaves alone keep theirs.
#[tokio::test]
async fn rows_after_a_body_that_relabels_agree() -> Result<()> {
    for flushed in [false, true] {
        for body in [
            "CALL { WITH n, i REMOVE n:A SET n.v = 'x' + toString(i) }",
            "FOREACH (j IN [i] | REMOVE n:A SET n.v = 'x' + toString(j))",
        ] {
            let db = Uni::in_memory().build().await?;
            write(
                &db,
                &[
                    "CREATE LABEL A (v INT, w INT, at DATE)",
                    "CREATE (:A {v: 5, w: 7, at: date('2024-01-02')})",
                ],
            )
            .await?;
            if flushed {
                db.flush().await?;
            }
            let query = format!(
                "MATCH (n:A) UNWIND [1, 2] AS i {body} \
                 RETURN i, n.v, n.w, n.w + 1, n.at = date('2024-01-02'), labels(n) ORDER BY i"
            );
            let tx = db.session().tx().await?;
            let got = tx
                .query(&query)
                .await
                .map_err(|e| anyhow::anyhow!("{query}, flushed {flushed}: {e}"))?;
            tx.commit().await?;
            let got: Vec<_> = got.rows().iter().map(|r| r.values().to_vec()).collect();
            let row = |i: i64| {
                vec![
                    Value::Int(i),
                    Value::from("x2"),
                    Value::Int(7),
                    Value::Int(8),
                    Value::Bool(true),
                    Value::List(vec![]),
                ]
            };
            assert_eq!(got, [row(1), row(2)], "{query}, flushed {flushed}");
        }
    }
    Ok(())
}
