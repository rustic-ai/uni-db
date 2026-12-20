// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Writes across a per-row boundary: a row sees the writes of the rows before
//! it, and a clause sees the writes of every row of the clauses before it.
//!
//! Matches the reference openCypher behaviour (measured; Cypher 5 and 25
//! agree):
//! `CREATE (:P {p: 0})`, then `MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n,
//! x SET n.p = n.p + x } RETURN n.p` leaves `p = 3` and returns 3 twice. The
//! other expectations follow from that one rule -- each row, and each
//! clause, observes every write made before it.
//!
//! uni handed every row the entities its input bound as the input read
//! them, so a row read the properties its earlier rows had overwritten, and
//! the clauses after a writing one read each row's own snapshot. Every
//! write operator now reads back, before a row runs and once all rows have
//! run, the entities written since it started (`WriteMark`).
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(apply_write_visibility)'

// Rust guideline compliant

#![allow(clippy::all)]

use anyhow::Result;
use uni_db::{Uni, UniConfig, Value};

fn no_flush() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        ..Default::default()
    }
}

/// A database after running each of `setup` in its own transaction; the
/// entry `"FLUSH"` flushes instead, so the rows are read from storage.
async fn fixture(setup: &[&str]) -> Result<Uni> {
    let db = Uni::in_memory().config(no_flush()).build().await?;
    for s in setup {
        if *s == "FLUSH" {
            db.flush().await?;
            continue;
        }
        let tx = db.session().tx().await?;
        tx.execute(s).await?;
        tx.commit().await?;
    }
    Ok(db)
}

/// Runs `q` in a committed transaction and returns column `col` of each row.
async fn column(db: &Uni, q: &str, col: &str) -> Result<Vec<Value>> {
    Ok(columns(db, q, &[col])
        .await?
        .into_iter()
        .map(|mut r| r.remove(0))
        .collect())
}

/// Runs `q` in a committed transaction and returns `cols` of each row.
async fn columns(db: &Uni, q: &str, cols: &[&str]) -> Result<Vec<Vec<Value>>> {
    let tx = db.session().tx().await?;
    let r = tx.query(q).await?;
    tx.commit().await?;
    Ok(r.rows()
        .iter()
        .map(|row| {
            cols.iter()
                .map(|c| row.value(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect())
}

/// `p` of every `:P` node, read afresh.
async fn stored_p(db: &Uni) -> Result<Vec<Value>> {
    let r = db
        .session()
        .query("MATCH (n:P) RETURN n.p AS p ORDER BY p")
        .await?;
    Ok(r.rows()
        .iter()
        .map(|row| row.value("p").cloned().unwrap_or(Value::Null))
        .collect())
}

fn ints(v: &[i64]) -> Vec<Value> {
    v.iter().map(|i| Value::Int(*i)).collect()
}

const P0: &[&str] = &["CREATE (:P {p: 0})"];

/// Measured: the clause after a correlated writing CALL sees every run's
/// write, the earlier rows' included.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_correlated_call_then_return() -> Result<()> {
    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = n.p + x } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]));
    assert_eq!(stored_p(&db).await?, ints(&[3]));
    Ok(())
}

/// A body's own RETURN is evaluated in its run (1, then 3); the outer
/// RETURN after the CALL sees the final state, whether or not the body
/// returns `n`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_returning_call() -> Result<()> {
    let db = fixture(P0).await?;
    let got = columns(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x SET n.p = n.p + x RETURN n.p AS q } RETURN q, n.p AS r",
        &["q", "r"],
    )
    .await?;
    assert_eq!(got, vec![ints(&[1, 3]), ints(&[3, 3])]);

    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x SET n.p = n.p + x RETURN 1 AS one } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]), "a body that does not return n");
    Ok(())
}

/// The clause after a SET reads every row's write: RETURN after the SET of
/// the second row sees 3 on the first row too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_set_then_return() -> Result<()> {
    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x SET n.p = n.p + x RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]));

    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x SET n += {p: n.p + x} RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]), "SET +=");
    Ok(())
}

/// A read-only CALL, COUNT {}, EXISTS {}, COLLECT {} and a pattern
/// comprehension after a per-row SET read the imported `n` after every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_set_then_subqueries() -> Result<()> {
    let set = "MATCH (n:P) UNWIND [1, 2] AS x SET n.p = n.p + x";
    let cases: [(&str, Vec<Value>); 5] = [
        (
            "WITH n, x CALL { WITH n RETURN n.p AS v } RETURN v",
            ints(&[3, 3]),
        ),
        (
            "RETURN COUNT { MATCH (n) WHERE n.p = 3 } AS v",
            ints(&[1, 1]),
        ),
        (
            "RETURN EXISTS { MATCH (n) WHERE n.p = 3 } AS v",
            vec![Value::Bool(true), Value::Bool(true)],
        ),
        (
            "RETURN COLLECT { MATCH (n) RETURN n.p } AS v",
            vec![Value::List(ints(&[3])), Value::List(ints(&[3]))],
        ),
        (
            "RETURN [(n) WHERE n.p = 3 | n.p] AS v",
            vec![Value::List(ints(&[3])), Value::List(ints(&[3]))],
        ),
    ];
    for (tail, want) in cases {
        let db = fixture(P0).await?;
        let got = column(&db, &format!("{set} {tail}"), "v").await?;
        assert_eq!(got, want, "{tail}");
    }
    Ok(())
}

/// A body that writes the imported entity through another variable: the
/// next run reads the imported `n` afresh, and so does the outer RETURN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_call_writes_through_other_variable() -> Result<()> {
    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x MATCH (m:P) WHERE id(m) = id(n) SET m.p = n.p + x } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]));
    assert_eq!(stored_p(&db).await?, ints(&[3]));

    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH x MATCH (m:P) SET m.p = m.p + x } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]), "uncorrelated body");
    Ok(())
}

/// MERGE ... ON MATCH SET inside a correlated CALL reads the imported `n`
/// as the earlier runs left it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_merge_on_match_in_call() -> Result<()> {
    let db = fixture(&["CREATE (:P {p: 0, k: 1})"]).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x MERGE (m:P {k: 1}) ON MATCH SET m.p = n.p + x } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]));
    assert_eq!(stored_p(&db).await?, ints(&[3]));

    let db = fixture(&["CREATE (:P {p: 0})-[:R]->(:Q)"]).await?;
    column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x MERGE (n)-[:R]->(q:Q) ON MATCH SET n.p = n.p + x } RETURN x",
        "x",
    )
    .await?;
    assert_eq!(stored_p(&db).await?, ints(&[3]), "relationship MERGE");
    Ok(())
}

/// The same for a relationship, in L0 and read from storage after a flush;
/// the properties the body did not write survive the refresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_relationship_call() -> Result<()> {
    for setup in [
        &["CREATE (:A)-[:R {p: 0, o: 'o'}]->(:B)"][..],
        &["CREATE (:A)-[:R {p: 0, o: 'o'}]->(:B)", "FLUSH"][..],
    ] {
        let db = fixture(setup).await?;
        let got = columns(
            &db,
            "MATCH ()-[r:R]->() UNWIND [1, 2] AS x \
             CALL { WITH r, x SET r.p = r.p + x } RETURN r.p AS q, r.o AS o",
            &["q", "o"],
        )
        .await?;
        let o = Value::String("o".into());
        assert_eq!(
            got,
            vec![
                vec![Value::Int(3), o.clone()],
                vec![Value::Int(3), o.clone()]
            ],
            "{setup:?}"
        );
    }
    Ok(())
}

/// A node read from storage after a flush: the refresh merges the stored
/// properties the body did not write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_flushed_node() -> Result<()> {
    let db = fixture(&["CREATE (:P {p: 0, other: 'o'})", "FLUSH"]).await?;
    let got = columns(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x SET n.p = n.p + x } RETURN n.p AS r, n.other AS o",
        &["r", "o"],
    )
    .await?;
    let o = Value::String("o".into());
    assert_eq!(
        got,
        vec![
            vec![Value::Int(3), o.clone()],
            vec![Value::Int(3), o.clone()]
        ]
    );
    assert_eq!(stored_p(&db).await?, ints(&[3]));
    Ok(())
}

/// A nested CALL, and a CALL after a writing CALL, see every earlier write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_nested_and_chained_calls() -> Result<()> {
    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         CALL { WITH n, x CALL { WITH n, x SET n.p = n.p + x } } RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]), "nested");
    assert_eq!(stored_p(&db).await?, ints(&[3]));

    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = n.p + x } \
         CALL { WITH n, x RETURN n.p + x AS q } RETURN q",
        "q",
    )
    .await?;
    assert_eq!(got, ints(&[4, 5]), "a read CALL after a writing CALL");
    Ok(())
}

/// The clause after a FOREACH sees its writes: the operator passed its input
/// through untouched, so `n.p` read the MATCH's value even for one row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_foreach_then_return() -> Result<()> {
    let db = fixture(P0).await?;
    let got = column(
        &db,
        "MATCH (n:P) FOREACH (x IN [5] | SET n.p = x) RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[5]), "one row");

    for setup in [
        &["CREATE (:P {p: 0, other: 'o'})"][..],
        &["CREATE (:P {p: 0, other: 'o'})", "FLUSH"][..],
    ] {
        let db = fixture(setup).await?;
        let got = columns(
            &db,
            "MATCH (n:P) UNWIND [1, 2] AS y FOREACH (x IN [y] | SET n.p = n.p + x) \
             RETURN n.p AS r, n.other AS o",
            &["r", "o"],
        )
        .await?;
        let o = Value::String("o".into());
        assert_eq!(
            got,
            vec![
                vec![Value::Int(3), o.clone()],
                vec![Value::Int(3), o.clone()]
            ],
            "{setup:?}"
        );
    }
    Ok(())
}

/// A FOREACH body's MERGE that matches the outer `n` under another variable:
/// the next row, and the next iteration, read `n` afresh.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_foreach_merge_alias() -> Result<()> {
    let setup = &["CREATE (:P {p: 0, k: 1})"][..];
    let db = fixture(setup).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS y \
         FOREACH (x IN [y] | MERGE (m:P {k: 1}) ON MATCH SET m.p = n.p + x) RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]), "rows");

    let db = fixture(setup).await?;
    let got = column(
        &db,
        "MATCH (n:P) \
         FOREACH (x IN [1, 2] | MERGE (m:P {k: 1}) ON MATCH SET m.p = n.p + x) RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3]), "iterations");
    Ok(())
}

/// MERGE ... ON MATCH SET outside a CALL: a row reads the earlier rows'
/// writes to a bound node, and the RETURN after it reads all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_merge_on_match_rows() -> Result<()> {
    let db = fixture(&["CREATE (:P {p: 0})-[:R]->(:Q)"]).await?;
    let got = column(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         MERGE (n)-[:R]->(q:Q) ON MATCH SET n.p = n.p + x RETURN n.p AS r",
        "r",
    )
    .await?;
    assert_eq!(got, ints(&[3, 3]));
    assert_eq!(stored_p(&db).await?, ints(&[3]));
    Ok(())
}

/// A MERGE key that reads a bound node sees the earlier rows' ON CREATE
/// write: the second row looks up `k = 1`, not `k = 0` again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_merge_key_reads_earlier_write() -> Result<()> {
    let db = fixture(P0).await?;
    let got = columns(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x \
         MERGE (q:Q {k: n.p}) ON CREATE SET n.p = n.p + x RETURN q.k AS k, n.p AS r",
        &["k", "r"],
    )
    .await?;
    assert_eq!(got, vec![ints(&[0, 3]), ints(&[1, 3])]);
    assert_eq!(stored_p(&db).await?, ints(&[3]));
    Ok(())
}

/// A SET that reads the written node through a second variable bound to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_set_through_alias() -> Result<()> {
    let db = fixture(P0).await?;
    let got = columns(
        &db,
        "MATCH (n:P), (m:P) UNWIND [1, 2] AS x SET n.p = m.p + x RETURN n.p AS a, m.p AS b",
        &["a", "b"],
    )
    .await?;
    assert_eq!(got, vec![ints(&[3, 3]), ints(&[3, 3])]);
    assert_eq!(stored_p(&db).await?, ints(&[3]));
    Ok(())
}

/// A REMOVE run by a later row is seen by the earlier row's RETURN.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn apply_write_visibility_remove_in_later_row() -> Result<()> {
    let db = fixture(&["CREATE (:P {p: 0, q: 1})"]).await?;
    let got = columns(
        &db,
        "MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = n.p + x } \
         CALL { WITH n, x WITH n, x WHERE x = 2 REMOVE n.q } RETURN n.p AS r, n.q AS q",
        &["r", "q"],
    )
    .await?;
    assert_eq!(
        got,
        vec![
            vec![Value::Int(3), Value::Null],
            vec![Value::Int(3), Value::Null]
        ]
    );
    Ok(())
}
