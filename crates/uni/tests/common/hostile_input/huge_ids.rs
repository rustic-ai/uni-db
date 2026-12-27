// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A stored row with an id far above every other is read, not allocated for.
//!
//! No statement can write such an id. These tests put it there through the
//! writer, as a store written by an earlier release may hold it.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_common::{Eid, Vid};
use uni_db::{DataType, Uni, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

fn in_child(test: &str) {
    let name = format!("hostile_input::huge_ids::{test}");
    match run_in_child(&name, Duration::from_secs(100), 16_000) {
        ChildEnd::Passed => {}
        other => panic!("{test}: {other:?}"),
    }
}

async fn open(path: &std::path::Path) -> Result<Uni> {
    Ok(Uni::open(path.to_str().expect("UTF-8 path"))
        .build()
        .await?)
}

async fn count(db: &Uni, query: &str) -> Result<i64> {
    Ok(db.session().query(query).await?.rows()[0].get("n")?)
}

const OUT: &str = "MATCH (a:Doc)-[:LIKES]->(b:Doc) RETURN count(b) AS n";
const IN: &str = "MATCH (b:Doc)<-[:LIKES]-(a:Doc) RETURN count(a) AS n";
const TWO: &str = "MATCH (a:Doc)-[:LIKES*1..2]->(b:Doc) RETURN count(b) AS n";
const FILTERED: &str = "MATCH (a:Doc)-[r:LIKES {w: 1}]->(b:Doc {t: 'x'}) RETURN count(b) AS n";

/// A chain of three ordinary documents, and a ghost at `vid` that likes the
/// first and is liked by the last.
async fn with_ghost(db: &Uni, vid: u64, eid: u64) -> Result<()> {
    db.schema()
        .label("Doc")
        .property_nullable("t", DataType::String)
        .edge_type("LIKES", &["Doc"], &["Doc"])
        .property_nullable("w", DataType::Int64)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (:Doc {t: 'x'})-[:LIKES {w: 1}]->(:Doc {t: 'x'})-[:LIKES {w: 1}]->(:Doc {t: 'x'})",
    )
    .await?;
    tx.commit().await?;

    let ends = db
        .session()
        .query("MATCH (a:Doc)-[:LIKES]->()-[:LIKES]->(c:Doc) RETURN id(a) AS a, id(c) AS c")
        .await?;
    let end =
        |name| -> Result<Vid> { Ok(Vid::new(u64::try_from(ends.rows()[0].get::<i64>(name)?)?)) };
    let writer = db.writer().expect("a writable database");
    let edge_type = db
        .schema_manager()
        .schema()
        .edge_type_id_by_name("LIKES")
        .expect("declared");
    let ghost = Vid::new(vid);
    writer
        .insert_vertex_with_labels(
            ghost,
            [("t".to_owned(), Value::from("x"))].into(),
            &["Doc".to_owned()],
            None,
        )
        .await?;
    for (from, to, eid) in [(ghost, end("a")?, eid), (end("c")?, ghost, eid - 1)] {
        writer
            .insert_edge(
                from,
                to,
                edge_type,
                Eid::new(eid),
                [("w".to_owned(), Value::Int(1))].into(),
                Some("LIKES".to_owned()),
                None,
            )
            .await?;
    }
    Ok(())
}

async fn answers(db: &Uni, state: &str) -> Result<()> {
    // Four edges in a cycle: each is a path of one, and each starts one of two.
    for (query, n) in [(OUT, 4), (IN, 4), (TWO, 8), (FILTERED, 4)] {
        assert_eq!(count(db, query).await?, n, "{state}: {query}");
    }
    let ranked = db
        .session()
        .query("CALL uni.algo.pageRank(['Doc'], ['LIKES']) YIELD nodeId RETURN count(*) AS n")
        .await?;
    assert_eq!(ranked.rows()[0].get::<i64>("n")?, 4, "{state}: pageRank");
    Ok(())
}

/// Reads, reopens, writes on, and removes the row.
async fn is_read_and_repaired(vid: u64, eid: u64) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    with_ghost(&db, vid, eid).await?;
    answers(&db, "unflushed").await?;
    db.flush().await?;
    answers(&db, "flushed").await?;
    db.shutdown().await?;

    let db = open(dir.path()).await?;
    answers(&db, "reopened").await?;

    // New rows get ordinary ids and join the graph.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Doc {t: 'y'})-[:LIKES]->(:Doc {t: 'y'})")
        .await?;
    tx.commit().await?;
    assert_eq!(count(&db, OUT).await?, 5);
    let highest = count(&db, "MATCH (n:Doc {t: 'y'}) RETURN max(id(n)) AS n").await?;
    assert!(
        highest >= 0 && (highest as u64) < vid.max(1 << 41),
        "{highest}"
    );
    db.flush().await?;

    let tx = db.session().tx().await?;
    tx.execute(&format!(
        "MATCH (g:Doc) WHERE id(g) = {vid} DETACH DELETE g"
    ))
    .await?;
    tx.commit().await?;
    assert_eq!(count(&db, OUT).await?, 3);
    db.shutdown().await?;

    let db = open(dir.path()).await?;
    assert_eq!(count(&db, OUT).await?, 3);
    assert_eq!(count(&db, IN).await?, 3);
    assert_eq!(count(&db, "MATCH (n:Doc) RETURN count(n) AS n").await?, 5);
    db.shutdown().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_with_a_huge_id_is_read_and_repaired() -> Result<()> {
    if !is_child() {
        in_child("a_row_with_a_huge_id_is_read_and_repaired");
        return Ok(());
    }
    is_read_and_repaired(1 << 40, 1 << 40).await
}

/// The largest id a statement can name, one below the ids of entities that are
/// in no store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_with_the_largest_id_is_read_and_repaired() -> Result<()> {
    if !is_child() {
        in_child("a_row_with_the_largest_id_is_read_and_repaired");
        return Ok(());
    }
    is_read_and_repaired(i64::MAX as u64, i64::MAX as u64).await
}

/// The row is in the write-ahead log alone: the process ended before a flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_huge_id_replayed_from_the_log_leaves_ids_to_assign() -> Result<()> {
    if !is_child() {
        in_child("a_huge_id_replayed_from_the_log_leaves_ids_to_assign");
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let copy = tempfile::tempdir()?;
    let db = open(dir.path()).await?;
    with_ghost(&db, i64::MAX as u64, i64::MAX as u64).await?;
    // A commit makes the log durable; the copy is what a crash would leave.
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:Doc {t: 'z'})").await?;
    tx.commit().await?;
    let status = std::process::Command::new("cp")
        .arg("-a")
        .arg(format!("{}/.", dir.path().display()))
        .arg(copy.path())
        .status()?;
    assert!(status.success());

    let after = open(copy.path()).await?;
    assert_eq!(count(&after, OUT).await?, 4);
    let tx = after.session().tx().await?;
    tx.execute("CREATE (:Doc {t: 'y'})").await?;
    tx.commit().await?;
    after.flush().await?;
    let id = count(&after, "MATCH (n:Doc {t: 'y'}) RETURN id(n) AS n").await?;
    assert!((0..1 << 40).contains(&id), "{id}");
    db.shutdown().await?;
    after.shutdown().await?;
    Ok(())
}
