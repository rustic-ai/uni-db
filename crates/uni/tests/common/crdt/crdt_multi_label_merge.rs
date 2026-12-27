// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A CRDT property merges on write whichever of a vertex's labels declares it.
//!
//! The write path merged an incoming CRDT with the stored one only when the
//! vertex's *first* label declared the property. On `(:A:B)` with the CRDT
//! declared on `B`, every write replaced the stored value instead of joining
//! it: a counter lost every replica but the last writer's.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(crdt_multi_label_merge)'

// Rust guideline compliant

use anyhow::{Result, anyhow};
use uni_db::{CrdtType, DataType, Session, Uni, UniConfig, Value};

/// A GCounter with replica `x` at 3.
const GC_X: &str = r#"{"t":"gc","d":{"counts":{"x":3}}}"#;

/// A GCounter with replica `y` at 4.
const GC_Y: &str = r#"{"t":"gc","d":{"counts":{"y":4}}}"#;

/// The join of [`GC_X`] and [`GC_Y`].
const GC_XY: &str = r#"{"t":"gc","d":{"counts":{"x":3,"y":4}}}"#;

fn config() -> UniConfig {
    UniConfig {
        auto_flush_interval: None,
        auto_flush_threshold: usize::MAX,
        disable_fork_sweeper: true,
        ..Default::default()
    }
}

/// The map form a `c` column reads back as for `json`.
fn declared(json: &str) -> Result<Value> {
    let crdt = uni_crdt::decode(json)?.into_inner();
    Ok(Value::from(serde_json::to_value(crdt)?))
}

/// `A` declares `id`; only the second label, `B`, declares the CRDT `c`.
async fn open() -> Result<Uni> {
    let db = Uni::in_memory().config(config()).build().await?;
    db.schema()
        .label("A")
        .property("id", DataType::Int64)
        .done()
        .label("B")
        .property_nullable("c", DataType::Crdt(CrdtType::GCounter))
        .apply()
        .await?;
    Ok(db)
}

async fn run(session: &Session, stmt: &str) -> Result<()> {
    let tx = session.tx().await?;
    tx.execute(stmt)
        .await
        .map_err(|e| anyhow!("`{stmt}` failed: {e}"))?;
    tx.commit().await?;
    Ok(())
}

async fn read_c(session: &Session) -> Result<Value> {
    let rows = session.query("MATCH (n:A {id: 1}) RETURN n.c AS c").await?;
    assert_eq!(rows.rows().len(), 1, "one vertex");
    Ok(rows.rows()[0].value("c").cloned().unwrap_or(Value::Null))
}

const SET_Y: &str = "MATCH (n:A {id: 1}) SET n.c = '{\"t\":\"gc\",\"d\":{\"counts\":{\"y\":4}}}'";

/// Cypher `SET` on a `(:A:B)` vertex joins the stored counter, before and
/// after a flush of the first write.
#[tokio::test]
async fn crdt_multi_label_merge_cypher_set() -> Result<()> {
    let want = declared(GC_XY)?;
    for flush_between in [false, true] {
        let db = open().await?;
        let session = db.session();
        run(&session, &format!("CREATE (:A:B {{id: 1, c: '{GC_X}'}})")).await?;
        if flush_between {
            db.flush().await?;
        }
        run(&session, SET_Y).await?;
        assert_eq!(
            read_c(&session).await?,
            want,
            "flush between writes: {flush_between}: the second label's CRDT was \
             overwritten instead of merged"
        );
        db.flush().await?;
        assert_eq!(read_c(&session).await?, want, "after the final flush");
    }
    Ok(())
}

/// A transaction's write joins the flushed counter, inside the transaction
/// and after commit. (Writes that meet in one L0 buffer were merged there;
/// the stored value is what the first-label check lost.)
#[tokio::test]
async fn crdt_multi_label_merge_in_transaction() -> Result<()> {
    let db = open().await?;
    let session = db.session();
    run(&session, &format!("CREATE (:A:B {{id: 1, c: '{GC_X}'}})")).await?;
    db.flush().await?;
    let tx = session.tx().await?;
    tx.execute(SET_Y).await?;
    let rows = tx.query("MATCH (n:A {id: 1}) RETURN n.c AS c").await?;
    let in_tx = rows.rows()[0].value("c").cloned().unwrap_or(Value::Null);
    tx.commit().await?;
    let want = declared(GC_XY)?;
    assert_eq!(in_tx, want, "inside the transaction");
    assert_eq!(read_c(&session).await?, want, "after commit");
    Ok(())
}

/// A vertex bulk-inserted with both labels, then flushed, joins a later write.
#[tokio::test]
async fn crdt_multi_label_merge_after_bulk_insert() -> Result<()> {
    let db = open().await?;
    let session = db.session();
    let tx = session.tx().await?;
    let row: std::collections::HashMap<String, Value> = [
        ("id".to_string(), Value::Int(1)),
        ("c".to_string(), Value::String(GC_X.to_string())),
    ]
    .into_iter()
    .collect();
    tx.bulk_insert_vertices_labeled(&["A", "B"], vec![row])
        .await?;
    tx.commit().await?;
    db.flush().await?;
    run(&session, SET_Y).await?;
    assert_eq!(read_c(&session).await?, declared(GC_XY)?);
    Ok(())
}

/// The writer's batch path joins a second write of a vertex it already holds,
/// for a CRDT on the second label.
#[tokio::test]
async fn crdt_multi_label_merge_writer_batch() -> Result<()> {
    let db = open().await?;
    let writer_lock = db.writer().expect("writable");
    let writer: &uni_store::Writer = writer_lock.as_ref();
    let vid = writer.allocate_vids(1).await?[0];
    let labels = vec!["A".to_string(), "B".to_string()];
    let row = |c: &str| -> std::collections::HashMap<String, Value> {
        [
            ("id".to_string(), Value::Int(1)),
            ("c".to_string(), Value::String(c.to_string())),
        ]
        .into_iter()
        .collect()
    };
    writer
        .insert_vertices_batch(vec![vid], vec![row(GC_X)], labels.clone(), None)
        .await?;
    writer.flush_to_l1(None).await?;
    writer
        .insert_vertices_batch(vec![vid], vec![row(GC_Y)], labels, None)
        .await?;
    assert_eq!(read_c(&db.session()).await?, declared(GC_XY)?);
    Ok(())
}
