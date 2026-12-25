// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Issue #367: a keyed single-node MERGE that matches an unflushed node reads
//! its properties twice when there is no `ON MATCH SET`.
//!
//! `execute_merge_row_indexed` reads the matched node's properties before the
//! `ON MATCH SET` (gated on `on_match.is_some()`), then again for the final
//! binding. The planner always passes `Some(SetClause)`, with empty items for a
//! MERGE that has no `ON MATCH`, so the gate never closes. For a node with no
//! persisted base the prefetch misses, and each read falls back to a storage
//! scan; the `property_manager::scan` failpoint counts them.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration --features failpoints \
//!     -E 'test(issue_367)'

// Rust guideline compliant

#![cfg(feature = "failpoints")]

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, ensure};
use uni_db::{DataType, Uni, UniConfig, Value};

const FAILPOINT: &str = "property_manager::scan";

async fn seeded() -> Result<Uni> {
    let db = Uni::in_memory()
        .config(UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    db.schema()
        .label("Entity")
        .property("entity_id", DataType::String)
        .property_nullable("freq", DataType::Int64)
        .done()
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute("MERGE (n:Entity {entity_id:'x'}) ON CREATE SET n.freq = 7")
        .await?;
    tx.commit().await?;
    Ok(db)
}

/// Runs `q` in a fresh transaction (rolled back), returning the `freq` of the
/// returned node and the number of property storage scans issued.
async fn scans_for(db: &Uni, q: &str) -> Result<(i64, usize)> {
    let tx = db.session().tx().await?;
    let scans = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&scans);
    fail::cfg_callback(FAILPOINT, move || {
        count.fetch_add(1, Ordering::Relaxed);
    })
    .map_err(anyhow::Error::msg)?;
    let r = tx.query(q).await;
    fail::remove(FAILPOINT);
    let r = r?;
    ensure!(r.rows().len() == 1, "{q}: expected one row");
    let Some(Value::Node(n)) = r.rows()[0].value("n") else {
        anyhow::bail!("{q}: expected a node")
    };
    let Some(Value::Int(freq)) = n.properties.get("freq") else {
        anyhow::bail!("{q}: node has no freq: {n:?}")
    };
    let freq = *freq;
    tx.rollback();
    Ok((freq, scans.load(Ordering::Relaxed)))
}

/// One read for the final binding is all a MERGE without `ON MATCH` needs.
/// The `ON MATCH` case is the control: its old-value read is consumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn issue_367_merge_without_on_match_reads_unflushed_props_once() -> Result<()> {
    let db = seeded().await?;
    let plain = scans_for(&db, "MERGE (n:Entity {entity_id:'x'}) RETURN n").await?;
    let on_create = scans_for(
        &db,
        "MERGE (n:Entity {entity_id:'x'}) ON CREATE SET n.freq = 99 RETURN n",
    )
    .await?;
    let on_match = scans_for(
        &db,
        "MERGE (n:Entity {entity_id:'x'}) ON MATCH SET n.freq = n.freq + 1 RETURN n",
    )
    .await?;
    eprintln!(
        "[issue_367] (freq, scans): plain={plain:?} on_create={on_create:?} on_match={on_match:?}"
    );
    // Answers are correct either way.
    assert_eq!(plain.0, 7);
    assert_eq!(on_create.0, 7);
    assert_eq!(on_match.0, 8);
    assert_eq!(
        plain.1, 1,
        "plain MERGE matching an unflushed node: one property scan expected"
    );
    assert_eq!(
        on_create.1, 1,
        "ON CREATE-only MERGE matching an unflushed node: one property scan expected"
    );
    db.shutdown().await?;
    Ok(())
}
