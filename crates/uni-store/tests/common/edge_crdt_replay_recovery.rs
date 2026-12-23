// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Replaying a WAL whose edge record holds only the CRDT value that was set.
//!
//! An edge write now logs the merged state. A WAL written before it did holds
//! the bare value, and a flush of the replayed buffer would store that as the
//! edge's whole state.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use uni_common::Value;
use uni_common::config::UniConfig;
use uni_common::core::schema::{CrdtType, DataType, SchemaManager};
use uni_crdt::{Crdt, GCounter};
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::runtime::wal::WriteAheadLog;
use uni_store::runtime::writer::Writer;
use uni_store::storage::manager::StorageManager;

fn counter(actor: &str, n: u64) -> Result<HashMap<String, Value>> {
    let mut c = GCounter::new();
    c.increment(actor, n);
    let value = serde_json::to_value(Crdt::GCounter(c))?.into();
    Ok(HashMap::from([("c".to_string(), value)]))
}

#[tokio::test]
async fn an_unmerged_edge_counter_in_the_wal_keeps_the_stored_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let schema = Arc::new(
        SchemaManager::load_from_store(store.clone(), &ObjectStorePath::from("schema.json"))
            .await?,
    );
    schema.add_label("N")?;
    let rel = schema.add_edge_type("R", vec!["N".into()], vec!["N".into()])?;
    schema.add_property("R", "c", DataType::Crdt(CrdtType::GCounter), true)?;
    schema.save().await?;
    let path = dir.path().to_str().expect("utf-8 path");
    let storage = Arc::new(StorageManager::new(path, schema.clone()).await?);
    let open = async |start_version: u64| {
        let wal = Arc::new(WriteAheadLog::new(
            store.clone(),
            ObjectStorePath::from("wal"),
        ));
        Writer::new_with_config(
            storage.clone(),
            schema.clone(),
            start_version,
            UniConfig::default(),
            Some(wal),
            None,
            None,
        )
        .await
    };

    let writer = open(1).await?;
    let (a, b) = (writer.next_vid().await?, writer.next_vid().await?);
    for vid in [a, b] {
        writer
            .insert_vertex_with_labels(vid, HashMap::new(), &["N".to_string()], None)
            .await?;
    }
    let eid = writer.next_eid(rel).await?;
    let name = || Some("R".to_string());
    writer
        .insert_edge(a, b, rel, eid, counter("a", 10)?, name(), None)
        .await?;
    writer.flush_to_l1(None).await?;
    let flushed = writer.current_version();
    // Past the write path, as a release that did not merge logged it.
    writer.l0_manager.get_current().write().update_edge(
        a,
        b,
        rel,
        eid,
        counter("b", 20)?,
        name(),
    )?;
    writer.flush_wal().await?;
    drop(writer);

    // Past the flushed version, as an open resumes from the snapshot's.
    let writer = open(flushed + 1).await?;
    assert!(writer.replay_wal(0).await? > 0, "nothing was replayed");
    writer.flush_to_l1(None).await?;
    let pm = PropertyManager::new(storage.clone(), schema.clone(), 0);
    let props = pm.get_batch_edge_props(&[eid], &["c"], None, None).await?;
    let got = format!("{props:?}");
    assert!(
        got.contains("Int(10)") && got.contains("Int(20)"),
        "want both increments, got {got}"
    );
    Ok(())
}
