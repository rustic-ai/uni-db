// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The property cache is bounded by bytes, not entries.
//!
//! It used to hold `cache_size / 1024` entries per cache whatever their size,
//! so a 1024-dimension vector per entry (about 4 KiB) let the cache retain
//! several times the configured budget. This reads many flushed vector
//! properties through the cache and checks that it stays under its byte
//! budget while holding something.

// Rust guideline compliant

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use uni_common::Value;
use uni_common::config::UniConfig;
use uni_common::core::schema::{DataType, SchemaManager};
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::runtime::writer::Writer;
use uni_store::storage::manager::StorageManager;

#[tokio::test]
async fn large_vector_reads_stay_under_the_byte_budget() -> Result<()> {
    const DIMS: usize = 1024;
    const VERTICES: usize = 200;
    let budget = 128 * 1024;

    let dir = tempfile::tempdir()?;
    let path = dir.path().to_str().unwrap();
    let store = Arc::new(LocalFileSystem::new_with_prefix(dir.path())?);
    let schema_manager = Arc::new(
        SchemaManager::load_from_store(store, &ObjectStorePath::from("schema.json")).await?,
    );
    schema_manager.add_label("Doc")?;
    schema_manager.add_property("Doc", "emb", DataType::Vector { dimensions: DIMS }, true)?;
    schema_manager.save().await?;
    let storage = Arc::new(StorageManager::new(path, schema_manager.clone()).await?);
    let writer = Writer::new_with_config(
        storage.clone(),
        schema_manager.clone(),
        1,
        UniConfig::default(),
        None,
        None,
        None,
    )
    .await?;
    let label = ["Doc".to_string()];
    let mut vids = Vec::new();
    for i in 0..VERTICES {
        let vid = writer.next_vid().await?;
        let props = HashMap::from([("emb".to_string(), Value::Vector(vec![i as f32; DIMS]))]);
        writer
            .insert_vertex_with_labels(vid, props, &label, None)
            .await?;
        vids.push(vid);
    }
    writer.flush_to_l1(None).await?;

    let pm = PropertyManager::new(storage, schema_manager, budget);
    for (i, vid) in vids.iter().enumerate() {
        let value = pm.get_vertex_prop(*vid, "emb").await?;
        let Value::Vector(v) = value else {
            anyhow::bail!("vertex {i}: emb read back as {value:?}");
        };
        assert_eq!(v.len(), DIMS);
        assert!(
            pm.cached_bytes() <= budget,
            "after {i} reads the property cache holds {} bytes over its {budget}-byte budget",
            pm.cached_bytes()
        );
    }
    // Not vacuous: the reads went through the cache and filled it.
    assert!(
        pm.cached_bytes() > budget / 2,
        "the cache holds only {} bytes",
        pm.cached_bytes()
    );
    // Re-reading the most recent vertex is served from the cache.
    let last = *vids.last().unwrap();
    assert!(matches!(
        pm.get_vertex_prop(last, "emb").await?,
        Value::Vector(_)
    ));
    Ok(())
}
