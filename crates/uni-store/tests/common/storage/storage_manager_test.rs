// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Basic tests for StorageManager lifecycle and compaction status.

use std::sync::Arc;
use tempfile::tempdir;
use uni_common::core::schema::{DataType, SchemaManager};
use uni_store::storage::manager::StorageManager;

async fn setup_storage(path: &std::path::Path) -> (Arc<StorageManager>, Arc<SchemaManager>) {
    let schema_manager = SchemaManager::load(&path.join("schema.json"))
        .await
        .unwrap();
    schema_manager.add_label("Person").unwrap();
    schema_manager
        .add_property("Person", "name", DataType::String, true)
        .unwrap();
    schema_manager.save().await.unwrap();

    let schema_manager = Arc::new(schema_manager);
    let storage = Arc::new(
        StorageManager::new(
            path.join("storage").to_str().unwrap(),
            schema_manager.clone(),
        )
        .await
        .unwrap(),
    );

    (storage, schema_manager)
}

/// Opening a store drops and creates no table. `vertices_Person_staging` is the
/// table of label `Person_staging`; an open once took it for an unfinished copy
/// of the table of `Person` and dropped it.
#[tokio::test]
async fn an_open_leaves_every_table_as_it_is() {
    let dir = tempdir().unwrap();
    let (storage, schema) = setup_storage(dir.path()).await;
    assert_eq!(
        storage.head_backend().table_names().await.unwrap(),
        Vec::<String>::new(),
        "an open of an empty directory makes no table"
    );
    let ids = arrow_array::RecordBatch::try_from_iter([(
        "_vid",
        Arc::new(arrow_array::UInt64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let tables = ["vertices_Person_staging", "vertices_staging"];
    for table in tables {
        storage
            .head_backend()
            .create_table(table, vec![ids.clone()])
            .await
            .unwrap();
    }
    drop(storage);

    let storage = StorageManager::new(dir.path().join("storage").to_str().unwrap(), schema)
        .await
        .unwrap();
    let mut held = storage.head_backend().table_names().await.unwrap();
    held.sort();
    assert_eq!(held, tables);
    for table in tables {
        let rows = storage.head_backend().count_rows(table, None).await;
        assert_eq!(rows.unwrap(), 3, "{table}");
    }
}

/// Fresh database should report zero compaction state.
#[tokio::test]
async fn test_compaction_status_default() {
    let dir = tempdir().unwrap();
    let (storage, _schema) = setup_storage(dir.path()).await;

    let status = storage.compaction_status().unwrap();
    assert!(!status.compaction_in_progress);
    assert_eq!(status.total_compactions, 0);
    assert_eq!(status.total_bytes_reclaimed, 0);
    // The denominator is what makes the "fresh database" claim mean something:
    // without it, every field above reads zero whether it was observed or not.
    assert_eq!(status.status_refreshes, 0);
}

/// Compaction on an empty database should succeed without error.
#[tokio::test]
async fn test_compact_empty_database() {
    let dir = tempdir().unwrap();
    let (storage, _schema) = setup_storage(dir.path()).await;

    let stats = storage.compact().await;
    assert!(
        stats.is_ok(),
        "Compaction should succeed on empty DB: {:?}",
        stats
    );
}
