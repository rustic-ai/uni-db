// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which rows of a label table `StorageManager::retire_left_labels` retires,
//! on primary and on a fork that wrote such rows itself.
//!
//! No statement makes such rows any more, so the tables are written here, as
//! the flush of 7.0.1 left them. The table of all vertices decides: openCypher
//! 9, "REMOVE", says a node no longer has a label removed from it, and that
//! table was always right about the labels of a vertex.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow_array::{Array, BooleanArray, UInt64Array};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use uni_common::Properties;
use uni_common::config::UniConfig;
use uni_common::core::fork::{ForkId, ForkInfo, SchemaDelta};
use uni_common::core::id::Vid;
use uni_common::core::schema::{SchemaManager, StoreMark};
use uni_common::core::snapshot::SnapshotManifest;
use uni_store::backend::lance_branch;
use uni_store::backend::types::ScanRequest;
use uni_store::fork::{ForkRegistryHandle, ForkScope};
use uni_store::storage::main_vertex::MainVertexDataset;
use uni_store::storage::manager::StorageManager;

/// A row: vertex, whether it is a tombstone, version.
type Row = (u64, bool, u64);

async fn open(root: &std::path::Path) -> Result<StorageManager> {
    let schema = SchemaManager::load(&root.join("schema.json")).await?;
    schema.add_label("Old")?;
    schema.add_label("New")?;
    schema.save().await?;
    let tables = root.join("storage");
    std::fs::create_dir_all(&tables)?;
    StorageManager::new_with_config(
        tables.to_str().context("utf-8 path")?,
        Arc::new(schema),
        UniConfig::default(),
    )
    .await
}

/// Appends `rows`, each with the labels of its vertex, to the table of all
/// vertices.
async fn write_all(storage: &StorageManager, rows: &[(Row, &[&str])]) -> Result<()> {
    let rows: Vec<_> = rows
        .iter()
        .map(|((vid, deleted, version), labels)| {
            let labels: Vec<String> = labels.iter().map(|l| (*l).to_owned()).collect();
            (
                Vid::new(*vid),
                labels,
                Properties::new(),
                *deleted,
                *version,
            )
        })
        .collect();
    let batch = MainVertexDataset::build_record_batch(&rows, None, None)?;
    MainVertexDataset::write_batch(storage.head_backend(), batch).await
}

/// Appends `rows` to the table of `Old`.
async fn write_old(storage: &StorageManager, rows: &[Row]) -> Result<()> {
    let schema = storage.schema_manager().schema();
    let table = storage.vertex_dataset("Old")?;
    let vertices: Vec<_> = rows
        .iter()
        .map(|(vid, _, _)| (Vid::new(*vid), vec!["Old".to_owned()], Properties::new()))
        .collect();
    let deleted: Vec<bool> = rows.iter().map(|(_, deleted, _)| *deleted).collect();
    let versions: Vec<u64> = rows.iter().map(|(_, _, version)| *version).collect();
    let batch = table
        .build_record_batch_with_timestamps(&vertices, &deleted, &versions, &schema, None, None)?;
    table
        .write_batch(storage.head_backend(), batch, &schema)
        .await
}

/// The version of the newest row in the table of `Old` of each vertex, and
/// whether it is a tombstone, which wins over a live row of its version.
async fn newest_in_old(storage: &StorageManager) -> Result<BTreeMap<u64, (u64, bool)>> {
    let mut newest = BTreeMap::new();
    for batch in storage
        .head_backend()
        .scan(ScanRequest::all("vertices_Old"))
        .await?
    {
        let column = |name: &str| {
            batch
                .column_by_name(name)
                .with_context(|| format!("no column {name}"))
        };
        let vids = column("_vid")?.as_any().downcast_ref::<UInt64Array>();
        let versions = column("_version")?.as_any().downcast_ref::<UInt64Array>();
        let deleted = column("_deleted")?.as_any().downcast_ref::<BooleanArray>();
        let (vids, versions, deleted) = (
            vids.context("_vid")?,
            versions.context("_version")?,
            deleted.context("_deleted")?,
        );
        for row in 0..batch.num_rows() {
            let read = (versions.value(row), deleted.value(row));
            let best = newest.entry(vids.value(row)).or_insert(read);
            *best = read.max(*best);
        }
    }
    Ok(newest)
}

/// Rows that contradict the table of all vertices are retired at the version
/// of the vertex's newest row there. A row that table cannot explain stays.
#[tokio::test]
async fn only_rows_the_table_of_all_vertices_contradicts_are_retired() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = open(dir.path()).await?;
    write_all(
        &storage,
        &[
            ((1, false, 1), &["Old"]),
            ((1, false, 5), &["New"]),
            ((2, false, 1), &["Old"]),
            ((3, false, 1), &["Old"]),
            ((3, true, 6), &[]),
            ((4, false, 1), &["Old"]),
            ((4, false, 4), &["New", "Old"]),
            ((5, false, 3), &["New"]),
            ((6, false, 2), &["New"]),
        ],
    )
    .await?;
    write_old(
        &storage,
        &[
            // Left at 5, and deleted at 6.
            (1, false, 1),
            (3, false, 1),
            // Has the label, with a newer row elsewhere.
            (2, false, 1),
            (4, false, 1),
            // Contradicted by a row of the same version.
            (5, false, 3),
            // Newer than what the table of all vertices knows.
            (6, false, 9),
            // Unknown there.
            (7, false, 1),
            // Retired already.
            (8, false, 1),
            (8, true, 2),
        ],
    )
    .await?;
    storage.reload_vid_labels_index().await?;

    let want = BTreeMap::from([
        (1, (5, true)),
        (2, (1, false)),
        (3, (6, true)),
        (4, (1, false)),
        (5, (3, true)),
        (6, (9, false)),
        (7, (1, false)),
        (8, (2, true)),
    ]);
    assert_eq!(storage.retire_left_labels().await?, 3);
    assert_eq!(newest_in_old(&storage).await?, want);
    assert_eq!(storage.retire_left_labels().await?, 0, "done already");
    assert_eq!(newest_in_old(&storage).await?, want);
    Ok(())
}

/// Rows a fork wrote on its own branch are retired there, and primary's table
/// stays as it is. The fork's manifest gains the mark of this repair alone.
#[tokio::test]
async fn rows_a_fork_wrote_itself_are_retired_on_its_branch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let storage = open(dir.path()).await?;
    write_all(
        &storage,
        &[((1, false, 1), &["Old"]), ((2, false, 1), &["Old"])],
    )
    .await?;
    write_old(&storage, &[(1, false, 1), (2, false, 1)]).await?;

    let root = dir.path().join("storage");
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&root)?);
    let registry = Arc::new(ForkRegistryHandle::load(store).await?);
    let id = ForkId::new();
    let mut info = ForkInfo::new_pending(id, "f", "uninitialized", 1);
    for table in ["vertices", "vertices_Old"] {
        let uri = root.join(format!("{table}.lance"));
        let uri = uri.to_str().context("utf-8 path")?;
        let branch = format!("fork_{id}_{table}");
        let version = lance_branch::current_version(uri).await?;
        lance_branch::create_branch(uri, &branch, version).await?;
        info.datasets.insert(table.to_owned(), branch);
    }
    let datasets = info.datasets.clone();
    registry.begin_create(info).await?;
    let active = registry.finish_create("f", datasets).await?;
    let scope = Arc::new(ForkScope::new(
        Arc::new(active),
        SchemaDelta::empty(),
        registry,
    ));
    let fork = storage.at_fork(scope);

    // On the fork vertex 1 leaves `Old`, in a flush that also writes a
    // property: the row of before stays the newest in the table of `Old`.
    write_all(&fork, &[((1, false, 3), &["New"])]).await?;
    fork.reload_vid_labels_index().await?;
    let mut manifest = SnapshotManifest::new("of-the-fork".to_owned(), 1);
    manifest.writer_features.clear();
    fork.snapshot_manager().save_snapshot(&manifest).await?;
    fork.snapshot_manager()
        .set_latest_snapshot(&manifest.snapshot_id)
        .await?;

    fork.repair_fork_rows("uninitialized").await?;

    let live = |vids: BTreeMap<u64, (u64, bool)>| -> Vec<u64> {
        vids.into_iter()
            .filter(|(_, (_, deleted))| !deleted)
            .map(|(vid, _)| vid)
            .collect()
    };
    assert_eq!(live(newest_in_old(&fork).await?), [2], "fork");
    assert_eq!(live(newest_in_old(&storage).await?), [1, 2], "primary");
    let latest = fork.snapshot_manager().load_latest_snapshot().await?;
    let latest = latest.context("the fork has a manifest")?;
    let marks: Vec<StoreMark> = StoreMark::ALL
        .into_iter()
        .filter(|mark| mark.is_in(&latest.writer_features))
        .collect();
    assert_eq!(marks, [StoreMark::LEFT_LABELS_RETIRED]);

    fork.repair_fork_rows("uninitialized").await?;
    let again = fork.snapshot_manager().load_latest_snapshot().await?;
    assert_eq!(
        again.context("the fork has a manifest")?.snapshot_id,
        latest.snapshot_id,
        "a mended fork is not mended again"
    );
    Ok(())
}
