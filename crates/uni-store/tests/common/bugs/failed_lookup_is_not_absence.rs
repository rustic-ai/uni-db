// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A lookup that failed is an error, never "nothing there".
//!
//! Each test makes one storage lookup fail while the data it asks about is
//! still stored, and requires the operation to report the failure and to work
//! again once the fault clears. Each path tested here used to read the failure
//! as an absent table, count or file and carry on: adjacency compaction
//! replaced a type's stored edges with the pending deltas alone, a warm cached
//! an adjacency without the stored edges, an open kept an empty label index,
//! and a fork's id allocator could be put back to its starting point.

#![cfg(feature = "lance-backend")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema as ArrowSchema};
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectStorePath;
use object_store::{ObjectStore, ObjectStoreExt};
use tempfile::TempDir;
use uni_common::config::{IndexRebuildConfig, UniConfig};
use uni_common::core::fork::{ForkId, ForkInfo, SchemaDelta};
use uni_common::core::id::Vid;
use uni_common::core::schema::{
    DataType, DistanceMetric, IndexDefinition, SchemaManager, VectorIndexConfig, VectorIndexType,
};
use uni_common::{Properties, Value};
use uni_store::backend::branched::BranchedBackend;
use uni_store::backend::lance::LanceDbBackend;
use uni_store::backend::lance_branch;
use uni_store::backend::table_names::{adjacency_table_name, delta_table_name};
use uni_store::backend::traits::StorageBackend;
use uni_store::backend::types::{ScanRequest, VectorQueryOpts, WriteMode};
use uni_store::fork::{ForkRegistryHandle, ForkScope, id_alloc};
use uni_store::runtime::writer::Writer;
use uni_store::storage::IndexRebuildManager;
use uni_store::storage::compaction::Compactor;
use uni_store::storage::direction::Direction;
use uni_store::storage::manager::StorageManager;

use super::fault_backend::FaultBackend;
use super::fault_store::FaultStore;

struct Store {
    dir: TempDir,
    schema: Arc<SchemaManager>,
    storage: Arc<StorageManager>,
    writer: Writer,
    fault: Arc<FaultBackend>,
    knows: u32,
}

async fn schema_manager(store: Arc<dyn ObjectStore>) -> Arc<SchemaManager> {
    Arc::new(
        SchemaManager::load_from_store(store, &ObjectStorePath::from("schema.json"))
            .await
            .unwrap(),
    )
}

/// A `StorageManager` on `dir` whose backend can be made to fail.
async fn open_on(
    dir: &TempDir,
    schema: &Arc<SchemaManager>,
    config: UniConfig,
    arm: impl FnOnce(&FaultBackend),
) -> (anyhow::Result<StorageManager>, Arc<FaultBackend>) {
    let uri = dir.path().to_str().unwrap().to_string();
    let lance = LanceDbBackend::connect(&uri, None).await.unwrap();
    let fault = Arc::new(FaultBackend::new(Arc::new(lance)));
    arm(&fault);
    let store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let opened =
        StorageManager::new_with_backend(&uri, store, fault.clone(), schema.clone(), config).await;
    (opened, fault)
}

/// `Person` vertices joined by `KNOWS`, over a backend that can fail.
async fn graph_store(config: UniConfig) -> Store {
    let dir = TempDir::new().unwrap();
    let store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let schema = schema_manager(store).await;
    schema.add_label("Person").unwrap();
    schema
        .add_property("Person", "name", DataType::String, true)
        .unwrap();
    let person = || vec!["Person".to_string()];
    let knows = schema.add_edge_type("KNOWS", person(), person()).unwrap();
    schema.save().await.unwrap();
    let (opened, fault) = open_on(&dir, &schema, config, |_| ()).await;
    let storage = Arc::new(opened.unwrap());
    let writer = Writer::new(storage.clone(), schema.clone(), 1)
        .await
        .unwrap();
    Store {
        dir,
        schema,
        storage,
        writer,
        fault,
        knows,
    }
}

impl Store {
    async fn person(&self) -> Vid {
        let vid = self.writer.next_vid().await.unwrap();
        self.writer
            .insert_vertex_with_labels(vid, HashMap::new(), &["Person".to_string()], None)
            .await
            .unwrap();
        vid
    }

    async fn connect(&self, src: Vid, dst: Vid) {
        let eid = self.writer.next_eid(self.knows).await.unwrap();
        self.writer
            .insert_edge(src, dst, self.knows, eid, HashMap::new(), None, None)
            .await
            .unwrap();
    }

    /// `a -> b` folded into L2 by a compaction, then `a -> c` left in the
    /// L1 deltas.
    async fn one_compacted_and_one_pending_edge(&self) -> [Vid; 3] {
        let (a, b, c) = (
            self.person().await,
            self.person().await,
            self.person().await,
        );
        self.connect(a, b).await;
        self.writer.flush_to_l1(None).await.unwrap();
        for direction in ["fwd", "bwd"] {
            Compactor::new(self.storage.clone())
                .compact_adjacency("KNOWS", "Person", direction)
                .await
                .unwrap();
        }
        self.connect(a, c).await;
        self.writer.flush_to_l1(None).await.unwrap();
        [a, b, c]
    }
}

/// `src`'s outgoing `KNOWS` targets as a handle opened now reads them.
async fn targets_after_reopen(store: &Store, src: Vid) -> Vec<Vid> {
    let reopened = StorageManager::new(store.dir.path().to_str().unwrap(), store.schema.clone())
        .await
        .unwrap();
    targets(&reopened, store.knows, src).await.unwrap()
}

/// `src`'s outgoing targets through a fresh warm of `storage`.
async fn targets(storage: &StorageManager, knows: u32, src: Vid) -> anyhow::Result<Vec<Vid>> {
    let adjacency = storage.adjacency_manager();
    let lease = adjacency
        .warm(storage, knows, Direction::Outgoing, None)
        .await?;
    let mut found: Vec<Vid> = adjacency
        .get_neighbors(src, knows, Direction::Outgoing, &lease)
        .into_iter()
        .map(|(vid, _)| vid)
        .collect();
    found.sort_unstable();
    Ok(found)
}

/// Compaction must not take an adjacency table it could not look up for one
/// that does not exist: it then replaced the stored edges with the deltas and
/// cleared the deltas.
#[tokio::test]
async fn adjacency_compaction_keeps_stored_edges_when_the_lookup_fails() {
    let store = graph_store(UniConfig::default()).await;
    let [a, b, c] = store.one_compacted_and_one_pending_edge().await;
    assert_eq!(
        targets_after_reopen(&store, a).await,
        [b, c],
        "control: both edges are stored before the compaction"
    );

    let l2 = adjacency_table_name("KNOWS", "fwd");
    store.fault.set_fail_table_exists_of(Some(&l2));
    let compactor = Compactor::new(store.storage.clone());
    let compacted = compactor.compact_adjacency("KNOWS", "Person", "fwd").await;
    store.fault.set_fail_table_exists_of(None);

    assert_eq!(
        targets_after_reopen(&store, a).await,
        [b, c],
        "a compaction that could not look its table up lost stored edges \
         (it returned {compacted:?})"
    );
    let error = format!(
        "{:#}",
        compacted.expect_err("the failed lookup is reported")
    );
    assert!(error.contains("injected transient LIST failure"), "{error}");

    // The next pass, with the store healthy, folds both.
    compactor
        .compact_adjacency("KNOWS", "Person", "fwd")
        .await
        .unwrap();
    assert_eq!(targets_after_reopen(&store, a).await, [b, c]);
}

/// Vertex compaction must report a failed lookup, not "nothing to compact".
#[tokio::test]
async fn vertex_compaction_reports_a_failed_lookup() {
    let store = graph_store(UniConfig::default()).await;
    store.person().await;
    store.writer.flush_to_l1(None).await.unwrap();
    let compactor = Compactor::new(store.storage.clone());

    store.fault.set_fail_table_exists(true);
    let compacted = compactor.compact_vertices("Person").await;
    store.fault.set_fail_table_exists(false);
    assert!(compacted.is_err(), "a failed lookup read as an empty label");

    let report = compactor.compact_vertices("Person").await.unwrap();
    assert!(report.ran, "control: the label has rows to compact");
}

/// A warm that cannot look a table up must fail, not cache an adjacency
/// without that table's edges and call it current.
#[tokio::test]
async fn an_adjacency_warm_fails_when_a_table_lookup_fails() {
    let store = graph_store(UniConfig::default()).await;
    let [a, b, c] = store.one_compacted_and_one_pending_edge().await;

    for table in [
        adjacency_table_name("KNOWS", "fwd"),
        delta_table_name("KNOWS", "fwd"),
    ] {
        // A new handle, so nothing of the writer's overlay stands in for the
        // edges the failed lookup hides.
        let (opened, fault) =
            open_on(&store.dir, &store.schema, UniConfig::default(), |_| ()).await;
        let storage = opened.unwrap();
        fault.set_fail_table_exists_of(Some(&table));
        let warmed = targets(&storage, store.knows, a).await;
        fault.set_fail_table_exists_of(None);
        assert!(
            warmed.is_err(),
            "a failed lookup of {table} was cached as {warmed:?}, stored edges are {:?}",
            [b, c]
        );
        assert_eq!(
            targets(&storage, store.knows, a).await.unwrap(),
            [b, c],
            "the next warm reads {table} again"
        );
    }
}

/// An open that cannot read the vertex labels must fail: a traversal keeps a
/// target whose labels the index does not know, so an empty index disables
/// every target-label filter.
#[tokio::test]
async fn an_open_that_cannot_read_vertex_labels_fails() {
    let store = graph_store(UniConfig::default()).await;
    let vid = store.person().await;
    store.writer.flush_to_l1(None).await.unwrap();

    let (healthy, _) = open_on(&store.dir, &store.schema, UniConfig::default(), |_| ()).await;
    assert_eq!(
        healthy.unwrap().get_labels_from_index(vid),
        Some(vec!["Person".to_string()]),
        "control: an open indexes the stored labels"
    );

    let (opened, _) = open_on(&store.dir, &store.schema, UniConfig::default(), |fault| {
        fault.set_fail_scan(true);
    })
    .await;
    if let Ok(storage) = &opened {
        panic!(
            "the open succeeded with the stored vertex's labels unknown: {:?}",
            storage.get_labels_from_index(vid)
        );
    }
}

/// An exact L1 search ranks every row, so it needs the row count; without it
/// the search returned the nearest by L2 instead.
#[tokio::test]
async fn an_exact_l1_search_fails_when_the_row_count_does() {
    let dir = TempDir::new().unwrap();
    let object_store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let schema = schema_manager(object_store).await;
    schema.add_label("Doc").unwrap();
    schema
        .add_property("Doc", "v", DataType::Vector { dimensions: 2 }, true)
        .unwrap();
    schema
        .add_index(IndexDefinition::Vector(VectorIndexConfig {
            name: "doc_v".to_string(),
            label: "Doc".to_string(),
            property: "v".to_string(),
            index_type: VectorIndexType::Flat,
            metric: DistanceMetric::L1,
            embedding_config: None,
            metadata: Default::default(),
            default_refine_factor: None,
        }))
        .unwrap();
    schema.save().await.unwrap();
    let (opened, fault) = open_on(&dir, &schema, UniConfig::default(), |_| ()).await;
    let storage = Arc::new(opened.unwrap());
    let writer = Writer::new(storage.clone(), schema, 1).await.unwrap();

    // From the origin: `on_axis` is at L1 5 and L2 5, `diagonal` at L1 6 and
    // L2 4.24. L1 ranks `on_axis` first, L2 the other.
    let mut vids = Vec::new();
    for v in [vec![5.0_f32, 0.0], vec![3.0, 3.0]] {
        let vid = writer.next_vid().await.unwrap();
        let props = Properties::from([("v".to_string(), Value::Vector(v))]);
        writer
            .insert_vertex_with_labels(vid, props, &["Doc".to_string()], None)
            .await
            .unwrap();
        vids.push(vid);
    }
    writer.flush_to_l1(None).await.unwrap();

    let nearest = || {
        storage.vector_search(
            "Doc",
            "v",
            &[0.0, 0.0],
            1,
            None,
            VectorQueryOpts::default(),
            None,
        )
    };
    assert_eq!(
        nearest().await.unwrap()[0].0,
        vids[0],
        "control: the nearest by L1"
    );
    fault.set_fail_count_rows(true);
    let found = nearest().await;
    assert!(
        found.is_err(),
        "the wrong neighbour was returned: {found:?}"
    );
}

/// A status refresh that cannot count a delta table keeps the last status
/// instead of reporting the table empty.
#[tokio::test]
async fn compaction_status_keeps_its_counts_when_a_table_cannot_be_counted() {
    status_survives(FaultBackend::set_fail_count_rows).await;
}

/// The same for the scan the age of the oldest row is read with.
#[tokio::test]
async fn compaction_status_keeps_its_age_when_a_table_cannot_be_scanned() {
    status_survives(FaultBackend::set_fail_scan).await;
}

async fn status_survives(arm: fn(&FaultBackend, bool)) {
    let mut config = UniConfig::default();
    config.compaction.check_interval = Duration::from_millis(50);
    config.compaction.max_l1_runs = usize::MAX;
    let store = graph_store(config).await;
    let (a, b) = (store.person().await, store.person().await);
    store.connect(a, b).await;
    store.writer.flush_to_l1(None).await.unwrap();

    let (shutdown, _) = tokio::sync::broadcast::channel(1);
    let task = store
        .storage
        .clone()
        .start_background_compaction(shutdown.subscribe());
    let status = || store.storage.compaction_status().unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while status().l1_rows == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("control: a refresh counts the stored delta rows");
    let rows = status().l1_rows;

    arm(&store.fault, true);
    // Several intervals: a refresh in flight when the fault was armed may
    // still finish with the right counts.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let faulted = status();
    arm(&store.fault, false);
    assert_eq!(faulted.l1_rows, rows, "a failed read counted as no rows");
    assert!(
        faulted.oldest_l1_age > Duration::ZERO,
        "a failed read counted as no age"
    );
    shutdown.send(()).unwrap();
    task.await.unwrap();
}

/// A fork's allocator file that exists but cannot be read must be left alone:
/// replacing it put the fork's next ids back to its creation point.
#[tokio::test]
async fn a_fork_allocator_that_cannot_be_read_is_not_replaced() {
    let dir = TempDir::new().unwrap();
    let inner: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let fault = Arc::new(FaultStore::new(inner.clone()));
    let store: Arc<dyn ObjectStore> = fault.clone();
    let id = ForkId::new();
    let read = || async {
        let file = inner.get(&id_alloc::id_allocator_path(&id)).await.unwrap();
        file.bytes().await.unwrap()
    };

    id_alloc::bootstrap_fork_from_primary_hwm(store.clone(), &id, 900, 700)
        .await
        .unwrap();
    let advanced = read().await;

    fault.set_fail_get(true);
    let again = id_alloc::bootstrap_fork_from_primary_hwm(store.clone(), &id, 100, 100).await;
    fault.set_fail_get(false);
    assert_eq!(
        read().await,
        advanced,
        "the allocator was put back to the creation-time marks"
    );
    assert!(again.is_err(), "the failed read is reported");
}

fn ids_batch(ids: Vec<u64>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![Field::new(
        "id",
        ArrowDataType::UInt64,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(ids))]).unwrap()
}

/// A fork's write to a table it has not branched looks the table's schema up;
/// when that fails, the write must fail rather than treat the table as new.
#[tokio::test]
async fn a_fork_write_reports_a_failed_schema_lookup() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().to_str().unwrap();
    let lance = LanceDbBackend::connect(uri, None).await.unwrap();
    lance
        .create_table("rows", vec![ids_batch(vec![1, 2, 3])])
        .await
        .unwrap();
    let fault = Arc::new(FaultBackend::new(Arc::new(lance)));
    let store: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let registry = Arc::new(ForkRegistryHandle::load(store).await.unwrap());
    let info = ForkInfo::new_pending(ForkId::new(), "scenario", "snap-1", 1);
    registry.begin_create(info).await.unwrap();
    let active = registry
        .finish_create("scenario", Default::default())
        .await
        .unwrap();
    let scope = Arc::new(ForkScope::new(
        Arc::new(active),
        SchemaDelta::empty(),
        registry,
    ));
    let branched = BranchedBackend::new(fault.clone(), scope.clone());
    let batch = || vec![ids_batch(vec![4])];

    fault.set_fail_table_schema(true);
    let written = branched.write("rows", batch(), WriteMode::Append).await;
    let schema = batch()[0].schema();
    let replaced = branched.replace_table_atomic("rows", batch(), schema).await;
    fault.set_fail_table_schema(false);
    assert!(
        written.is_err() && replaced.is_err(),
        "a failed schema lookup read as an absent table: write {written:?}, replace {replaced:?}"
    );
    assert_eq!(scope.branch_for("rows"), None, "no branch was cut");

    branched
        .write("rows", batch(), WriteMode::Append)
        .await
        .unwrap();
    let rows = branched.scan(ScanRequest::all("rows")).await.unwrap();
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
}

/// `get_table_schema` answers `None` for a table that does not exist (or whose
/// first commit never landed), and fails for one it cannot open.
#[tokio::test]
async fn an_unreadable_table_has_an_error_not_an_absent_schema() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().to_str().unwrap();
    let lance = LanceDbBackend::connect(uri, None).await.unwrap();
    lance
        .create_table("rows", vec![ids_batch(vec![1])])
        .await
        .unwrap();
    assert!(lance.get_table_schema("absent").await.unwrap().is_none());
    std::fs::create_dir_all(dir.path().join("cut_short.lance/data")).unwrap();
    assert!(lance.get_table_schema("cut_short").await.unwrap().is_none());

    let versions = dir.path().join("rows.lance/_versions");
    for manifest in std::fs::read_dir(versions).unwrap() {
        let manifest = manifest.unwrap().path();
        if manifest.extension().is_some_and(|e| e == "manifest") {
            std::fs::write(manifest, b"not a manifest").unwrap();
        }
    }
    let fresh = LanceDbBackend::connect(uri, None).await.unwrap();
    let schema = fresh.get_table_schema("rows").await;
    assert!(schema.is_err(), "an unreadable table read as {schema:?}");
}

/// The queue of pending index rebuilds that cannot be read must fail the
/// manager: started without it, the next save replaced the file and the
/// queued rebuilds were lost.
#[tokio::test]
async fn an_unreadable_rebuild_queue_is_not_an_empty_one() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();
    let inner: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let schema = schema_manager(inner.clone()).await;
    schema.add_label("Person").unwrap();
    let fault = Arc::new(FaultStore::new(inner));
    let lance = LanceDbBackend::connect(&uri, None).await.unwrap();
    let storage = StorageManager::new_with_backend(
        &uri,
        fault.clone(),
        Arc::new(lance),
        schema.clone(),
        UniConfig::default(),
    )
    .await
    .unwrap();
    let storage = Arc::new(storage);
    let manager = || {
        IndexRebuildManager::new(
            storage.clone(),
            schema.clone(),
            IndexRebuildConfig::default(),
        )
    };
    let queued = manager().await.unwrap();
    queued.schedule(vec!["Person".to_string()]).await.unwrap();
    assert_eq!(manager().await.unwrap().status().len(), 1, "control");

    fault.set_fail_get(true);
    let blind = manager().await.map(|m| m.status().len());
    fault.set_fail_get(false);
    assert!(blind.is_err(), "the queue read as {blind:?} tasks");
}

/// Overwrites the manifests of `dataset` that `pick` selects, by version.
fn garble_manifests(dataset: &std::path::Path, pick: impl Fn(u64) -> bool) {
    let mut hit = 0;
    for entry in std::fs::read_dir(dataset.join("_versions")).unwrap() {
        let path = entry.unwrap().path();
        let Some(number) = path
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".manifest"))
            .and_then(|n| n.parse::<u64>().ok())
        else {
            continue;
        };
        // The newest-first naming scheme stores `u64::MAX - version`.
        let version = number.min(u64::MAX - number);
        if pick(version) {
            std::fs::write(&path, b"not a manifest").unwrap();
            hit += 1;
        }
    }
    assert!(hit > 0, "no manifest matched in {}", dataset.display());
}

/// Recovery asks a table's history whether a bulk load's rows were already
/// published. A version of it that cannot be read leaves the question open:
/// read as "not in this version", the rows were appended a second time.
#[tokio::test]
async fn a_recorded_publish_does_not_repeat_when_the_history_is_unreadable() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().to_str().unwrap();
    let lance = LanceDbBackend::connect(uri, None).await.unwrap();
    lance
        .create_table("rows", vec![ids_batch(vec![1])])
        .await
        .unwrap();
    let before = lance.get_table_version("rows").await.unwrap();
    let staged = lance
        .stage_append("rows", vec![ids_batch(vec![2, 3])])
        .await
        .unwrap();
    let record = lance
        .staged_record("rows", std::slice::from_ref(&staged))
        .unwrap()
        .unwrap();
    lance.publish_staged("rows", vec![staged]).await.unwrap();
    let published = lance.get_table_version("rows").await.unwrap().unwrap();
    // Compaction rewrites the fragments, so only the history names the files.
    lance
        .optimize_table("rows", Duration::from_secs(3600))
        .await
        .unwrap();
    assert!(
        lance.get_table_version("rows").await.unwrap().unwrap() > published,
        "control: the table was rewritten"
    );
    garble_manifests(&dir.path().join("rows.lance"), |v| v == published);

    let fresh = LanceDbBackend::connect(uri, None).await.unwrap();
    let repeated = fresh.publish_staged_record("rows", &record, before).await;
    assert_eq!(
        fresh.count_rows("rows", None).await.unwrap(),
        3,
        "the load was applied twice ({repeated:?})"
    );
    assert!(repeated.is_err(), "the unreadable version is reported");
}

/// A half-made branch whose own dataset cannot be read is still there: its
/// files must go, not be reported deleted.
#[tokio::test]
async fn deleting_a_branch_that_cannot_be_opened_removes_it() {
    let dir = TempDir::new().unwrap();
    let uri = dir.path().to_str().unwrap();
    let lance = LanceDbBackend::connect(uri, None).await.unwrap();
    lance
        .create_table("rows", vec![ids_batch(vec![1])])
        .await
        .unwrap();
    let dataset = dir.path().join("rows.lance");
    let uri = dataset.to_str().unwrap();
    let version = lance_branch::current_version(uri).await.unwrap();
    lance_branch::create_branch(uri, "work", version)
        .await
        .unwrap();
    // What a create cut short leaves: the clone, without the branch's record.
    std::fs::remove_dir_all(dataset.join("_refs/branches")).unwrap();
    let tree = dataset.join("tree/work");
    garble_manifests(&tree, |_| true);

    let deleted = lance_branch::delete_branch(uri, "work").await;
    assert!(
        deleted.is_err() || !tree.exists(),
        "reported deleted, but its files are still there"
    );
}

/// A fork reads a snapshot it does not have from primary's. When that read
/// fails, the snapshot is not "absent": the first read's answer said so.
#[tokio::test]
async fn a_fork_reports_a_failed_read_of_a_primary_snapshot() {
    use super::fault_store::FaultKind;
    use uni_store::snapshot::manager::SnapshotManager;

    let dir = TempDir::new().unwrap();
    let inner: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let fault = Arc::new(FaultStore::new(inner));
    let snapshots = SnapshotManager::new_for_fork(fault.clone(), ForkId::new());
    // The fork's own object is absent; every try of primary's then fails.
    fault.script_gets(&[
        FaultKind::NotFound,
        FaultKind::Transient,
        FaultKind::Transient,
        FaultKind::Transient,
        FaultKind::Transient,
    ]);
    let error = snapshots.load_snapshot("s").await.unwrap_err();
    assert!(
        !uni_store::store_utils::is_not_found(&error),
        "a failed read was reported as an absent snapshot: {error:#}"
    );
}

/// A damaged manifest is left out of the list of snapshots; one whose read
/// failed may be sound, so the list fails.
#[tokio::test]
async fn a_failed_read_of_a_manifest_fails_the_list() {
    use super::fault_store::FaultKind;
    use uni_store::snapshot::manager::SnapshotManager;

    let dir = TempDir::new().unwrap();
    let manifests = dir.path().join("catalog/manifests");
    std::fs::create_dir_all(&manifests).unwrap();
    std::fs::write(manifests.join("damaged.json"), b"{ not a manifest").unwrap();
    let inner: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let fault = Arc::new(FaultStore::new(inner));
    let snapshots = SnapshotManager::new(fault.clone());
    assert!(snapshots.sound_snapshots().await.unwrap().is_empty());

    fault.script_gets(&[FaultKind::Transient; 4]);
    let listed = snapshots.sound_snapshots().await;
    assert!(listed.is_err(), "{listed:?}");
}
