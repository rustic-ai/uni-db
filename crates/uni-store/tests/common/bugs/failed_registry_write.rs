// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A fork-registry write that failed leaves the registry in the state that
//! recovery would reach, so the operation can be tried again.
//!
//! The clock is paused: failed writes are retried with a backoff.

// Rust guideline compliant

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use object_store::ObjectStore;
use object_store::local::LocalFileSystem;
use object_store::memory::InMemory;
use tempfile::TempDir;
use uni_common::core::fork::{ForkId, ForkInfo, ForkStatus, SchemaDelta};
use uni_store::backend::branched::BranchedBackend;
use uni_store::backend::lance::LanceDbBackend;
use uni_store::backend::traits::StorageBackend;
use uni_store::backend::types::{ScanRequest, WriteMode};
use uni_store::fork::{ForkRegistryHandle, ForkScope};

use super::fault_store::FaultStore;

/// More failures than any retry budget.
const ALWAYS: usize = 1000;

/// A registry over a store whose writes can be made to fail, and that store.
struct Registry {
    inner: Arc<dyn ObjectStore>,
    fault: Arc<FaultStore>,
    handle: ForkRegistryHandle,
}

impl Registry {
    async fn new() -> Self {
        let inner: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let fault = Arc::new(FaultStore::new(inner.clone()));
        let handle = ForkRegistryHandle::load(fault.clone()).await.unwrap();
        Self {
            inner,
            fault,
            handle,
        }
    }

    /// The forks of this handle.
    async fn in_memory(&self) -> Vec<(String, ForkStatus)> {
        states(&self.handle).await
    }

    /// The forks another handle would load.
    async fn stored(&self) -> Vec<(String, ForkStatus)> {
        let other = ForkRegistryHandle::load(self.inner.clone()).await.unwrap();
        states(&other).await
    }
}

async fn states(handle: &ForkRegistryHandle) -> Vec<(String, ForkStatus)> {
    let forks = handle.snapshot().await.forks;
    forks.into_iter().map(|(n, f)| (n, f.status)).collect()
}

fn pending(name: &str) -> ForkInfo {
    ForkInfo::new_pending(ForkId::new(), name, "snap", 1)
}

fn active(name: &str) -> (String, ForkStatus) {
    (name.to_string(), ForkStatus::Active)
}

#[tokio::test(start_paused = true)]
async fn a_fork_that_was_not_registered_is_not_there() {
    let r = Registry::new().await;
    r.fault.fail_next_puts(ALWAYS);
    r.handle.begin_create(pending("f1")).await.unwrap_err();
    r.fault.fail_next_puts(0);
    assert_eq!(r.in_memory().await, []);

    // An unrelated create does not store it either.
    r.handle.begin_create(pending("f2")).await.unwrap();
    assert_eq!(
        r.stored().await,
        [("f2".to_string(), ForkStatus::Pending)],
        "forks stored after f1 failed and f2 was created"
    );
    r.handle
        .begin_create(pending("f1"))
        .await
        .expect("the name is free");
}

#[tokio::test(start_paused = true)]
async fn a_fork_that_was_not_activated_can_be_rolled_back() {
    let r = Registry::new().await;
    r.handle.begin_create(pending("f1")).await.unwrap();
    r.fault.fail_next_puts(ALWAYS);
    r.handle
        .finish_create("f1", BTreeMap::new())
        .await
        .unwrap_err();
    assert_eq!(
        r.in_memory().await,
        [("f1".to_string(), ForkStatus::Pending)],
        "a fork is opened by name once it is Active"
    );

    // Rolled back in memory even if that cannot be stored either.
    r.handle.rollback_create("f1").await.unwrap_err();
    r.fault.fail_next_puts(0);
    assert_eq!(r.in_memory().await, []);
    r.handle.begin_create(pending("f1")).await.unwrap();
    r.handle.finish_create("f1", BTreeMap::new()).await.unwrap();
    assert_eq!(r.stored().await, [active("f1")]);
}

#[tokio::test(start_paused = true)]
async fn a_branch_that_was_not_recorded_is_recorded_by_the_retry() {
    let r = Registry::new().await;
    let info = pending("f1");
    let id = info.id;
    r.handle.begin_create(info).await.unwrap();
    r.handle.finish_create("f1", BTreeMap::new()).await.unwrap();

    r.fault.fail_next_puts(ALWAYS);
    r.handle
        .register_dataset_branch(id, "vertices_A", "branch")
        .await
        .unwrap_err();
    r.fault.fail_next_puts(0);
    r.handle
        .register_dataset_branch(id, "vertices_A", "branch")
        .await
        .unwrap();

    // The retry used to find the mapping in memory and store nothing, so the
    // fork lost the table's rows at the next open.
    let reopened = ForkRegistryHandle::load(r.inner.clone()).await.unwrap();
    let datasets = reopened.get("f1").await.unwrap().datasets;
    assert_eq!(
        datasets.get("vertices_A").map(String::as_str),
        Some("branch")
    );
}

#[tokio::test(start_paused = true)]
async fn a_drop_that_was_not_recorded_can_be_tried_again() {
    let r = Registry::new().await;
    r.handle.begin_create(pending("f1")).await.unwrap();
    r.handle.finish_create("f1", BTreeMap::new()).await.unwrap();

    // No tombstone was stored: nothing has begun.
    r.fault.fail_next_puts(ALWAYS);
    r.handle.begin_drop("f1").await.unwrap_err();
    r.fault.fail_next_puts(0);
    assert_eq!(r.in_memory().await, [active("f1")]);

    let info = r.handle.begin_drop("f1").await.unwrap();
    r.fault.fail_next_puts(ALWAYS);
    r.handle.finish_drop(&info).await.unwrap_err();
    r.fault.fail_next_puts(0);
    // The tombstone is still there, so the next open finishes the drop.
    assert_eq!(r.in_memory().await, []);
    assert_eq!(r.handle.list_tombstones().await.unwrap().len(), 1);
}

fn ids(values: Vec<u64>) -> RecordBatch {
    let schema = ArrowSchema::new(vec![Field::new("id", DataType::UInt64, false)]);
    RecordBatch::try_new(Arc::new(schema), vec![Arc::new(UInt64Array::from(values))]).unwrap()
}

/// A fork's first write to a table cuts a branch and then records it. When the
/// recording failed, every later write to that table failed on the branch that
/// was already there. (Real time: the tables are on disk.)
#[tokio::test]
async fn a_fork_can_write_after_its_branch_was_not_recorded() {
    let dir = TempDir::new().unwrap();
    let lance: Arc<dyn StorageBackend> = Arc::new(
        LanceDbBackend::connect(dir.path().to_str().unwrap(), None)
            .await
            .unwrap(),
    );
    lance
        .create_table("stored", vec![ids(vec![1, 2, 3])])
        .await
        .unwrap();
    let files: Arc<dyn ObjectStore> =
        Arc::new(LocalFileSystem::new_with_prefix(dir.path()).unwrap());
    let fault = Arc::new(FaultStore::new(files));
    let registry = Arc::new(ForkRegistryHandle::load(fault.clone()).await.unwrap());
    registry.begin_create(pending("f1")).await.unwrap();
    let info = registry.finish_create("f1", BTreeMap::new()).await.unwrap();
    let scope = Arc::new(ForkScope::new(
        Arc::new(info),
        SchemaDelta::empty(),
        registry,
    ));
    let fork = BranchedBackend::new(lance, scope.clone());

    // One table primary has already, and one nobody has.
    for table in ["stored", "new"] {
        fault.fail_next_puts(ALWAYS);
        fork.write(table, vec![ids(vec![4])], WriteMode::Append)
            .await
            .expect_err("the branch cannot be recorded");
        fault.fail_next_puts(0);
        assert_eq!(scope.branch_for(table), None);

        fork.write(table, vec![ids(vec![4])], WriteMode::Append)
            .await
            .unwrap_or_else(|e| panic!("retry on `{table}`: {e:#}"));
        let rows = fork.scan(ScanRequest::all(table)).await.unwrap();
        assert_eq!(
            rows.iter().map(RecordBatch::num_rows).sum::<usize>(),
            1,
            "rows of `{table}` on the fork"
        );
    }
}
