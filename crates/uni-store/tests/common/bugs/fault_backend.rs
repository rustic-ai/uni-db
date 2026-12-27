// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A `StorageBackend` wrapper that delegates to an inner backend but can be
//! armed to fail reads with an error — modeling a transient object-store
//! failure. `table_exists` models a directory-listing (LIST) blip; `scan`
//! models a read that reaches the store and fails.
//!
//! Used to show that fail-open call sites collapse such a transient error
//! into "absent" and silently return an empty result (#233).

#![cfg(feature = "lance-backend")]
#![allow(dead_code)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use anyhow::{Result, anyhow};
use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use async_trait::async_trait;
use uni_store::backend::branching::ForkBranching;
use uni_store::backend::traits::{RecordBatchStream, StorageBackend, TableWriteGuard};
use uni_store::backend::types::{
    DistanceMetric, FilterExpr, ScanRequest, VectorQueryOpts, WriteMode,
};
use uni_store::runtime::counters::QueryCounters;

pub struct FaultBackend {
    inner: Arc<dyn StorageBackend>,
    fail_table_exists: AtomicBool,
    fail_scan: AtomicBool,
    fail_write: AtomicBool,
    fail_table_schema: AtomicBool,
    fail_count_rows: AtomicBool,
    /// The one table whose `table_exists` fails, when set.
    fail_exists_of: std::sync::Mutex<Option<String>>,
    scan_count: AtomicUsize,
}

impl FaultBackend {
    pub fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            fail_table_exists: AtomicBool::new(false),
            fail_scan: AtomicBool::new(false),
            fail_write: AtomicBool::new(false),
            fail_table_schema: AtomicBool::new(false),
            fail_count_rows: AtomicBool::new(false),
            fail_exists_of: std::sync::Mutex::new(None),
            scan_count: AtomicUsize::new(0),
        }
    }

    /// Storage round-trips issued through `scan` and `scan_stream` so far.
    ///
    /// Counted here rather than via `QueryCounters` because the read paths this
    /// observes — `load_subgraph`'s adjacency and delta reads — build their
    /// `ScanRequest`s without counters, so the query-level counter cannot see
    /// them. Decorating the backend counts what actually reaches storage,
    /// whoever built the request.
    pub fn scans(&self) -> usize {
        self.scan_count.load(Ordering::SeqCst)
    }

    /// Resets the round-trip count, so one fixture can time two arms.
    pub fn reset_scans(&self) {
        self.scan_count.store(0, Ordering::SeqCst);
    }

    pub fn set_fail_table_exists(&self, on: bool) {
        self.fail_table_exists.store(on, Ordering::SeqCst);
    }

    /// Arms `table_exists` to fail for `table` alone (`None` disarms).
    ///
    /// For a caller that reads several tables: failing every probe stops it at
    /// the first one, which may not be the one under test.
    pub fn set_fail_table_exists_of(&self, table: Option<&str>) {
        *self.fail_exists_of.lock().unwrap() = table.map(str::to_owned);
    }

    /// Arms `get_table_schema` to fail with a transient read error.
    pub fn set_fail_table_schema(&self, on: bool) {
        self.fail_table_schema.store(on, Ordering::SeqCst);
    }

    /// Arms `count_rows` to fail with a transient read error.
    pub fn set_fail_count_rows(&self, on: bool) {
        self.fail_count_rows.store(on, Ordering::SeqCst);
    }

    /// Arms `scan` (and `scan_stream`) to fail with a transient read error.
    ///
    /// Distinct from `set_fail_table_exists`: a caller that probes existence
    /// first and then reads has two separate places to swallow the failure,
    /// and a fix that only covers the probe leaves the read uncovered.
    pub fn set_fail_scan(&self, on: bool) {
        self.fail_scan.store(on, Ordering::SeqCst);
    }

    /// Arms every table-writing method to fail, modelling a store that accepts
    /// reads and refuses writes — which is what an async flush's stream phase
    /// runs into. Broader than `write` alone because the flush reaches Lance
    /// through whichever of create/open/append the table's state calls for.
    pub fn set_fail_write(&self, on: bool) {
        self.fail_write.store(on, Ordering::SeqCst);
    }
}

#[async_trait]
impl StorageBackend for FaultBackend {
    async fn table_names(&self) -> Result<Vec<String>> {
        self.inner.table_names().await
    }

    async fn table_exists(&self, name: &str) -> Result<bool> {
        if self.fail_table_exists.load(Ordering::SeqCst)
            || self.fail_exists_of.lock().unwrap().as_deref() == Some(name)
        {
            return Err(anyhow!("injected transient LIST failure for {name}"));
        }
        self.inner.table_exists(name).await
    }

    async fn create_table(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        if self.fail_write.load(Ordering::SeqCst) {
            return Err(anyhow!("injected write failure for {name}"));
        }
        self.inner.create_table(name, batches).await
    }

    async fn create_empty_table(&self, name: &str, schema: Arc<ArrowSchema>) -> Result<()> {
        if self.fail_write.load(Ordering::SeqCst) {
            return Err(anyhow!("injected write failure for {name}"));
        }
        self.inner.create_empty_table(name, schema).await
    }

    async fn open_or_create_table(&self, name: &str, schema: Arc<ArrowSchema>) -> Result<()> {
        if self.fail_write.load(Ordering::SeqCst) {
            return Err(anyhow!("injected write failure for {name}"));
        }
        self.inner.open_or_create_table(name, schema).await
    }

    async fn drop_table(&self, name: &str) -> Result<()> {
        self.inner.drop_table(name).await
    }

    async fn scan(&self, request: ScanRequest) -> Result<Vec<RecordBatch>> {
        self.scan_count.fetch_add(1, Ordering::SeqCst);
        if self.fail_scan.load(Ordering::SeqCst) {
            return Err(anyhow!(
                "injected transient read failure for {}",
                request.table_name
            ));
        }
        self.inner.scan(request).await
    }

    async fn scan_stream(&self, request: ScanRequest) -> Result<RecordBatchStream> {
        self.scan_count.fetch_add(1, Ordering::SeqCst);
        if self.fail_scan.load(Ordering::SeqCst) {
            return Err(anyhow!(
                "injected transient read failure for {}",
                request.table_name
            ));
        }
        self.inner.scan_stream(request).await
    }

    async fn get_table_schema(&self, name: &str) -> Result<Option<Arc<ArrowSchema>>> {
        if self.fail_table_schema.load(Ordering::SeqCst) {
            return Err(anyhow!("injected transient schema read failure for {name}"));
        }
        self.inner.get_table_schema(name).await
    }

    async fn count_rows(&self, table_name: &str, filter: Option<&FilterExpr>) -> Result<usize> {
        if self.fail_count_rows.load(Ordering::SeqCst) {
            return Err(anyhow!("injected transient count failure for {table_name}"));
        }
        self.inner.count_rows(table_name, filter).await
    }

    async fn write(
        &self,
        table_name: &str,
        batches: Vec<RecordBatch>,
        mode: WriteMode,
    ) -> Result<()> {
        if self.fail_write.load(Ordering::SeqCst) {
            return Err(anyhow!("injected write failure for {table_name}"));
        }
        self.inner.write(table_name, batches, mode).await
    }

    async fn delete_rows(&self, table_name: &str, filter: &FilterExpr) -> Result<()> {
        self.inner.delete_rows(table_name, filter).await
    }

    async fn replace_table_atomic(
        &self,
        name: &str,
        batches: Vec<RecordBatch>,
        schema: Arc<ArrowSchema>,
    ) -> Result<()> {
        self.inner.replace_table_atomic(name, batches, schema).await
    }

    async fn lock_table_for_write(&self, name: &str) -> TableWriteGuard {
        self.inner.lock_table_for_write(name).await
    }

    async fn get_table_version(&self, table_name: &str) -> Result<Option<u64>> {
        self.inner.get_table_version(table_name).await
    }

    async fn rollback_table(&self, table_name: &str, target_version: u64) -> Result<()> {
        self.inner.rollback_table(table_name, target_version).await
    }

    async fn optimize_table(
        &self,
        table_name: &str,
        version_retention: std::time::Duration,
    ) -> Result<uni_store::backend::OptimizeReport> {
        self.inner
            .optimize_table(table_name, version_retention)
            .await
    }

    async fn recover_staging(&self, table_name: &str) -> Result<()> {
        self.inner.recover_staging(table_name).await
    }

    fn base_uri(&self) -> &str {
        self.inner.base_uri()
    }

    fn branching(&self) -> Option<Arc<dyn ForkBranching>> {
        self.inner.branching()
    }

    fn supports_vector_search(&self) -> bool {
        self.inner.supports_vector_search()
    }

    async fn vector_search(
        &self,
        table: &str,
        column: &str,
        query: &[f32],
        k: usize,
        metric: DistanceMetric,
        filter: FilterExpr,
        opts: VectorQueryOpts,
        counters: Option<Arc<QueryCounters>>,
    ) -> Result<Vec<RecordBatch>> {
        self.inner
            .vector_search(table, column, query, k, metric, filter, opts, counters)
            .await
    }

    fn check_write_fence(&self) -> Result<()> {
        self.inner.check_write_fence()
    }

    async fn notify_table_created(&self, name: &str) {
        self.inner.notify_table_created(name).await;
    }

    fn attach_read_cut(&self, cut: Arc<uni_store::storage::read_cut::ReadCut>) {
        self.inner.attach_read_cut(cut);
    }

    /// Never stages: appends are written visibly.
    fn stages_invisibly(&self) -> bool {
        false
    }

    async fn discard_staged(
        &self,
        _table_name: &str,
        _staged: Vec<uni_store::backend::traits::StagedAppend>,
    ) -> Result<()> {
        Ok(())
    }

    fn hold_staged_files(&self, _table_name: &str) -> uni_store::backend::traits::StagedFilesHold {
        uni_store::backend::traits::StagedFilesHold::none()
    }

    fn hold_cleanup(&self) -> uni_store::backend::traits::CleanupHold {
        self.inner.hold_cleanup()
    }

    async fn delete_table_tag(&self, table_name: &str, tag: &str) -> Result<()> {
        self.inner.delete_table_tag(table_name, tag).await
    }

    fn invalidate_cache(&self, table_name: &str) {
        self.inner.invalidate_cache(table_name);
    }

    fn clear_cache(&self) {
        self.inner.clear_cache();
    }

    fn at_table_versions(
        &self,
        versions: &std::collections::BTreeMap<String, u64>,
    ) -> Option<Arc<dyn StorageBackend>> {
        // No view of older versions: it would read past this wrapper.
        let _ = versions;
        None
    }

    async fn list_indexes(&self, table: &str) -> Result<Vec<uni_store::backend::types::IndexInfo>> {
        self.inner.list_indexes(table).await
    }
}
