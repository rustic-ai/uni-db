// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Lance implementation of the [`StorageBackend`] trait.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Result, anyhow};
use arrow_array::RecordBatch;
use arrow_schema::Schema as ArrowSchema;
use async_trait::async_trait;
use dashmap::DashMap;
use futures::{Stream, StreamExt, TryStreamExt};

use uni_common::core::schema::TokenizerConfig;

use super::lance_branch;
use super::lance_directory::{LanceCacheSizes, LanceDirectory};
use super::traits::{RecordBatchStream, StorageBackend};
use super::types::*;
use crate::runtime::counters::{QueryCounters, SearchKind};
use crate::store_utils::{carrying, explained};

/// Lance implementation of [`StorageBackend`].
///
/// Built directly on `lance::Dataset` via [`LanceDirectory`]; the `lancedb`
/// layer it once wrapped has been removed. All Lance-specific code is confined
/// to this module and its siblings (`lance_branch`, `lance_directory`).
pub struct LanceDbBackend {
    /// The directory of Lance datasets this backend addresses.
    ///
    /// Owns table-name → dataset-path resolution and dataset opens; see its
    /// module docs for the layout contract it must uphold.
    directory: LanceDirectory,
    base_uri: String,
    /// Per-table write serialization mutex. Acquired by `write` and
    /// `create_table` around the check-then-create. Without this, two
    /// concurrent async-flush streams that both observe a table as
    /// not-yet-existing can both succeed at `create_table`, and Lance's
    /// CreateTableMode::Create (default) does NOT atomically reject
    /// the second — observed under in-memory backend, where the
    /// second Create writes a new dataset that REPLACES the first,
    /// silently losing the first's batch. Per-table mutex preserves
    /// parallelism across different tables (different labels).
    table_write_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// Existence cache populated lazily by [`Self::table_exists`].
    ///
    /// Avoids paying for [`LanceDirectory::table_names`] (which lists every
    /// table in the database) on every `table_exists` call. uni-db's
    /// query planner calls `table_exists` per-table per-query, so without
    /// this cache, post-flush latency scales with total schema size.
    /// Updated synchronously by `create_table`, `create_empty_table`,
    /// `open_or_create_table`, and `drop_table` so the cache is the
    /// authoritative source after first population. See issue #55.
    existence_cache: DashMap<String, bool>,
    /// Schema cache populated lazily by [`Self::get_table_schema`].
    ///
    /// Lance schemas change by *widening* — [`StorageBackend::evolve_table_schema`]
    /// adds a nullable column or relaxes a `NOT NULL` — and by
    /// [`StorageBackend::change_column`], which renames or drops one. Both
    /// purge this entry while holding the table's write lock. Nothing else
    /// alters columns in place. (Before #249 this said schemas were stable for the table's
    /// lifetime; declaring a property on a populated label now widens it.)
    /// Caching avoids the per-query
    /// dataset open + schema conversion for every Cypher query that
    /// scans a label or edge type. See issue #55.
    schema_cache: DashMap<String, Arc<ArrowSchema>>,
    /// Tables whose staged files are held against version cleanup, with the
    /// number of holds on each (see [`StorageBackend::hold_staged_files`]).
    ///
    /// Lance's cleanup deletes a data file no version references once it is
    /// 7 days old. A staged file is exactly that until it is published, so a
    /// load that staged long ago -- or a committed load whose publish is left
    /// to the next open -- would lose rows to an ordinary compaction pass, and
    /// recovery would then read "every staged file gone" as "published and
    /// since rewritten" and skip it silently.
    staged_holds: Arc<DashMap<String, usize>>,
    /// How many [`StorageBackend::hold_cleanup`] guards are alive.
    cleanup_holds: Arc<AtomicUsize>,
    /// Shared with every [`lance_branch::LanceBranching`] this backend hands out.
    ref_locks: lance_branch::RefLocks,
    /// The table versions a snapshot view reads at; `None` for a live
    /// backend. See [`StorageBackend::at_table_versions`].
    read_versions: Option<Arc<HashMap<String, u64>>>,
    /// The store's read cut, once attached: every commit records the version
    /// it produced there, and checks the version it read against it. Empty
    /// for a snapshot view, which never commits.
    read_cut: Arc<std::sync::OnceLock<Arc<crate::storage::read_cut::ReadCut>>>,
}

/// Opens `table` for a read: at its version in `versions` when that is set
/// (a table missing from it did not exist at the snapshot), at its newest
/// version otherwise.
async fn open_for_read(
    directory: &LanceDirectory,
    versions: Option<&HashMap<String, u64>>,
    table: &str,
) -> Result<lance::Dataset> {
    match versions {
        None => directory.open(table).await,
        Some(versions) => match versions.get(table) {
            Some(&version) => directory.open_at_version(table, version).await,
            None => Err(anyhow!("table '{table}' did not exist at this snapshot")),
        },
    }
}

/// One hold on a table's staged files; released on drop.
struct StagedHoldGuard {
    holds: Arc<DashMap<String, usize>>,
    table: String,
}

impl Drop for StagedHoldGuard {
    fn drop(&mut self) {
        let emptied = match self.holds.get_mut(&self.table) {
            Some(mut count) => {
                *count = count.saturating_sub(1);
                *count == 0
            }
            None => false,
        };
        if emptied {
            self.holds.remove_if(&self.table, |_, count| *count == 0);
        }
    }
}

/// One hold on version cleanup; released on drop.
struct CleanupHoldGuard(Arc<AtomicUsize>);

impl Drop for CleanupHoldGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Map uni's backend-neutral metric onto Lance's.
fn distance_metric_of(metric: DistanceMetric) -> lance_linalg::distance::MetricType {
    match metric {
        DistanceMetric::L2 => lance_linalg::distance::MetricType::L2,
        DistanceMetric::Cosine => lance_linalg::distance::MetricType::Cosine,
        DistanceMetric::Dot => lance_linalg::distance::MetricType::Dot,
    }
}

impl LanceDbBackend {
    /// Connect to a LanceDB database at the given URI.
    pub async fn connect(
        uri: &str,
        storage_options: Option<HashMap<String, String>>,
    ) -> Result<Self> {
        Self::connect_with_cache_sizes(uri, storage_options, LanceCacheSizes::default()).await
    }

    /// Connect to the database at `uri`, sizing the shared Lance session's
    /// index and metadata caches.
    ///
    /// Every table this backend opens, primary or through a fork's
    /// `BranchedBackend` wrapper, reads through that one session.
    ///
    /// # Errors
    ///
    /// Returns an error if `uri` cannot be parsed or its object store cannot
    /// be constructed.
    pub async fn connect_with_cache_sizes(
        uri: &str,
        storage_options: Option<HashMap<String, String>>,
        cache_sizes: LanceCacheSizes,
    ) -> Result<Self> {
        let directory =
            LanceDirectory::connect_with_cache_sizes(uri, storage_options, cache_sizes).await?;

        Ok(Self {
            directory,
            base_uri: uri.to_string(),
            table_write_locks: DashMap::new(),
            existence_cache: DashMap::new(),
            schema_cache: DashMap::new(),
            staged_holds: Arc::new(DashMap::new()),
            cleanup_holds: Arc::default(),
            ref_locks: lance_branch::RefLocks::default(),
            read_versions: None,
            read_cut: Arc::new(std::sync::OnceLock::new()),
        })
    }

    /// Opens `table` for a read; see [`open_for_read`].
    async fn open_read(&self, table: &str) -> Result<lance::Dataset> {
        open_for_read(&self.directory, self.read_versions.as_deref(), table).await
    }

    /// Refuses a write through a snapshot view.
    fn ensure_writable(&self, table: &str) -> Result<()> {
        if self.read_versions.is_some() {
            anyhow::bail!("write to '{table}' through a read-only snapshot view");
        }
        Ok(())
    }

    /// Starts a commit on `table` against the read cut, if one is attached.
    ///
    /// Fails, before anything is committed, once the handle's write fence
    /// has tripped (a lost lease, a closed or read-only handle): every Lance
    /// commit passes here, so a stale writer's background flush, compaction
    /// or index build commits nothing.
    fn begin_commit(&self, table: &str) -> Result<Option<crate::storage::read_cut::CommitTicket>> {
        match self.read_cut.get() {
            Some(cut) => {
                cut.check_fence()?;
                Ok(Some(cut.begin(table)))
            }
            None => Ok(None),
        }
    }

    /// Opens `table` at its newest version to commit to it, checking that
    /// version against the read cut.
    async fn open_for_commit(
        &self,
        table: &str,
    ) -> Result<(
        lance::Dataset,
        Option<crate::storage::read_cut::CommitTicket>,
    )> {
        let ticket = self.begin_commit(table)?;
        let dataset = self.directory.open(table).await?;
        if let Some(ticket) = &ticket {
            ticket.check_read(dataset.version().version)?;
        }
        Ok((dataset, ticket))
    }

    /// Records the version a commit produced. `read` is the version a single
    /// Lance commit was made on, when it was one.
    fn finish_commit(
        ticket: Option<crate::storage::read_cut::CommitTicket>,
        read: Option<u64>,
        version: u64,
    ) -> Result<()> {
        match ticket {
            Some(ticket) => ticket.finish(read, version),
            None => Ok(()),
        }
    }

    /// Waits until no other task lists or deletes tags or branches of `table`;
    /// see [`lance_branch::RefLocks`].
    async fn lock_refs(&self, table: &str) -> tokio::sync::OwnedMutexGuard<()> {
        self.ref_locks
            .lock(&self.directory.dataset_uri(table))
            .await
    }

    /// Deletes the versions of `table` older than `version_retention`, with the
    /// files that only they use.
    ///
    /// `dataset` is `table` at its newest version. A version that a tag names
    /// stays, and with it, whatever its age, the fork point of every fork: its
    /// pin is a tag (see [`lance_branch`]). Lance looks for branches too, but
    /// knows one only by the path it was made under.
    ///
    /// Nothing is deleted, and the space is left to a later pass, while
    ///
    /// - staged files of the table are held: Lance also deletes every
    ///   unreferenced data file older than 7 days, and a staged file is
    ///   unreferenced until it is published;
    /// - a fork is being made ([`StorageBackend::hold_cleanup`]);
    /// - a branch without a pin reads files of the table that Lance does not see
    ///   it reads ([`lance_branch::unprotected_branches`]).
    ///
    /// # Errors
    ///
    /// Returns an error if the branches and tags cannot be read, and if Lance
    /// fails to delete.
    async fn prune_old_versions(
        &self,
        table: &str,
        dataset: &lance::Dataset,
        version_retention: std::time::Duration,
    ) -> Result<lance::dataset::cleanup::RemovalStats> {
        let nothing = lance::dataset::cleanup::RemovalStats::default();
        if self.staged_holds.get(table).is_some_and(|count| *count > 0) {
            tracing::info!(
                table = %table,
                "skipping version cleanup: a bulk load holds staged files of this table"
            );
            return Ok(nothing);
        }
        let policy = lance::dataset::cleanup::CleanupPolicy {
            before_timestamp: Some(
                chrono::Utc::now()
                    - chrono::Duration::from_std(version_retention)
                        .unwrap_or_else(|_| chrono::Duration::days(7)),
            ),
            // A tagged version is kept on purpose: a restorable snapshot
            // pins every table's version with a tag. Lance's default turns
            // an old tagged version into an error, which would fail every
            // compaction of a table once its snapshot outlived the
            // retention window. Tagged versions are kept either way.
            error_if_tagged_old_versions: false,
            // Never the version readers read, nor any after it: until a
            // manifest names this pass's result, readers read the version
            // before it.
            before_version: self
                .read_cut
                .get()
                .and_then(|cut| cut.published())
                .and_then(|published| published.tables.get(table).copied()),
            ..Default::default()
        };
        // After the published version was read: whoever takes a hold from here
        // on reads that version of the table or a later one.
        if self.cleanup_holds.load(Ordering::SeqCst) > 0 {
            tracing::info!(
                table = %table,
                "skipping version cleanup: a fork is being created"
            );
            return Ok(nothing);
        }
        let _refs = self.lock_refs(table).await;
        let unprotected = lance_branch::unprotected_branches(dataset)
            .await
            .map_err(|e| anyhow!("Failed to look for forks of '{table}' before cleanup: {e:#}"))?;
        if !unprotected.is_empty() {
            tracing::warn!(
                table = %table,
                branches = ?unprotected,
                "skipping version cleanup: these branches of forks were made under another path \
                 and could not be pinned, so it might delete files they read; old versions of \
                 the table stay on disk until the forks are dropped"
            );
            return Ok(nothing);
        }
        lance::dataset::cleanup::cleanup_old_versions(dataset, policy)
            .await
            .map_err(|e| anyhow!("Failed to prune old versions of '{table}': {e}"))
    }

    /// Get or insert the per-table write mutex used to serialize
    /// concurrent `write` / `create_table` against the same table.
    /// See `table_write_locks` field doc for context.
    fn write_lock_for(&self, name: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.table_write_locks
            .entry(name.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    /// Write `batches` to `table` with `mode`, on raw Lance.
    ///
    /// `schema` travels separately so the empty case works: an empty `batches`
    /// carries no schema, and `WriteMode::Create` on an empty vector is how a
    /// schema-only table gets materialized. A single zero-row batch is what
    /// actually conveys the schema to Lance — the same normalization
    /// `LanceBranching::reader` performs.
    ///
    /// This is the one place primary writes reach storage, so storage options
    /// are threaded exactly once, via [`LanceDirectory::write_params`].
    async fn write_batches(
        &self,
        table: &str,
        mut batches: Vec<RecordBatch>,
        schema: Arc<ArrowSchema>,
        mode: lance::dataset::WriteMode,
    ) -> Result<()> {
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(schema.clone()));
        }
        let uri = self.directory.dataset_uri(table);
        let mut params = self.directory.write_params(mode);
        let ticket = self.begin_commit(table)?;
        let mut read = None;
        // Resolve once, as Dataset::write does internally. Existing datasets
        // retain their exact format; only absent datasets use Uni's 2.1 policy.
        let destination = match self.directory.open(table).await {
            Ok(dataset) => {
                params.data_storage_version = None;
                let version = dataset.version().version;
                if let Some(ticket) = &ticket {
                    ticket.check_read(version)?;
                }
                read = Some(version);
                lance::dataset::WriteDestination::Dataset(Arc::new(dataset))
            }
            Err(error) if crate::store_utils::is_dataset_not_found(&error) => {
                params.data_storage_version =
                    super::lance_directory::write_params(lance::dataset::WriteMode::Create)
                        .data_storage_version;
                lance::dataset::WriteDestination::Uri(&uri)
            }
            Err(error) => return Err(error),
        };
        let reader = arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        let written = lance::dataset::InsertBuilder::new(destination)
            .with_params(&params)
            .execute_stream(Box::new(reader))
            .await
            .map_err(|e| anyhow!("Write to '{}' ({:?}) failed: {}", table, mode, e))?;
        Self::finish_commit(ticket, read, written.version().version)
    }

    /// Execute a scan query on the primary branch.
    ///
    /// Mirrors [`Self::execute_branch_scan`] with one deliberate difference:
    /// scalar-index pushdown stays **enabled** here. The branch path disables
    /// it because a fork's `base_paths` chain can't resolve a BTree's
    /// `page_lookup.lance` past one level (#106); primary has no such chain,
    /// so it keeps the acceleration. The two paths therefore differ in plan,
    /// never in result set.
    async fn execute_primary_scan(&self, request: &ScanRequest) -> Result<RecordBatchStream> {
        let dataset = self.open_read(&request.table_name).await?;
        let mut scanner = dataset.scan();

        if let ColumnProjection::Columns(cols) = &request.columns {
            scanner.project(cols).map_err(|e| {
                anyhow!(
                    "Project columns {:?} on '{}': {}",
                    cols,
                    request.table_name,
                    e
                )
            })?;
        }

        if !request.filter.is_trivially_true() {
            let sql = request.filter.to_sql()?;
            scanner
                .filter(&sql)
                .map_err(|e| anyhow!("Filter '{}' on '{}': {}", sql, request.table_name, e))?;
        }

        if let Some(limit) = request.limit {
            scanner
                .limit(Some(super::lance_fts::row_limit(limit)), None)
                .map_err(|e| anyhow!("Limit on scan of '{}': {}", request.table_name, e))?;
        }

        attach_scan_stats(&mut scanner, request);

        let stream = scanner
            .try_into_stream()
            .await
            .map_err(|e| carrying(format!("Scan stream on '{}': {e}", request.table_name), e))?;

        let mapped: Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>> =
            Box::pin(stream.map(|r| r.map_err(anyhow::Error::new)));
        Ok(mapped)
    }

    /// Execute a scan query on a Lance branch via the lower-level lance crate.
    async fn execute_branch_scan(
        &self,
        request: &ScanRequest,
        branch: &str,
    ) -> Result<RecordBatchStream> {
        let uri = self.directory.dataset_uri(&request.table_name);
        let dataset = lance_branch::open_branch(&uri, branch).await?;

        let mut scanner = dataset.scan();
        // Disable scalar-index pushdown on branch scans: a fork's `base_paths` chain
        // (child -> parent -> main) resolves data fragments but NOT a scalar (BTree) index's
        // `_indices/<id>/page_lookup.lance` across >1 level, so a filtered branch scan would
        // error on a nested fork (#106). This is result-set neutral — the filter still matches
        // the same rows via a sequential scan — and fork datasets are small, so the lost
        // acceleration is negligible. The primary (non-branch) scan path keeps the index.
        scanner.use_scalar_index(false);

        if let ColumnProjection::Columns(cols) = &request.columns {
            scanner.project(cols).map_err(|e| {
                anyhow!(
                    "Project columns {:?} on '{}@{}': {}",
                    cols,
                    request.table_name,
                    branch,
                    e
                )
            })?;
        }

        if !request.filter.is_trivially_true() {
            let sql = request.filter.to_sql()?;
            scanner.filter(&sql).map_err(|e| {
                anyhow!(
                    "Filter '{}' on '{}@{}': {}",
                    sql,
                    request.table_name,
                    branch,
                    e
                )
            })?;
        }

        if let Some(limit) = request.limit {
            scanner
                .limit(Some(super::lance_fts::row_limit(limit)), None)
                .map_err(|e| anyhow!("Limit on branched scan failed: {}", e))?;
        }

        // Counted too, and expected to report zero index consultation: the
        // `use_scalar_index(false)` above is what makes this the negative half
        // of the index observable. Skipping the callback here would leave that
        // difference unobservable and the assertion unfalsifiable.
        attach_scan_stats(&mut scanner, request);

        let stream = scanner.try_into_stream().await.map_err(|e| {
            carrying(
                format!(
                    "Branched scan stream on '{}@{branch}': {e}",
                    request.table_name
                ),
                e,
            )
        })?;

        let mapped: Pin<Box<dyn Stream<Item = Result<RecordBatch>> + Send>> =
            Box::pin(stream.map(|r| r.map_err(anyhow::Error::new)));
        Ok(mapped)
    }

    /// Run a scan, dispatching to the primary or branch path based on `request.branch`.
    ///
    /// This dispatch — not `BranchedBackend::apply_branch`, which merely *sets*
    /// `request.branch` — is where a fork read actually happens, so it is where
    /// the branch counter is incremented. `BranchedBackend` resolves a branch per
    /// call and falls back to primary for tables the fork has never written, so a
    /// session with fork scope active can and does execute primary scans.
    /// Counting at selection time would report fork reads that never occurred,
    /// which is the difference between an execution witness and a config read.
    async fn execute_scan_stream(&self, request: &ScanRequest) -> Result<RecordBatchStream> {
        if let Some(branch) = request.branch.clone() {
            request.count_branch_scan();
            return self.execute_branch_scan(request, &branch).await;
        }
        self.execute_primary_scan(request).await
    }
}

/// The fragments a staged append wrote, carried inside a
/// [`crate::backend::traits::StagedAppend`].
struct StagedFragments(Vec<lance::table::format::Fragment>);

/// Collects the fragments of `staged`, rejecting rows another backend staged.
fn staged_fragments(
    table_name: &str,
    staged: Vec<crate::backend::traits::StagedAppend>,
) -> Result<Vec<lance::table::format::Fragment>> {
    let mut fragments = Vec::new();
    for append in staged {
        let Some(payload) = append.into_payload() else {
            // Written visibly (an empty batch); nothing to publish or discard.
            continue;
        };
        let StagedFragments(mut f) = *payload.downcast::<StagedFragments>().map_err(|_| {
            anyhow!("rows staged for '{table_name}' were not staged by the Lance backend")
        })?;
        fragments.append(&mut f);
    }
    Ok(fragments)
}

impl LanceDbBackend {
    /// Commit `fragments` as one Append onto `dataset`, which the caller opened
    /// under the table's write lock.
    ///
    /// The transaction is built against the version opened under the lock,
    /// not the one the rows were staged against. An Append's fragments do not
    /// depend on the table's other contents, so re-basing them is exact:
    /// whatever was committed since staging — a flush, a compaction rewrite, a
    /// delete — stays, and nothing can conflict because the lock holds every
    /// in-process writer off.
    async fn commit_staged_append(
        &self,
        table_name: &str,
        dataset: Arc<lance::Dataset>,
        fragments: Vec<lance::table::format::Fragment>,
        ticket: Option<crate::storage::read_cut::CommitTicket>,
    ) -> Result<()> {
        use lance::dataset::transaction::{Operation, TransactionBuilder};

        let read = dataset.version().version;
        if let Some(ticket) = &ticket {
            ticket.check_read(read)?;
        }
        let transaction =
            TransactionBuilder::new(dataset.version().version, Operation::Append { fragments })
                .build();
        let mut commit = lance::dataset::CommitBuilder::new(dataset);
        if let Some(store_params) = self
            .directory
            .write_params(lance::dataset::WriteMode::Append)
            .store_params
        {
            commit = commit.with_store_params(store_params);
        }
        // Boxed: unboxed, the Send proof of a future holding this one
        // overflows (E0275, as `write_dataset_with_lance_conflict_retry`
        // notes).
        let execute: std::pin::Pin<
            Box<dyn std::future::Future<Output = lance::Result<lance::Dataset>> + Send>,
        > = Box::pin(commit.execute(transaction));
        let published = execute
            .await
            .map_err(|e| anyhow!("Failed to publish staged rows to '{table_name}': {e}"))?;
        Self::finish_commit(ticket, Some(read), published.version().version)
    }
}

/// Whether some retained version of `dataset` after `published_after`
/// references a data file in `paths`: the current manifest, or the Append
/// transaction that first committed them (which survives a later rewrite of
/// those fragments for as long as its version is retained).
///
/// # Errors
///
/// A retained version whose transaction cannot be read: "not committed" would
/// then be a guess, and publishing on it could append the rows twice.
pub(crate) async fn staged_append_committed(
    dataset: &lance::Dataset,
    paths: &HashSet<&str>,
    published_after: Option<u64>,
) -> Result<bool> {
    let shown = dataset.fragments().iter().any(|f| {
        f.files
            .iter()
            .any(|file| paths.contains(file.path.as_str()))
    });
    Ok(shown
        || staged_append_version(dataset, paths, published_after)
            .await?
            .is_some())
}

/// The version that committed the staged files `paths`, when some retained
/// version did (see [`staged_append_committed`]): the Append transaction's
/// version, or the current one when only the current manifest shows them.
///
/// # Errors
///
/// As for [`staged_append_committed`].
pub(crate) async fn staged_append_version(
    dataset: &lance::Dataset,
    paths: &HashSet<&str>,
    published_after: Option<u64>,
) -> Result<Option<u64>> {
    use lance::dataset::transaction::Operation;

    let references = |fragments: &[lance::table::format::Fragment]| {
        fragments.iter().any(|f| {
            f.files
                .iter()
                .any(|file| paths.contains(file.path.as_str()))
        })
    };
    let current = dataset.version().version;
    let first = published_after.map_or(1, |v| v.saturating_add(1));
    for version in first..=current {
        // A pruned version (or one without a transaction file) cannot answer;
        // the caller's file check covers what pruning can hide. Any other
        // failure leaves the question open.
        let transaction = match dataset.read_transaction_by_version(version).await {
            Ok(transaction) => transaction,
            Err(e) => {
                let e = anyhow::Error::from(e);
                if crate::store_utils::is_dataset_not_found(&e) {
                    continue;
                }
                return Err(e.context(format!(
                    "could not read the transaction of version {version}"
                )));
            }
        };
        if let Some(transaction) = transaction
            && let Operation::Append { fragments } = &transaction.operation
            && references(fragments)
        {
            return Ok(Some(version));
        }
    }
    Ok(references(dataset.fragments()).then_some(current))
}

#[async_trait]
impl StorageBackend for LanceDbBackend {
    fn check_write_fence(&self) -> Result<()> {
        match self.read_cut.get() {
            Some(cut) => cut.check_fence(),
            None => Ok(()),
        }
    }

    // ========================
    // Table Lifecycle
    // ========================

    async fn table_names(&self) -> Result<Vec<String>> {
        if let Some(versions) = &self.read_versions {
            return Ok(versions.keys().cloned().collect());
        }
        self.directory
            .table_names()
            .await
            .map_err(|e| anyhow!("Failed to list tables: {}", e))
    }

    async fn table_exists(&self, name: &str) -> Result<bool> {
        if let Some(versions) = &self.read_versions {
            return Ok(versions.contains_key(name));
        }
        if let Some(entry) = self.existence_cache.get(name) {
            return Ok(*entry);
        }
        // The one table's committed versions, as `table_names` checks each
        // table. Listing every table to answer for one cost a round trip per
        // table in the store on an object store, on the first write to each
        // table a flush touches (#355).
        let exists = self
            .directory
            .is_committed(name)
            .await
            .map_err(|e| anyhow!("Failed to check table '{name}': {e:#}"))?;
        // entry().or_insert preserves a value written by a concurrent
        // create_table/drop_table during our `table_names` await, which
        // is the authoritative state. Plain `insert` would race and
        // could overwrite a writer's `true` with our stale `false`.
        let final_value = *self
            .existence_cache
            .entry(name.to_string())
            .or_insert(exists);
        Ok(final_value)
    }

    async fn create_table(&self, name: &str, batches: Vec<RecordBatch>) -> Result<()> {
        self.ensure_writable(name)?;
        if batches.is_empty() {
            return Err(anyhow!(
                "Cannot create table '{}' with empty data. Use create_empty_table instead.",
                name
            ));
        }
        // Serialize concurrent create_table / write per-table. Without
        // this, two threads that both observed "table doesn't exist"
        // can both call create_table; CreateTableMode::Create's
        // exists-error is not perfectly atomic on some backends
        // (notably in-memory in lancedb 0.27.1), and the second Create
        // overwrites the first's data. See `table_write_locks` field doc.
        let lock = self.write_lock_for(name);
        let _guard = lock.lock().await;
        // Re-check existence under the lock. If a sibling stream
        // created the table while we were waiting, fall back to Append
        // (calling the inner machinery directly since we already hold
        // the per-table write lock).
        let schema = batches[0].schema();
        if self.table_exists(name).await? {
            self.write_batches(name, batches, schema, lance::dataset::WriteMode::Append)
                .await
                .map_err(|e| anyhow!("Failed to append (fallback from create) to '{name}': {e}"))?;
            return Ok(());
        }
        self.write_batches(name, batches, schema, lance::dataset::WriteMode::Create)
            .await
            .map_err(|e| anyhow!("Failed to create table '{name}': {e}"))?;
        self.existence_cache.insert(name.to_string(), true);
        Ok(())
    }

    async fn create_empty_table(&self, name: &str, schema: Arc<ArrowSchema>) -> Result<()> {
        self.ensure_writable(name)?;
        self.write_batches(name, Vec::new(), schema, lance::dataset::WriteMode::Create)
            .await
            .map_err(|e| anyhow!("Failed to create empty table '{name}': {e}"))?;
        self.existence_cache.insert(name.to_string(), true);
        Ok(())
    }

    async fn open_or_create_table(&self, name: &str, schema: Arc<ArrowSchema>) -> Result<()> {
        self.ensure_writable(name)?;
        if self.table_exists(name).await? {
            // Just verify it can be opened
            self.directory.open(name).await?;
        } else {
            self.create_empty_table(name, schema).await?;
        }
        Ok(())
    }

    async fn drop_table(&self, name: &str) -> Result<()> {
        self.ensure_writable(name)?;
        self.schema_cache.remove(name);
        let ticket = self.begin_commit(name)?;
        self.directory
            .remove_table(name)
            .await
            .map_err(|e| anyhow!("Failed to drop table '{}': {}", name, e))?;
        if let Some(ticket) = ticket {
            ticket.finish_dropped();
        }
        self.existence_cache.insert(name.to_string(), false);
        Ok(())
    }

    async fn notify_table_created(&self, name: &str) {
        // BranchedBackend creates fork-side datasets via Lance's branch
        // primitives directly, bypassing this backend's create_table.
        // Without this hook the existence_cache (issue #55) would keep
        // a stale `false` and cause queries to silently see no rows.
        self.existence_cache.insert(name.to_string(), true);
    }

    // ========================
    // Read Operations
    // ========================

    /// Evaluates the filter with Lance's own SQL planner, so a row of an
    /// in-memory batch passes exactly when a scan would have returned it.
    /// DataFusion's planner alone would not do: Lance reads `"col"` as a string
    /// literal, DataFusion as a column.
    fn filter_batch(&self, batch: &RecordBatch, filter: &FilterExpr) -> Result<Vec<bool>> {
        use arrow_array::Array;
        let planner = lance::io::exec::Planner::new(batch.schema());
        let expr = planner
            .parse_filter(&filter.to_sql()?)
            .and_then(|e| planner.optimize_expr(e))
            .map_err(|e| anyhow!("filter '{}': {}", filter.to_sql().unwrap_or_default(), e))?;
        let physical = planner
            .create_physical_expr(&expr)
            .map_err(|e| anyhow!("filter: {e}"))?;
        let result = physical
            .evaluate(batch)
            .and_then(|v| v.into_array(batch.num_rows()))
            .map_err(|e| anyhow!("filter: {e}"))?;
        let mask = result
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .ok_or_else(|| anyhow!("filter did not evaluate to a boolean"))?;
        Ok((0..mask.len())
            .map(|i| mask.is_valid(i) && mask.value(i))
            .collect())
    }

    async fn scan(&self, request: ScanRequest) -> Result<Vec<RecordBatch>> {
        // Fail closed (review C1): a scan error — transient I/O, an unparsable
        // filter, a corrupt fragment — MUST propagate, never collapse into an
        // empty result. Callers such as the MERGE existence-check treat "no
        // rows" as "row absent" and would create a duplicate node on a silently
        // swallowed error. The previous `Err(_) => Ok(vec![])` defeated that
        // fail-closed contract.
        //
        // The one benign not-an-error is a not-yet-created table, which
        // genuinely means "no rows". Detect that explicitly via `table_exists`
        // (the existence cache is kept correct for fork/branch datasets by
        // `notify_table_created`) so a missing table stays empty while every
        // real failure surfaces.
        if !self.table_exists(&request.table_name).await? {
            return Ok(vec![]);
        }

        let stream = self.execute_scan_stream(&request).await?;

        stream
            .try_collect()
            .await
            .map_err(|e| explained("Failed to collect scan results", e))
    }

    async fn scan_stream(&self, request: ScanRequest) -> Result<RecordBatchStream> {
        self.execute_scan_stream(&request).await
    }

    async fn get_table_schema(&self, name: &str) -> Result<Option<Arc<ArrowSchema>>> {
        if let Some(entry) = self.schema_cache.get(name) {
            return Ok(Some(entry.clone()));
        }
        if self
            .read_versions
            .as_ref()
            .is_some_and(|versions| !versions.contains_key(name))
        {
            // The table did not exist at this view's snapshot.
            return Ok(None);
        }
        match self.open_read(name).await {
            Ok(dataset) => {
                // `Dataset::schema()` is Lance's own schema type; the trait
                // hands out Arrow. The conversion is what lancedb's
                // `Table::schema()` did internally.
                let schema: Arc<ArrowSchema> = Arc::new(dataset.schema().into());
                self.schema_cache.insert(name.to_string(), schema.clone());
                Ok(Some(schema))
            }
            // A view names the versions it reads; one that is gone is lost,
            // not absent.
            Err(e) if self.read_versions.is_some() => Err(e),
            Err(e) if crate::store_utils::is_dataset_not_found(&e) => Ok(None),
            // A create cut off before its first commit leaves a directory
            // with no version (see `LanceDirectory::is_committed`): no table.
            Err(e) => {
                if self.directory.is_committed(name).await? {
                    Err(e)
                } else {
                    Ok(None)
                }
            }
        }
    }

    async fn count_rows(&self, table_name: &str, filter: Option<&FilterExpr>) -> Result<usize> {
        let dataset = self.open_read(table_name).await?;
        let predicate = filter.map(FilterExpr::to_sql).transpose()?;
        dataset
            .count_rows(predicate)
            .await
            .map_err(|e| carrying(format!("Failed to count rows in '{table_name}': {e}"), e))
    }

    // ========================
    // Write Operations
    // ========================

    async fn write(
        &self,
        table_name: &str,
        batches: Vec<RecordBatch>,
        mode: WriteMode,
    ) -> Result<()> {
        self.ensure_writable(table_name)?;
        if batches.is_empty() {
            return Ok(());
        }

        // Serialize per-table writes. Lance's optimistic concurrency on
        // commit is sufficient for parallel Appends in theory, but
        // under async-flush we observed two concurrent Append/Create
        // mixes producing data loss on the in-memory backend. Holding
        // a per-table mutex eliminates that whole class of races at a
        // cost of serializing writes per-table (parallelism preserved
        // across different tables).
        let lock = self.write_lock_for(table_name);
        let _guard = lock.lock().await;

        let schema = batches[0].schema();
        // lancedb's `add(..).mode(Overwrite)` is `WriteMode::Overwrite`, which
        // commits the new contents as a fresh version rather than mutating in
        // place — that is where `replace_table_atomic`'s atomicity comes from.
        let lance_mode = match mode {
            WriteMode::Append => lance::dataset::WriteMode::Append,
            WriteMode::Overwrite => lance::dataset::WriteMode::Overwrite,
        };
        self.write_batches(table_name, batches, schema, lance_mode)
            .await?;

        Ok(())
    }

    async fn merge_insert(
        &self,
        table_name: &str,
        on: &[&str],
        batches: Vec<RecordBatch>,
    ) -> Result<()> {
        self.ensure_writable(table_name)?;
        if batches.is_empty() {
            return Ok(());
        }

        // Serialize per-table writes (same as `write`).
        let lock = self.write_lock_for(table_name);
        let _guard = lock.lock().await;

        // Build a reader for the partial-column source. The first batch's
        // schema describes the source subschema; Lance compares it against
        // the target via `allow_subschema=true` internally.
        let schema = batches[0].schema();
        let reader = arrow_array::RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
        // `MergeInsertBuilder::try_new` takes owned join-key names.
        let on_owned: Vec<String> = on.iter().map(|s| (*s).to_string()).collect();

        // lancedb's merge_insert is exactly this builder — `try_new` + the
        // when-clauses + `try_build` — so behavior including partial-subschema
        // sources is unchanged. Deliberately NOT setting `WhenNotMatched`
        // beyond the default `DoNothing`: partial writes only update existing
        // rows; CREATE goes through the full-row Append path. Unmatched source
        // rows are dropped.
        let (dataset, ticket) = self.open_for_commit(table_name).await?;
        let read = dataset.version().version;
        let mut builder = lance::dataset::MergeInsertBuilder::try_new(Arc::new(dataset), on_owned)
            .map_err(|e| anyhow!("merge_insert builder on '{}': {}", table_name, e))?;
        builder
            .when_matched(lance::dataset::WhenMatched::UpdateAll)
            .when_not_matched(lance::dataset::WhenNotMatched::DoNothing);
        let job = builder
            .try_build()
            .map_err(|e| anyhow!("merge_insert build on '{}': {}", table_name, e))?;
        let (merged, _) = job
            .execute_reader(Box::new(reader))
            .await
            .map_err(|e| anyhow!("merge_insert on '{}': {}", table_name, e))?;
        Self::finish_commit(ticket, Some(read), merged.version().version)
    }

    async fn delete_rows(&self, table_name: &str, filter: &FilterExpr) -> Result<()> {
        self.ensure_writable(table_name)?;
        // Asked here and not by taking a commit ticket: one dropped without a
        // commit leaves the table's newest version in doubt.
        if let Some(cut) = self.read_cut.get() {
            cut.check_fence()?;
        }
        // As on a branch: a filter that came out empty would empty the table.
        if filter.is_trivially_true() {
            return Err(anyhow!(
                "delete_rows on '{table_name}' requires an explicit predicate; a \
                 trivially-true filter would delete every row. Use \
                 replace_table_atomic with no batches to clear a table deliberately."
            ));
        }
        let (mut dataset, ticket) = self.open_for_commit(table_name).await?;
        let read = dataset.version().version;
        dataset
            .delete(&filter.to_sql()?)
            .await
            .map_err(|e| anyhow!("Failed to delete from '{}': {}", table_name, e))?;
        Self::finish_commit(ticket, Some(read), dataset.version().version)
    }

    async fn replace_table_atomic(
        &self,
        name: &str,
        batches: Vec<RecordBatch>,
        schema: Arc<ArrowSchema>,
    ) -> Result<()> {
        self.ensure_writable(name)?;
        // Clean up leftover staging table
        let staging_name = format!("{}_staging", name);
        if self.table_exists(&staging_name).await? {
            self.drop_table(&staging_name).await?;
        }

        if self.table_exists(name).await? {
            if batches.is_empty() {
                // Clear, not overwrite: an empty Overwrite would drop the
                // schema along with the rows. `delete("true")` keeps the table
                // and its schema, which is what callers expect from "replace
                // with nothing".
                let (mut dataset, ticket) = self.open_for_commit(name).await?;
                let read = dataset.version().version;
                // Columns `schema` names that the table lacks: a derived-column
                // backfill over a table with no rows adds them here, where an
                // Overwrite would have. Kept, the catalog registered them over a
                // table without them and every later write of the label failed.
                let present: std::collections::HashSet<String> = dataset
                    .schema()
                    .fields
                    .iter()
                    .map(|f| f.name.clone())
                    .collect();
                let missing: Vec<arrow_schema::Field> = schema
                    .fields()
                    .iter()
                    .filter(|f| !present.contains(f.name()))
                    .map(|f| f.as_ref().clone().with_nullable(true))
                    .collect();
                dataset
                    .delete("true")
                    .await
                    .map_err(|e| anyhow!("Failed to clear table '{}': {}", name, e))?;
                // On the same handle and ticket: `evolve_table_schema` would
                // take the per-table write lock, which a caller holding it
                // across its scan and this replace (every backfill) already has.
                // The ticket expects one commit after `read`; the delete is this
                // handle's, so the add is checked from the delete's version.
                let mut read = read;
                if !missing.is_empty() {
                    read = dataset.version().version;
                    let added = Arc::new(ArrowSchema::new(missing.clone()));
                    dataset
                        .add_columns(
                            lance::dataset::NewColumnTransform::AllNulls(added),
                            None,
                            None,
                        )
                        .await
                        .map_err(|e| {
                            anyhow!(
                                "Failed to add column(s) {:?} to '{}': {}",
                                missing.iter().map(|f| f.name()).collect::<Vec<_>>(),
                                name,
                                e
                            )
                        })?;
                }
                Self::finish_commit(ticket, Some(read), dataset.version().version)?;
            } else {
                let batch_schema = batches[0].schema();
                self.write_batches(
                    name,
                    batches,
                    batch_schema,
                    lance::dataset::WriteMode::Overwrite,
                )
                .await
                .map_err(|e| anyhow!("Failed to overwrite table '{}': {}", name, e))?;
            }
            // The overwrite may carry another schema (a derived-column
            // backfill adds columns): a cached schema that predates it made
            // the next write refuse the added columns as foreign.
            self.schema_cache.remove(name);
        } else if batches.is_empty() {
            self.create_empty_table(name, schema).await?;
        } else {
            self.create_table(name, batches).await?;
        }
        Ok(())
    }

    async fn evolve_table_schema(
        &self,
        table_name: &str,
        add: &[arrow_schema::Field],
        relax_nullable: &[String],
    ) -> Result<()> {
        self.ensure_writable(table_name)?;
        use lance::dataset::{ColumnAlteration, NewColumnTransform};

        if add.is_empty() && relax_nullable.is_empty() {
            return Ok(());
        }
        // Tables are materialized lazily (nothing calls `open_or_create` up
        // front), so a declared-but-never-flushed label has no dataset yet.
        // The first flush builds it from the full declared schema and needs no
        // widening.
        if !self.table_exists(table_name).await? {
            return Ok(());
        }

        crate::storage::manager::retry_on_lance_conflict(|| async {
            // Serialize against `write` / `merge_insert` / `create_table`,
            // which take this same per-table mutex internally.
            let _guard = self.lock_table_for_write(table_name).await;
            let ticket = self.begin_commit(table_name)?;

            // Reopen *inside* the lock. `add_columns` commits an
            // `Operation::Merge` against the manifest version captured when
            // the dataset was opened, so a handle obtained before the lock is
            // already stale and loses to any append that landed in between.
            // Verified: `phase249_spike_stale_handle_widening_conflicts` in
            // `lance_branch.rs` shows a stale handle returning
            // `RetryableCommitConflict`.
            let mut dataset = self.directory.open(table_name).await?;
            if let Some(ticket) = &ticket {
                ticket.check_read(dataset.version().version)?;
            }
            let current: Arc<ArrowSchema> = Arc::new(dataset.schema().into());

            let mut missing: Vec<arrow_schema::Field> = Vec::new();
            for field in add {
                match current.fields().iter().find(|f| f.name() == field.name()) {
                    // Idempotent: an already-wide table is a no-op, which is
                    // what makes a crash between the widening and the catalog
                    // write recoverable by simply re-running.
                    Some(existing) if existing.data_type() == field.data_type() => {}
                    Some(existing) => {
                        anyhow::bail!(
                            "cannot add column '{}' to '{}' as {:?}: it already exists as {:?}. \
                             A property was re-declared with a different type; the stored column \
                             must be dropped and the data migrated before the new type can be used.",
                            field.name(),
                            table_name,
                            field.data_type(),
                            existing.data_type()
                        );
                    }
                    // Always nullable: `AllNulls` requires it (Lance rejects a
                    // non-nullable all-null column outright), and every
                    // pre-existing row has no value for the new column, so a
                    // NOT NULL stored field would be a claim the data cannot
                    // support.
                    None => missing.push(field.clone().with_nullable(true)),
                }
            }

            if !missing.is_empty() {
                let added = Arc::new(ArrowSchema::new(missing.clone()));
                dataset
                    .add_columns(NewColumnTransform::AllNulls(added), None, None)
                    .await
                    .map_err(|e| {
                        anyhow!(
                            "Failed to add column(s) {:?} to '{}': {}",
                            missing.iter().map(|f| f.name()).collect::<Vec<_>>(),
                            table_name,
                            e
                        )
                    })?;
            }

            // Relaxing NOT NULL -> nullable is the mirror of the add: Lance
            // only tolerates a column *missing* from an appended batch when
            // the stored field is nullable, so a dropped NOT NULL property
            // wedges the table exactly as an added one does.
            let alterations: Vec<ColumnAlteration> = relax_nullable
                .iter()
                .filter(|name| {
                    current
                        .fields()
                        .iter()
                        .any(|f| f.name() == *name && !f.is_nullable())
                })
                .map(|name| ColumnAlteration::new(name.clone()).set_nullable(true))
                .collect();
            if !alterations.is_empty() {
                dataset.alter_columns(&alterations).await.map_err(|e| {
                    anyhow!(
                        "Failed to relax nullability on '{}' for {:?}: {}",
                        table_name,
                        relax_nullable,
                        e
                    )
                })?;
            }

            // `invalidate_cache` is a documented no-op, so purge directly --
            // and do it before releasing the lock, or a concurrent reader
            // re-populates the pre-widen schema and the next append re-diffs
            // against stale data.
            self.schema_cache.remove(table_name);
            Self::finish_commit(ticket, None, dataset.version().version)
        })
        .await
    }

    async fn change_column(
        &self,
        table_name: &str,
        column: &str,
        renamed_to: Option<&str>,
    ) -> Result<()> {
        use lance::dataset::ColumnAlteration;

        self.ensure_writable(table_name)?;
        if !self.table_exists(table_name).await? {
            return Ok(());
        }
        crate::storage::manager::retry_on_lance_conflict(|| async {
            // The same mutex, ticket and reopen as in `evolve_table_schema`.
            let _guard = self.lock_table_for_write(table_name).await;
            let ticket = self.begin_commit(table_name)?;
            let mut dataset = self.directory.open(table_name).await?;
            if let Some(ticket) = &ticket {
                ticket.check_read(dataset.version().version)?;
            }
            let holds = |name: &str| dataset.schema().fields.iter().any(|f| f.name == name);
            if holds(column) {
                // Both commits write a manifest only: Lance keeps the data
                // files and knows a column in them by its id, not its name.
                let in_the_way = renamed_to.filter(|name| holds(name));
                let dropped = if renamed_to.is_none() {
                    Some(column)
                } else {
                    in_the_way
                };
                if let Some(name) = dropped {
                    dataset.drop_columns(&[name]).await.map_err(|e| {
                        anyhow!("Failed to drop column '{name}' of '{table_name}': {e}")
                    })?;
                }
                if let Some(new) = renamed_to {
                    let rename = ColumnAlteration::new(column.to_string()).rename(new.to_string());
                    dataset.alter_columns(&[rename]).await.map_err(|e| {
                        anyhow!("Failed to rename column '{column}' of '{table_name}': {e}")
                    })?;
                }
                self.schema_cache.remove(table_name);
            }
            Self::finish_commit(ticket, None, dataset.version().version)
        })
        .await
    }

    async fn lock_table_for_write(&self, name: &str) -> crate::backend::traits::TableWriteGuard {
        // Same per-table mutex `write` / `merge_insert` / `create_table` take, exposed as
        // an owned guard so a multi-step read-modify-write (the MUVERA FDE backfill's
        // scan → overwrite) can hold it across both calls and serialize against flush
        // appends. `replace_table_atomic`'s table-exists path takes no internal lock, so a
        // holder calling it does not deadlock.
        crate::backend::traits::TableWriteGuard::held(self.write_lock_for(name).lock_owned().await)
    }

    fn stages_invisibly(&self) -> bool {
        true
    }

    fn attach_read_cut(&self, cut: Arc<crate::storage::read_cut::ReadCut>) {
        cut.set_stored_names(Arc::clone(self.directory.stored_names()));
        let _ = self.read_cut.set(cut);
    }

    async fn stage_append(
        &self,
        table_name: &str,
        batches: Vec<RecordBatch>,
    ) -> Result<crate::backend::traits::StagedAppend> {
        self.ensure_writable(table_name)?;
        use lance::dataset::transaction::Operation;

        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            return Ok(crate::backend::traits::StagedAppend::visible(0));
        }
        // Lance's two-step write: the data files are written now, under the
        // dataset's `data/` directory, and referenced by no manifest until
        // `publish_staged` commits them. No per-table lock is needed — nothing
        // is committed — and field ids come from the dataset's schema as of
        // this open, which a later widening (`add_columns`) only extends.
        let dataset = Arc::new(self.directory.open(table_name).await?);
        let params = self
            .directory
            .write_params(lance::dataset::WriteMode::Append);
        let transaction = lance::dataset::InsertBuilder::new(dataset)
            .with_params(&params)
            .execute_uncommitted(batches)
            .await
            .map_err(|e| anyhow!("Failed to stage rows for '{table_name}': {e}"))?;
        match transaction.operation {
            Operation::Append { fragments } => Ok(crate::backend::traits::StagedAppend::pending(
                rows,
                Box::new(StagedFragments(fragments)),
            )),
            other => Err(anyhow!(
                "staging rows for '{table_name}' produced a {other} operation, expected Append"
            )),
        }
    }

    async fn publish_staged(
        &self,
        table_name: &str,
        staged: Vec<crate::backend::traits::StagedAppend>,
    ) -> Result<()> {
        self.ensure_writable(table_name)?;
        let fragments = staged_fragments(table_name, staged)?;
        if fragments.is_empty() {
            return Ok(());
        }
        // Same per-table mutex `write` takes, so the publish serializes with
        // flush appends and with compaction's scan → overwrite.
        let lock = self.write_lock_for(table_name);
        let _guard = lock.lock().await;
        // Begun before the open, so a commit of this handle overlapping it is
        // known as one.
        let ticket = self.begin_commit(table_name)?;
        let dataset = Arc::new(self.directory.open(table_name).await?);
        self.commit_staged_append(table_name, dataset, fragments, ticket)
            .await
    }

    fn hold_staged_files(&self, table_name: &str) -> crate::backend::traits::StagedFilesHold {
        *self.staged_holds.entry(table_name.to_string()).or_insert(0) += 1;
        crate::backend::traits::StagedFilesHold::new(Box::new(StagedHoldGuard {
            holds: Arc::clone(&self.staged_holds),
            table: table_name.to_string(),
        }))
    }

    fn hold_cleanup(&self) -> crate::backend::traits::CleanupHold {
        self.cleanup_holds.fetch_add(1, Ordering::SeqCst);
        crate::backend::traits::CleanupHold::new(Box::new(CleanupHoldGuard(Arc::clone(
            &self.cleanup_holds,
        ))))
    }

    fn staged_record(
        &self,
        table_name: &str,
        staged: &[crate::backend::traits::StagedAppend],
    ) -> Result<Option<serde_json::Value>> {
        let mut fragments: Vec<&lance::table::format::Fragment> = Vec::new();
        for append in staged {
            let Some(payload) = append.payload() else {
                continue;
            };
            let StagedFragments(f) =
                payload.downcast_ref::<StagedFragments>().ok_or_else(|| {
                    anyhow!("rows staged for '{table_name}' were not staged by the Lance backend")
                })?;
            fragments.extend(f);
        }
        if fragments.is_empty() {
            return Ok(None);
        }
        // Lance's own serde form of a fragment: its data files (paths under
        // the dataset's `data/` directory), deletion file and row count.
        Ok(Some(serde_json::to_value(&fragments).map_err(|e| {
            anyhow!("Failed to record staged rows of '{table_name}': {e}")
        })?))
    }

    async fn publish_staged_record(
        &self,
        table_name: &str,
        record: &serde_json::Value,
        published_after: Option<u64>,
    ) -> Result<crate::backend::traits::RecordedPublish> {
        self.ensure_writable(table_name)?;
        use crate::backend::traits::RecordedPublish;

        let fragments: Vec<lance::table::format::Fragment> = serde_json::from_value(record.clone())
            .map_err(|e| {
                anyhow!("Failed to read the recorded staged rows of '{table_name}': {e}")
            })?;
        let paths: HashSet<&str> = fragments
            .iter()
            .flat_map(|f| f.files.iter().map(|file| file.path.as_str()))
            .collect();
        if paths.is_empty() {
            return Ok(RecordedPublish::AlreadyPublished);
        }
        // Under the table's write lock, so no in-process publish of the same
        // record can interleave between the check and the commit.
        let lock = self.write_lock_for(table_name);
        let _guard = lock.lock().await;
        let ticket = self.begin_commit(table_name)?;
        let dataset = Arc::new(self.directory.open(table_name).await?);

        if let Some(landed) = staged_append_version(&dataset, &paths, published_after).await? {
            // Published before a crash. The store holds the table at the
            // version that published it -- not at its newest, which may
            // carry commits no manifest names (a compaction pass that ran
            // after the crash point and was never published), and which the
            // open rolls back with the rest of that pass.
            Self::finish_commit(ticket, None, landed)?;
            return Ok(RecordedPublish::AlreadyPublished);
        }

        // Not found in any retained version. The files settle what that means:
        // all present — never published; all gone — published and later
        // rewritten, with the versions that referenced them since pruned
        // (Lance deletes an unreferenced data file only after its 7-day
        // grace period, so a never-published file is still there); some gone —
        // neither publishing nor skipping is exact, so refuse.
        let data_dir = dataset.data_dir();
        let mut missing = 0usize;
        let mut total = 0usize;
        for fragment in &fragments {
            for file in &fragment.files {
                total += 1;
                let store = dataset
                    .object_store(file.base_id)
                    .await
                    .map_err(|e| anyhow!("Failed to open the store of '{table_name}': {e}"))?;
                let present = store
                    .exists(&data_dir.clone().join(file.path.as_str()))
                    .await
                    .map_err(|e| {
                        anyhow!(
                            "Failed to check staged file '{}' of '{table_name}': {e}",
                            file.path
                        )
                    })?;
                if !present {
                    missing += 1;
                }
            }
        }
        if missing == total {
            tracing::warn!(
                table = %table_name,
                files = total,
                "recorded staged rows are in no retained version and their files are gone; \
                 treating them as published and since rewritten"
            );
            return Ok(RecordedPublish::AlreadyPublished);
        }
        if missing > 0 {
            anyhow::bail!(
                "cannot complete the recorded publish to '{table_name}': {missing} of {total} \
                 staged files are missing and no retained version references them"
            );
        }
        self.commit_staged_append(table_name, dataset, fragments, ticket)
            .await?;
        Ok(RecordedPublish::Published)
    }

    async fn discard_staged(
        &self,
        table_name: &str,
        staged: Vec<crate::backend::traits::StagedAppend>,
    ) -> Result<()> {
        let fragments = staged_fragments(table_name, staged)?;
        if fragments.is_empty() {
            return Ok(());
        }
        // Unreferenced files are already unreachable; deleting them now only
        // returns the space early instead of after Lance's unverified-file
        // grace period (7 days), which an aborted large load would otherwise
        // hold for that long.
        let dataset = self.directory.open(table_name).await?;
        let data_dir = dataset.data_dir();
        let mut first_error = None;
        for fragment in &fragments {
            for file in &fragment.files {
                let removed = match dataset.object_store(file.base_id).await {
                    Ok(store) => {
                        store
                            .delete(&data_dir.clone().join(file.path.as_str()))
                            .await
                    }
                    Err(e) => Err(e),
                };
                if let Err(e) = removed {
                    first_error.get_or_insert_with(|| {
                        anyhow!(
                            "Failed to delete staged file '{}' of '{table_name}': {e}",
                            file.path
                        )
                    });
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    // ========================
    // Versioning / MVCC
    // ========================

    async fn get_table_version(&self, table_name: &str) -> Result<Option<u64>> {
        if let Some(versions) = &self.read_versions {
            return Ok(versions.get(table_name).copied());
        }
        if !self.table_exists(table_name).await? {
            return Ok(None);
        }
        let dataset = self.directory.open(table_name).await?;
        Ok(Some(dataset.version().version))
    }

    async fn rollback_table(&self, table_name: &str, target_version: u64) -> Result<()> {
        self.ensure_writable(table_name)?;
        let ticket = self.begin_commit(table_name)?;
        // lancedb's protocol was `checkout(v)` then `restore()`: pin the handle
        // to the target version, then commit that as a new version. Opening
        // directly at the version is the same first step, and `restore` is
        // Lance's own — lancedb only forwarded it.
        let mut dataset = self
            .directory
            .open_at_version(table_name, target_version)
            .await
            .map_err(|e| {
                anyhow!(
                    "Failed to checkout version {} for '{}': {}",
                    target_version,
                    table_name,
                    e
                )
            })?;
        dataset.restore().await.map_err(|e| {
            anyhow!(
                "Failed to restore '{}' to version {}: {}",
                table_name,
                target_version,
                e
            )
        })?;
        // The restored version carries its own schema: a column added after
        // it is gone, and a cached schema that still lists it would make every
        // projection of that column fail in Lance.
        self.schema_cache.remove(table_name);
        Self::finish_commit(ticket, None, dataset.version().version)
    }

    async fn tag_table_version(&self, table_name: &str, tag: &str, version: u64) -> Result<()> {
        self.ensure_writable(table_name)?;
        let dataset = self.directory.open_for_refs(table_name).await?;
        dataset.tags().create(tag, version).await.map_err(|e| {
            anyhow!(
                "Failed to tag '{}' v{} as '{}': {}",
                table_name,
                version,
                tag,
                e
            )
        })
    }

    async fn delete_table_tag(&self, table_name: &str, tag: &str) -> Result<()> {
        if !self.table_exists(table_name).await? {
            return Ok(());
        }
        let _refs = self.lock_refs(table_name).await;
        let dataset = self.directory.open(table_name).await?;
        match dataset.tags().delete(tag).await {
            Ok(()) => Ok(()),
            Err(e) if matches!(e.find_root(), lance::Error::RefNotFound { .. }) => Ok(()),
            Err(e) => Err(anyhow!(
                "Failed to remove tag '{}' from '{}': {}",
                tag,
                table_name,
                e
            )),
        }
    }

    // ========================
    // Maintenance
    // ========================

    async fn optimize_table(
        &self,
        table_name: &str,
        version_retention: std::time::Duration,
    ) -> Result<OptimizeReport> {
        self.ensure_writable(table_name)?;
        let (mut dataset, ticket) = self.open_for_commit(table_name).await?;

        // The three steps lancedb's `OptimizeAction::All` performed, in order
        // (`lancedb/src/table/optimize.rs:172-186`). lancedb discarded its
        // `OptimizeStats`; we do not, because everything a caller needs to tell
        // a real compaction from a no-op is in these two return values (#172).
        //
        // An empty compaction plan yields `CompactionMetrics::default()` without
        // a commit, so all-zeros here is a genuine "nothing to merge" rather
        // than a counter that was never wired.
        let metrics = lance::dataset::optimize::compact_files(
            &mut dataset,
            lance::dataset::optimize::CompactionOptions::default(),
            None,
        )
        .await
        .map_err(|e| anyhow!("Failed to compact '{}': {}", table_name, e))?;

        // Crash window: Lance has COMMITTED the rewritten fragments, but the old
        // versions are not yet pruned and `optimize_indices` below has not run,
        // so every index still points at pre-rewrite row addresses.
        //
        // Recovery duty: reads must stay correct — an index-backed predicate and
        // a full scan must agree. Note that nothing re-triggers the index repair
        // on its own: the next `compact_files` finds an empty plan and returns
        // without committing, so if the repair is genuinely required it would
        // never happen. `compact_files` itself is a single opaque upstream call,
        // so this boundary is the finest granularity uni controls.
        fail::fail_point!("compaction::after-compact-files-before-cleanup");

        // Its failure is reported below, once the compaction is on record.
        let removal = self
            .prune_old_versions(table_name, &dataset, version_retention)
            .await;

        let optimized = optimize_each_index(&mut dataset, table_name).await;
        // The rewrite above, and every index brought up to date, are commits of
        // this handle whatever became of the rest: unrecorded, readers would
        // stay on the version before them.
        Self::finish_commit(ticket, None, dataset.version().version)?;
        let complete = optimized.as_ref().is_ok_and(|failed| failed.is_empty());
        if !complete {
            // The commit of an index that failed may have landed all the same.
            // A ticket dropped unfinished says so, and the next commit takes the
            // version it finds as this handle's.
            drop(self.begin_commit(table_name)?);
        }
        let removal = removal?;
        let failed_indexes = optimized?;

        Ok(OptimizeReport {
            fragments_removed: metrics.fragments_removed,
            fragments_added: metrics.fragments_added,
            files_removed: metrics.files_removed,
            files_added: metrics.files_added,
            // Bytes freed by version pruning above, not by the compaction
            // rewrite — Lance reports no before/after size for the rewrite. With
            // the retention window in force this is 0 for any dataset younger
            // than it, which is every test fixture.
            bytes_reclaimed: removal.bytes_removed,
            old_versions_removed: removal.old_versions,
            failed_indexes,
        })
    }

    async fn recover_staging(&self, name: &str) -> Result<()> {
        let staging_name = format!("{}_staging", name);

        if !self.table_exists(&staging_name).await? {
            return Ok(());
        }

        let main_exists = self.table_exists(name).await?;

        if main_exists {
            log::info!("Cleaning up leftover staging table: {}", staging_name);
            self.drop_table(&staging_name).await?;
        } else {
            log::warn!("Recovering table '{}' from staging after crash", name);

            let staging = self.directory.open(&staging_name).await?;
            let schema: Arc<ArrowSchema> = Arc::new(staging.schema().into());

            let stream = staging
                .scan()
                .try_into_stream()
                .await
                .map_err(|e| anyhow!("Failed to query staging: {}", e))?;
            let batches: Vec<RecordBatch> = stream
                .try_collect()
                .await
                .map_err(|e| anyhow!("Failed to collect staging data: {}", e))?;

            if batches.is_empty() {
                self.create_empty_table(name, schema).await?;
            } else {
                self.create_table(name, batches).await?;
            }

            self.drop_table(&staging_name).await?;
            log::info!("Successfully recovered table '{}' from staging", name);
        }

        Ok(())
    }

    // ========================
    // Cache Management
    // ========================

    /// No-op, as before the lancedb removal.
    ///
    /// These only ever cleared the `lancedb::Table` cache, which was never
    /// populated (a cached handle is version-pinned and would drop rows
    /// committed later), so both calls were already no-ops. That is preserved
    /// verbatim rather than quietly extended to `schema_cache`: changing what
    /// an explicit invalidation does is a behavior change, not a port. Worth
    /// revisiting — `schema_cache` is now the only cache, so a caller asking
    /// to invalidate currently gets nothing — but as its own piece of work.
    fn invalidate_cache(&self, _table_name: &str) {}

    /// No-op — see [`Self::invalidate_cache`].
    fn clear_cache(&self) {}

    fn cache_usage(&self) -> Option<BackendCacheUsage> {
        Some(self.directory.cache_usage())
    }

    // ========================
    // Metadata
    // ========================

    fn base_uri(&self) -> &str {
        &self.base_uri
    }

    fn at_table_versions(
        &self,
        versions: &std::collections::BTreeMap<String, u64>,
    ) -> Option<Arc<dyn StorageBackend>> {
        Some(Arc::new(Self {
            directory: self.directory.clone(),
            base_uri: self.base_uri.clone(),
            table_write_locks: DashMap::new(),
            existence_cache: DashMap::new(),
            // Per view: a table's schema at an older version can be narrower.
            schema_cache: DashMap::new(),
            staged_holds: Arc::clone(&self.staged_holds),
            cleanup_holds: Arc::clone(&self.cleanup_holds),
            ref_locks: self.ref_locks.clone(),
            read_versions: Some(Arc::new(
                versions.iter().map(|(t, v)| (t.clone(), *v)).collect(),
            )),
            read_cut: Arc::new(std::sync::OnceLock::new()),
        }))
    }

    fn branching(&self) -> Option<Arc<dyn crate::backend::branching::ForkBranching>> {
        Some(Arc::new(super::lance_branch::LanceBranching::over(
            self.directory.clone(),
            self.ref_locks.clone(),
        )))
    }

    // ========================
    // Capability Checks
    // ========================

    fn supports_vector_search(&self) -> bool {
        true
    }

    fn supports_full_text_search(&self) -> bool {
        true
    }

    fn supports_scalar_index(&self) -> bool {
        true
    }

    // ========================
    // Optional Capabilities
    // ========================

    // async_trait rewrites the signature, so clippy's arg count doesn't trip the
    // `too_many_arguments` lint here — use allow (expect would be unfulfilled).
    #[allow(clippy::too_many_arguments)]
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
        let dataset = self.open_read(table).await?;
        let key = arrow_array::Float32Array::from(query.to_vec());
        let (k, opts) = opts
            .bounded(k, async { Ok(dataset.count_rows(None).await?) })
            .await?;
        let mut scanner = dataset.scan();
        scanner
            .nearest(column, &key, k)
            .map_err(|e| anyhow!("Failed to create vector search on '{}': {}", table, e))?;
        // The metric is passed explicitly rather than left to the index's own:
        // Lance uses it to decide whether an existing index is usable for this
        // query at all (`scanner.rs:3577`), which is what lancedb's
        // `.distance_type(..)` was doing.
        scanner.distance_metric(distance_metric_of(metric));

        if let Some(n) = opts.nprobes {
            scanner.nprobes(n);
        }
        if let Some(r) = opts.refine_factor {
            scanner.refine(r);
        }
        if let Some(ef) = opts.ef {
            scanner.ef(ef);
        }
        if !filter.is_trivially_true() {
            let sql = filter.to_sql()?;
            // lancedb's `only_if` defaulted to prefilter (`query.rs:782`), so
            // prefiltering here is exact parity — and it is also the correct
            // semantic: postfiltering would let excluded rows consume top-k
            // slots and shrink the result below k.
            scanner.prefilter(true);
            scanner
                .filter(&sql)
                .map_err(|e| anyhow!("Vector search filter '{}' on '{}': {}", sql, table, e))?;
        }

        attach_search_stats(&mut scanner, counters, SearchKind::Vector);

        scanner
            .try_into_stream()
            .await
            .map_err(|e| {
                carrying(
                    format!("Vector search execution failed on '{table}': {e}"),
                    e,
                )
            })?
            .try_collect()
            .await
            .map_err(|e| {
                carrying(
                    format!("Failed to collect vector search results from '{table}': {e}"),
                    e,
                )
            })
    }

    #[allow(clippy::too_many_arguments)]
    async fn multivector_search(
        &self,
        table: &str,
        column: &str,
        query: &[Vec<f32>],
        k: usize,
        metric: DistanceMetric,
        filter: FilterExpr,
        opts: VectorQueryOpts,
        counters: Option<Arc<QueryCounters>>,
    ) -> Result<Vec<RecordBatch>> {
        if query.is_empty() {
            return Err(anyhow!("multivector_search on '{}': empty query", table));
        }
        let dataset = self.open_read(table).await?;

        // Late-interaction (MaxSim) query. lancedb expressed this as
        // `vector_search(first)` then `add_query_vector(..)` per remaining
        // token, which it accumulated into a list of query vectors. Lance's
        // `nearest` takes that shape directly: a `ListArray` whose every
        // element is one query vector of the column's dimension — it detects
        // multivector from the array type and validates each entry's length
        // against the column dim (`scanner.rs:1450-1472`).
        let mut builder =
            arrow_array::builder::ListBuilder::new(arrow_array::builder::Float32Builder::new());
        for token in query {
            builder.values().append_slice(token);
            builder.append(true);
        }
        let key = builder.finish();

        let (k, opts) = opts
            .bounded(k, async { Ok(dataset.count_rows(None).await?) })
            .await?;
        let mut scanner = dataset.scan();
        scanner
            .nearest(column, &key, k)
            .map_err(|e| anyhow!("Failed to create multivector search on '{}': {}", table, e))?;
        scanner.distance_metric(distance_metric_of(metric));

        if let Some(n) = opts.nprobes {
            scanner.nprobes(n);
        }
        if let Some(r) = opts.refine_factor {
            scanner.refine(r);
        }
        if let Some(ef) = opts.ef {
            scanner.ef(ef);
        }
        if !filter.is_trivially_true() {
            let sql = filter.to_sql()?;
            // Prefilter, as in `vector_search` — see the note there.
            scanner.prefilter(true);
            scanner.filter(&sql).map_err(|e| {
                anyhow!("Multivector search filter '{}' on '{}': {}", sql, table, e)
            })?;
        }

        attach_search_stats(&mut scanner, counters, SearchKind::Vector);

        scanner
            .try_into_stream()
            .await
            .map_err(|e| {
                carrying(
                    format!("Multivector search execution failed on '{table}': {e}"),
                    e,
                )
            })?
            .try_collect()
            .await
            .map_err(|e| {
                carrying(
                    format!("Failed to collect multivector search results from '{table}': {e}"),
                    e,
                )
            })
    }

    async fn full_text_search_with_unstored(
        &self,
        table: &str,
        column: &str,
        query: &str,
        k: usize,
        filter: FilterExpr,
        unstored: Vec<(u64, String)>,
        analyzer: Option<&TokenizerConfig>,
        counters: Option<Arc<QueryCounters>>,
    ) -> Result<TextSearch> {
        let analyzer = analyzer.cloned();
        let sql = if filter.is_trivially_true() {
            None
        } else {
            Some(filter.to_sql()?)
        };
        let exists = self.table_exists(table).await?;
        let directory = self.directory.clone();
        let versions = self.read_versions.clone();
        let table = table.to_string();
        let column = column.to_string();
        let query = query.to_string();
        // The process-wide runtime, for the reason `full_text_search` gives
        // (#290): opening an inverted index binds its readers to the runtime
        // that first loads it.
        crate::runtime::io_runtime::run_on_io_runtime(async move {
            let dataset = if exists {
                Some(open_for_read(&directory, versions.as_deref(), &table).await?)
            } else {
                None
            };
            super::lance_fts::search_with_unstored(
                dataset.as_ref(),
                &column,
                &query,
                k,
                sql.as_deref(),
                unstored,
                analyzer.as_ref(),
                |scanner| attach_search_stats(scanner, counters, SearchKind::FullText),
            )
            .await
        })
        .await?
    }

    async fn full_text_search(
        &self,
        table: &str,
        column: &str,
        query: &str,
        k: usize,
        filter: FilterExpr,
        counters: Option<Arc<QueryCounters>>,
    ) -> Result<Vec<RecordBatch>> {
        let sql = if filter.is_trivially_true() {
            None
        } else {
            Some(filter.to_sql()?)
        };
        let directory = self.directory.clone();
        let versions = self.read_versions.clone();
        let table = table.to_string();
        let column = column.to_string();
        let query = query.to_string();

        // Run on the process-wide runtime, never the caller's (#290). The
        // inverted index caches its readers in the shared session, bound to an
        // I/O loop spawned on whichever runtime first loads it, and posting
        // lists load lazily through that loop. If a runtime that can die first
        // loads it — a caller's runtime, or a query engine bridge — every later
        // query for an uncached term waits on a loop that no longer exists.
        crate::runtime::io_runtime::run_on_io_runtime(async move {
            let dataset = open_for_read(&directory, versions.as_deref(), &table).await?;
            let mut scanner = dataset.scan();
            super::lance_fts::configure_search(&mut scanner, &column, &query, k, sql.as_deref())
                .map_err(|e| anyhow!("{e} (table '{table}')"))?;
            attach_search_stats(&mut scanner, counters, SearchKind::FullText);

            scanner
                .try_into_stream()
                .await
                .map_err(|e| carrying(format!("FTS search execution failed on '{table}': {e}"), e))?
                .try_collect()
                .await
                .map_err(|e| {
                    carrying(
                        format!("Failed to collect FTS results from '{table}': {e}"),
                        e,
                    )
                })
        })
        .await?
    }

    async fn create_vector_index(
        &self,
        table: &str,
        column: &str,
        name: &str,
        params: VectorIndexParams,
    ) -> Result<()> {
        self.ensure_writable(table)?;
        // Test-only seam (no-op without `failpoints`): the build is refused.
        fail::fail_point!("lance::create-vector-index", |_| Err(anyhow!(
            "vector index build refused (failpoint)"
        )));
        check_vector_column(&params.kind, column)?;
        use lance::index::vector::VectorIndexParams as LanceVectorParams;
        use lance_index::vector::hnsw::builder::HnswBuildParams;
        use lance_index::vector::ivf::IvfBuildParams;
        use lance_index::vector::pq::PQBuildParams;
        use lance_index::vector::sq::builder::SQBuildParams;

        let dt = match params.metric {
            DistanceMetric::L2 => lance_linalg::distance::MetricType::L2,
            DistanceMetric::Cosine => lance_linalg::distance::MetricType::Cosine,
            DistanceMetric::Dot => lance_linalg::distance::MetricType::Dot,
        };

        // The stage params are built explicitly and fed to the `with_*_params`
        // constructors rather than the positional shorthands (`ivf_pq(..)`),
        // because the shorthands demand values lancedb never asked us for
        // (e.g. `max_iterations`). Going through `..Default::default()` keeps
        // whatever lancedb's builders were defaulting to.
        // Both size a heap or a list for each vector inserted, before there are
        // that many to put in it.
        const MIN_NEIGHBORS: usize = 1024;
        let most = match params.kind {
            VectorIndexKind::HnswFlat { .. }
            | VectorIndexKind::HnswSq { .. }
            | VectorIndexKind::HnswPq { .. } => {
                let rows = self.open_read(table).await?.count_rows(None).await?;
                rows.max(MIN_NEIGHBORS)
            }
            _ => MIN_NEIGHBORS,
        };
        let hnsw = |m: u32, ef_construction: u32| HnswBuildParams {
            m: (m as usize).min(most),
            ef_construction: (ef_construction as usize).min(most),
            ..Default::default()
        };

        let lance_params = match params.kind {
            // Flat is a single-partition IVF, matching the prior mapping.
            VectorIndexKind::Flat => {
                LanceVectorParams::with_ivf_flat_params(dt, IvfBuildParams::new(1))
            }
            VectorIndexKind::IvfFlat { num_partitions } => LanceVectorParams::with_ivf_flat_params(
                dt,
                IvfBuildParams::new(num_partitions as usize),
            ),
            VectorIndexKind::IvfPq {
                num_partitions,
                num_sub_vectors,
                num_bits,
            } => LanceVectorParams::with_ivf_pq_params(
                dt,
                IvfBuildParams::new(num_partitions as usize),
                PQBuildParams {
                    num_sub_vectors: num_sub_vectors as usize,
                    num_bits: usize::from(num_bits),
                    ..Default::default()
                },
            ),
            VectorIndexKind::IvfSq { num_partitions } => LanceVectorParams::with_ivf_sq_params(
                dt,
                IvfBuildParams::new(num_partitions as usize),
                SQBuildParams::default(),
            ),
            VectorIndexKind::IvfRq {
                num_partitions,
                num_bits,
            } => LanceVectorParams::ivf_rq(
                num_partitions as usize,
                // `None` means "whatever the backend defaults to"; RaBitQ's
                // canonical default is 8 bits, which is also what lancedb's
                // `IvfRqIndexBuilder::default()` left in place.
                num_bits.unwrap_or(8),
                dt,
            ),
            VectorIndexKind::HnswFlat {
                m,
                ef_construction,
                num_partitions,
            } => LanceVectorParams::ivf_hnsw(
                dt,
                IvfBuildParams::new(num_partitions as usize),
                hnsw(m, ef_construction),
            ),
            VectorIndexKind::HnswSq {
                m,
                ef_construction,
                num_partitions,
            } => LanceVectorParams::with_ivf_hnsw_sq_params(
                dt,
                IvfBuildParams::new(num_partitions as usize),
                hnsw(m, ef_construction),
                SQBuildParams::default(),
            ),
            VectorIndexKind::HnswPq {
                m,
                ef_construction,
                num_sub_vectors,
                num_partitions,
            } => LanceVectorParams::with_ivf_hnsw_pq_params(
                dt,
                IvfBuildParams::new(num_partitions as usize),
                hnsw(m, ef_construction),
                PQBuildParams {
                    num_sub_vectors: num_sub_vectors as usize,
                    // 8 bits matches the prior `PQBuildParams::new(_, 8)` default.
                    num_bits: 8,
                    ..Default::default()
                },
            ),
        };

        let (mut dataset, ticket) = self.open_for_commit(table).await?;
        build_vector_index(&mut dataset, column, name, &lance_params)
            .await
            .map_err(|e| {
                anyhow!("Failed to create vector index '{name}' on '{table}.{column}': {e}")
            })?;
        Self::finish_commit(ticket, None, dataset.version().version)
    }

    async fn create_scalar_index(
        &self,
        table: &str,
        columns: &[&str],
        index_type: ScalarIndexType,
        name: Option<&str>,
    ) -> Result<()> {
        self.ensure_writable(table)?;
        // Lance discriminates the three scalar flavors by `BuiltinIndexType`
        // inside `ScalarIndexParams`, where lancedb used three distinct
        // `Index::*` variants.
        let builtin = match index_type {
            ScalarIndexType::BTree => lance_index::scalar::BuiltinIndexType::BTree,
            ScalarIndexType::Bitmap => lance_index::scalar::BuiltinIndexType::Bitmap,
            ScalarIndexType::LabelList => lance_index::scalar::BuiltinIndexType::LabelList,
        };
        let params = lance_index::scalar::ScalarIndexParams::for_builtin(builtin);

        let (mut dataset, ticket) = self.open_for_commit(table).await?;
        let built = lance::index::DatasetIndexExt::create_index(
            &mut dataset,
            columns,
            lance_index::IndexType::Scalar,
            name.map(str::to_string),
            &params,
            true,
        )
        .await
        // `create_index` hands back the new IndexMetadata; the trait returns unit.
        .map(|_| ())
        .map_err(|e| {
            anyhow!(
                "Failed to create {:?} index on '{}.{:?}': {}",
                index_type,
                table,
                columns,
                e
            )
        });
        built?;
        Self::finish_commit(ticket, None, dataset.version().version)
    }

    async fn create_fts_index(
        &self,
        table: &str,
        columns: &[&str],
        name: Option<&str>,
        tokenizer: &TokenizerConfig,
        with_positions: bool,
    ) -> Result<()> {
        self.ensure_writable(table)?;
        // Translate the requested analyzer pipeline into Lance params. A
        // config error (bad ngram bounds) is surfaced here before we touch the
        // table.
        //
        // `to_inverted_params` already returns `InvertedIndexParams`, which is
        // a `lance_index` type — lancedb only wrapped it in `Index::FTS`, so
        // this is the same params object reaching the same builder.
        let params =
            super::fts_analyzer::to_inverted_params(tokenizer, with_positions).map_err(|e| {
                anyhow!(
                    "invalid FTS tokenizer config for '{}.{:?}': {}",
                    table,
                    columns,
                    e
                )
            })?;

        let (mut dataset, ticket) = self.open_for_commit(table).await?;
        let built = lance::index::DatasetIndexExt::create_index(
            &mut dataset,
            columns,
            lance_index::IndexType::Inverted,
            name.map(str::to_string),
            &params,
            true,
        )
        .await
        // `create_index` hands back the new IndexMetadata; the trait returns unit.
        .map(|_| ())
        .map_err(|e| {
            // Custom tokenizers (`lindera/*`, `jieba/*`) need dictionary files
            // under `LANCE_LANGUAGE_MODEL_HOME`; make that failure legible.
            if matches!(tokenizer, TokenizerConfig::Custom { .. })
                || matches!(
                    tokenizer,
                    TokenizerConfig::Analyzer(a)
                        if matches!(&a.base, uni_common::core::schema::BaseTokenizer::Custom(_))
                )
            {
                anyhow!(
                    "Failed to create FTS index on '{}.{:?}' with custom tokenizer {:?}: {}. \
                     CJK/custom tokenizers require dictionary files under the directory named by \
                     the LANCE_LANGUAGE_MODEL_HOME environment variable (uni does not ship them).",
                    table,
                    columns,
                    tokenizer,
                    e
                )
            } else {
                anyhow!(
                    "Failed to create FTS index on '{}.{:?}': {}",
                    table,
                    columns,
                    e
                )
            }
        });
        built?;
        Self::finish_commit(ticket, None, dataset.version().version)
    }

    async fn drop_index(&self, table: &str, index_name: &str) -> Result<()> {
        self.ensure_writable(table)?;
        let (mut dataset, ticket) = self.open_for_commit(table).await?;
        lance::index::DatasetIndexExt::drop_index(&mut dataset, index_name)
            .await
            .map_err(|e| {
                anyhow!(
                    "Failed to drop index '{}' on '{}': {}",
                    index_name,
                    table,
                    e
                )
            })?;
        Self::finish_commit(ticket, None, dataset.version().version)
    }

    async fn list_indexes(&self, table: &str) -> Result<Vec<IndexInfo>> {
        let dataset = self.open_read(table).await?;
        let indices = lance::index::DatasetIndexExt::load_indices(&dataset)
            .await
            .map_err(|e| anyhow!("Failed to list indexes on '{}': {}", table, e))?;

        // `columns` is what callers actually use — all four production consumers
        // of this method filter on `idx.columns.contains(..)` and none reads
        // `index_type`. Lance's `IndexMetadata` carries field *ids* rather than
        // names, so resolve them through the dataset schema.
        let schema = dataset.schema();
        Ok(indices
            .iter()
            .map(|idx| IndexInfo {
                name: idx.name.clone(),
                columns: idx
                    .fields
                    .iter()
                    .filter_map(|fid| schema.field_by_id(*fid).map(|f| f.name.clone()))
                    .collect(),
                // Lance's `IndexMetadata` carries no index-type discriminant
                // (the type lives in the opaque `index_details` protobuf), so
                // this is reported as unknown rather than fabricated. Safe
                // because no consumer reads it — verified across all four
                // production callers of `list_indexes`, which filter on
                // `columns` alone. Populate it properly if that ever changes.
                index_type: String::from("unknown"),
                // An unrecorded bitmap says nothing about what is covered.
                covers_rows: idx
                    .fragment_bitmap
                    .as_ref()
                    .is_none_or(|fragments| !fragments.is_empty()),
            })
            .collect())
    }
}

/// Refuses to index a column that has the name of one Lance adds itself.
///
/// Lance takes a batch with a column of the quantizer's name for one it has
/// encoded already, and one with a partition column for one it has assigned.
/// Building a flat index on a property called `flat` ended in a panic.
///
/// # Errors
///
/// `column` has such a name for an index of `kind`.
pub(crate) fn check_vector_column(kind: &VectorIndexKind, column: &str) -> Result<()> {
    use lance_index::vector::bq::storage::RABIT_CODE_COLUMN;
    use lance_index::vector::flat::storage::FLAT_COLUMN;
    use lance_index::vector::{
        CENTROID_DIST_COLUMN, PART_ID_COLUMN, PQ_CODE_COLUMN, SQ_CODE_COLUMN,
    };

    let codes = match kind {
        VectorIndexKind::Flat
        | VectorIndexKind::IvfFlat { .. }
        | VectorIndexKind::HnswFlat { .. } => FLAT_COLUMN,
        VectorIndexKind::IvfPq { .. } | VectorIndexKind::HnswPq { .. } => PQ_CODE_COLUMN,
        VectorIndexKind::IvfSq { .. } | VectorIndexKind::HnswSq { .. } => SQ_CODE_COLUMN,
        VectorIndexKind::IvfRq { .. } => RABIT_CODE_COLUMN,
    };
    if [codes, PART_ID_COLUMN, CENTROID_DIST_COLUMN].contains(&column) {
        return Err(anyhow!(
            "a property named '{column}' cannot have a vector index of this type, which uses \
             the name itself; rename the property or use another type, for example ivf_sq"
        ));
    }
    Ok(())
}

/// Builds the vector index `name` over `column`, replacing one of the name.
///
/// Over a column that holds no vector it records the definition alone, which
/// covers no rows. Lance does so by itself only for an index with a PQ
/// quantizer; for any other type it fails to train on nothing.
///
/// # Errors
///
/// The column could not be read, or Lance refuses the build.
pub(super) async fn build_vector_index(
    dataset: &mut lance::Dataset,
    column: &str,
    name: &str,
    params: &lance::index::vector::VectorIndexParams,
) -> Result<()> {
    use lance::index::DatasetIndexExt;

    let train = has_vectors(dataset, column).await?;
    dataset
        .create_index_builder(&[column], lance_index::IndexType::Vector, params)
        .name(name.to_string())
        .replace(true)
        .train(train)
        .await?;
    Ok(())
}

/// Whether any row of `column`, of vectors or of lists of vectors, holds one.
///
/// Reads until the first.
async fn has_vectors(dataset: &lance::Dataset, column: &str) -> Result<bool> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;

    /// Rows read at a time.
    const BATCH: usize = 1024;

    let mut scanner = dataset.scan();
    scanner.project(&[column])?.batch_size(BATCH);
    let mut batches = scanner.try_into_stream().await?;
    while let Some(batch) = batches.try_next().await? {
        let values = batch.column(0);
        let found = match values.as_list_opt::<i32>() {
            Some(lists) => lists.iter().flatten().any(|list| !list.is_empty()),
            None => values.null_count() < values.len(),
        };
        if found {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `index` is a vector index that covers no rows, over a column that
/// holds no vector to train it on.
async fn has_nothing_to_train_on(
    dataset: &lance::Dataset,
    index: &lance::table::format::IndexMetadata,
) -> Result<bool> {
    use arrow_schema::DataType;

    let covers_none = index
        .fragment_bitmap
        .as_ref()
        .is_some_and(|fragments| fragments.is_empty());
    let Some(field) = index
        .fields
        .first()
        .and_then(|id| dataset.schema().field_by_id(*id))
    else {
        return Ok(false);
    };
    let of_vectors = match field.data_type() {
        DataType::FixedSizeList(..) => true,
        DataType::List(item) => matches!(item.data_type(), DataType::FixedSizeList(..)),
        _ => false,
    };
    Ok(covers_none && of_vectors && !has_vectors(dataset, &field.name).await?)
}

/// Brings each index of `dataset` up to date with its rows, one at a time.
/// Returns the names of those that could not be.
///
/// A vector index over a column without vectors is up to date as it is
/// ([`build_vector_index`]); Lance would fail to train it.
///
/// One at a time, because Lance commits nothing of a call in which any index
/// fails: one index that can never be brought up to date kept every other one of
/// the table from being so.
///
/// # Errors
/// The table's indexes could not be listed, or a column not be read.
async fn optimize_each_index(
    dataset: &mut lance::Dataset,
    table_name: &str,
) -> Result<Vec<String>> {
    let indices = lance::index::DatasetIndexExt::load_indices(&*dataset)
        .await
        .map_err(|e| anyhow!("Failed to list indexes on '{}': {}", table_name, e))?;
    // An index has one entry for each of its segments. Lance keeps its own
    // indexes up to date, and refuses a covering one that is named.
    let mut names = std::collections::BTreeSet::new();
    for idx in indices.iter() {
        if !lance_index::is_system_index(idx)
            && idx.covering_fields.is_empty()
            && !has_nothing_to_train_on(dataset, idx).await?
        {
            names.insert(idx.name.clone());
        }
    }
    drop(indices);

    let mut failed = Vec::new();
    for name in names {
        let mut options = lance_index::optimize::OptimizeOptions::default();
        options.index_names = Some(vec![name.clone()]);
        if let Err(e) = lance::index::DatasetIndexExt::optimize_indices(dataset, &options).await {
            tracing::warn!(
                table = %table_name,
                index = %name,
                error = %e,
                "could not bring the index up to date; searches scan the rows it lacks"
            );
            failed.push(name);
        }
    }
    Ok(failed)
}

/// Attaches Lance's execution-stats callback so a scan reports what its plan
/// actually did with indexes.
///
/// Lance harvests these counts by walking the DataFusion `MetricsSet` of the
/// plan it executed, so they are execution truth rather than a reading of what
/// we asked for. It must be set before `try_into_stream()`, which clones the
/// callback into the plan options; setting it afterwards is a silent no-op.
///
/// Deliberately used on the plain scan paths only. `indices_loaded` is summed
/// from one shared `IndexMetrics` across scalar, vector and FTS index nodes
/// alike, so it cannot say *which kind* was consulted. The distinction comes
/// from the call site: a scanner that never calls `nearest()` or
/// `full_text_search()` can only produce scalar-index nodes. Attaching this to
/// the vector or FTS search paths would destroy that, and nothing would fail.
/// Lance's metric name for "an index partition was probed".
///
/// The only signal that separates a real ANN or FTS index search from a
/// brute-force scan. Lance documents `all_counts` as "subject to change ...
/// should only be used for debugging purposes", so this is an unpinned
/// dependency on a *name*: if a Lance upgrade renames it, the counter reads zero
/// everywhere. That is why it lives in one place and why the tests that depend
/// on it say so in their failure messages.
const PARTITIONS_SEARCHED: &str = "partitions_searched";

/// Attaches the execution-stats callback to a vector or full-text search.
///
/// Deliberately **not** [`attach_scan_stats`], and the difference is the whole
/// point. That predicate ORs `indices_loaded`, `parts_loaded` and
/// `index_comparisons`, which is sound for a plain scan because a scanner that
/// never calls `nearest()` can only produce scalar-index nodes. Here it is
/// unsound: `vector_search` sets `prefilter(true)` with a SQL filter, so a
/// *scalar* index serving the prefilter lights all three terms while the KNN
/// itself runs brute force.
///
/// Measured, on a 5000-row table with no vector index and a filter on a
/// Hash-indexed column: `indices_loaded=1, index_comparisons=4096`, and no
/// `partitions_searched` at all. The OR would have called that an index search.
///
/// `partitions_searched` cannot be produced that way. Only `AnnIndexMetrics`
/// and `FtsIndexMetrics` register it, and Lance's brute-force
/// `KNNVectorDistanceExec` builds no index metric of any kind.
///
/// Two encodings of "no index" both occur and both must read as zero: the key
/// is *absent* for a vector search with no index, and *present and zero* for an
/// FTS search with none.
///
/// Note this counts IVF partitions probed, not graph traversal — Lance always
/// wraps HNSW as an IVF sub-index, and a `Flat` index is a single partition, so
/// it reads 1. It answers "was a vector index searched", never "how hard".
fn attach_search_stats(
    scanner: &mut lance::dataset::scanner::Scanner,
    counters: Option<Arc<QueryCounters>>,
    kind: SearchKind,
) {
    let Some(counters) = counters else {
        return;
    };
    scanner.scan_stats_callback(Arc::new(
        move |s: &lance::dataset::scanner::ExecutionSummaryCounts| {
            let consulted = s.all_counts.get(PARTITIONS_SEARCHED).copied().unwrap_or(0) > 0;
            counters.add_search(kind, consulted);
        },
    ));
}

fn attach_scan_stats(scanner: &mut lance::dataset::scanner::Scanner, request: &ScanRequest) {
    let Some(counters) = request.counters.clone() else {
        return;
    };
    scanner.scan_stats_callback(Arc::new(
        move |s: &lance::dataset::scanner::ExecutionSummaryCounts| {
            // Three terms, and the third is load-bearing rather than belt-and-braces.
            //
            // `indices_loaded` and `parts_loaded` are cache-MISS counters: Lance's
            // `MetricsCollector` documents that `record_index_loads` "should not be
            // called if the index is already in memory" and `record_parts_loaded`
            // likewise for a cached shard. They fire today only because a fresh
            // `Dataset` is opened per scan, so the cache is always cold. Add a
            // dataset or index cache and both go to zero on a warm hit while the
            // index is still very much being used.
            //
            // `index_comparisons` is recorded on the SEARCH path — "a B-tree index
            // may make comparisons while searching for a value" — so it is
            // indifferent to caching. It is what keeps this predicate true after
            // such a change. Do not simplify this to `indices_loaded > 0`.
            let consulted = s.indices_loaded > 0 || s.parts_loaded > 0 || s.index_comparisons > 0;
            // `iops` is the compaction witness: it falls with fragment count
            // (~5 per fragment on a full scan), measured by
            // `probe_compaction_moves_lance_io_counts` below.
            counters.add_lance_scan(consulted, s.index_comparisons, s.iops);
        },
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, UInt64Array};
    use arrow_schema::{DataType, Field};
    use tempfile::TempDir;

    /// `table_exists` looks at the one table it is asked about. It used to list
    /// every table in the store and check each one's versions in turn, a round
    /// trip per table on an object store (#355), and so also failed on a
    /// sibling it could not read.
    #[tokio::test]
    async fn table_exists_reads_only_the_table_asked_about() {
        let tmp = TempDir::new().unwrap();
        let uri = tmp.path().to_str().unwrap().to_string();
        let backend = LanceDbBackend::connect(&uri, None).await.unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "v",
            DataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1i64]))]).unwrap();
        backend.create_table("present", vec![batch]).await.unwrap();
        // A sibling whose `_versions` cannot be listed.
        let broken = tmp.path().join("broken.lance/_versions");
        std::fs::create_dir_all(&broken).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o000)).unwrap();
        }
        // Data with no manifest is not a table (#72).
        std::fs::create_dir_all(tmp.path().join("uncommitted.lance/data")).unwrap();

        let fresh = LanceDbBackend::connect(&uri, None).await.unwrap();
        assert!(fresh.table_exists("present").await.unwrap());
        assert!(!fresh.table_exists("missing").await.unwrap());
        assert!(!fresh.table_exists("uncommitted").await.unwrap());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&broken, std::fs::Permissions::from_mode(0o755)).unwrap();
        }
    }

    /// Pins Lance's cancelled-runtime defect: the scan errors, panics on a
    /// cancelled SpawnedTask, or hangs during cancellation/read-back. Probe
    /// each mode in a child so the latter cannot hang this test process.
    ///
    /// Uni keeps bulk event read-back on its IO runtime (`uni_bulk::ScanFeed`).
    /// Successful read-back here means the upstream behavior changed.
    #[test]
    fn lance_scan_polled_after_its_runtime_is_dropped_fails_in_lance() {
        const CHILD_MODE: &str = "UNI_LANCE_RUNTIME_DROP_CHILD_MODE";
        const CHILD_DATASET: &str = "UNI_LANCE_RUNTIME_DROP_CHILD_DATASET";
        if let Ok(mode) = std::env::var(CHILD_MODE) {
            assert!(["first-batch", "single-poll"].contains(&mode.as_str()));
            reproduce_cancelled_lance_scan(&mode, &std::env::var(CHILD_DATASET).unwrap());
            return;
        }

        let tmp = TempDir::new().unwrap();
        let test_name = std::thread::current().name().unwrap().to_owned();
        for mode in ["first-batch", "single-poll"] {
            let path = tmp.path().join(mode);
            let log = std::fs::File::create(&path).unwrap();
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", &test_name, "--nocapture"])
                .env(CHILD_MODE, mode)
                .env(CHILD_DATASET, tmp.path().join(format!("{mode}.lance")))
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .unwrap();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let status = loop {
                if let Some(status) = child.try_wait().unwrap() {
                    break Some(status);
                }
                if std::time::Instant::now() >= deadline {
                    child.kill().unwrap();
                    child.wait().unwrap();
                    break None;
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            };
            let output = std::fs::read_to_string(path).unwrap();
            if let Some(status) = status {
                assert!(
                    status.success() && output.contains("test result: ok. 1 passed;"),
                    "[{mode}] unexpected probe failure: {output}"
                );
                eprintln!("[{mode}] reproduced Lance's cancelled-task failure");
            } else {
                // Only a hang after the cancellation boundary witnesses this
                // defect. Fixture setup or an initial read timing out is a failure.
                assert!(
                    output.contains("LANCE_RUNTIME_DROP_CANCELLATION_STARTED"),
                    "[{mode}] probe stalled before runtime cancellation: {output}"
                );
                eprintln!("[{mode}] reproduced a stall after Lance runtime cancellation");
            }
        }
    }

    fn reproduce_cancelled_lance_scan(mode: &str, uri: &str) {
        use futures::StreamExt;
        let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
            "v",
            DataType::Int64,
            false,
        )]));
        let rt_write = tokio::runtime::Runtime::new().unwrap();
        rt_write.block_on(async {
            let batches: Vec<_> = (0..64i64)
                .map(|i| {
                    Ok(RecordBatch::try_new(
                        schema.clone(),
                        vec![Arc::new(Int64Array::from(vec![i]))],
                    )
                    .unwrap())
                })
                .collect();
            let params = lance::dataset::WriteParams {
                max_rows_per_file: 1,
                max_rows_per_group: 1,
                ..Default::default()
            };
            lance::Dataset::write(
                arrow_array::RecordBatchIterator::new(batches, schema.clone()),
                uri,
                Some(params),
            )
            .await
            .unwrap();
        });
        let ds = rt_write.block_on(lance::Dataset::open(uri)).unwrap();
        assert_eq!(
            ds.get_fragments().len(),
            64,
            "premise: one fragment per row"
        );

        {
            let rt1 = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let mut stream = rt1.block_on(async { ds.scan().try_into_stream().await.unwrap() });
            rt1.block_on(async {
                if mode == "first-batch" {
                    stream.next().await.unwrap().unwrap();
                } else {
                    let _ = futures::poll!(stream.next());
                }
            });
            eprintln!("LANCE_RUNTIME_DROP_CANCELLATION_STARTED");
            drop(rt1);
            let rt2 = tokio::runtime::Runtime::new().unwrap();
            let outcome = rt2.block_on(async move {
                tokio::spawn(async move {
                    let mut rows = 0usize;
                    while let Some(batch) = stream.next().await {
                        match batch {
                            Ok(b) => rows += b.num_rows(),
                            Err(e) => return Err(e.to_string()),
                        }
                    }
                    Ok(rows)
                })
                .await
            });
            match outcome {
                // Lance 13 propagates cancellation from the decoder as an
                // error on some read paths. The scan still cannot resume.
                Ok(Err(message)) => assert!(
                    message.contains("task") && message.contains("was cancelled"),
                    "[{mode}] expected a cancelled read, got: {message}"
                ),
                Err(error) => {
                    let panic = error.into_panic();
                    let message = panic
                        .downcast_ref::<String>()
                        .map(String::as_str)
                        .or_else(|| panic.downcast_ref::<&str>().copied())
                        .unwrap_or_default();
                    assert!(
                        message.contains("JoinError::Cancelled"),
                        "[{mode}] expected Lance's unwrap of a cancelled read, got: {message}"
                    );
                }
                Ok(Ok(rows)) => panic!("[{mode}] scan resumed successfully ({rows} rows)"),
            }
        }
    }

    async fn create_test_backend() -> (TempDir, LanceDbBackend) {
        let temp_dir = TempDir::new().unwrap();
        let uri = temp_dir.path().to_str().unwrap();
        let backend = LanceDbBackend::connect(uri, None).await.unwrap();
        (temp_dir, backend)
    }

    fn test_schema() -> Arc<ArrowSchema> {
        Arc::new(ArrowSchema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("value", DataType::Int64, false),
        ]))
    }

    fn test_batch(ids: Vec<u64>, values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_new(
            test_schema(),
            vec![
                Arc::new(UInt64Array::from(ids)),
                Arc::new(Int64Array::from(values)),
            ],
        )
        .unwrap()
    }

    /// Staged rows are invisible until published, survive a write committed in
    /// between (publish re-bases onto the current version), and leave no rows
    /// and no files behind when discarded.
    #[tokio::test]
    async fn staged_append_is_invisible_until_published() {
        use std::path::Path;

        fn data_files(root: &Path) -> usize {
            std::fs::read_dir(root.join("t.lance").join("data"))
                .map(|d| d.count())
                .unwrap_or(0)
        }

        let (dir, backend) = create_test_backend().await;
        backend
            .create_table("t", vec![test_batch(vec![1], vec![1])])
            .await
            .unwrap();

        let staged = backend
            .stage_append("t", vec![test_batch(vec![2, 3], vec![2, 3])])
            .await
            .unwrap();
        assert!(staged.is_pending());
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 1);

        // A write committed after staging must survive the publish.
        backend
            .write("t", vec![test_batch(vec![4], vec![4])], WriteMode::Append)
            .await
            .unwrap();
        backend.publish_staged("t", vec![staged]).await.unwrap();
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 4);

        let files_before = data_files(dir.path());
        let discarded = backend
            .stage_append("t", vec![test_batch(vec![5], vec![5])])
            .await
            .unwrap();
        assert_eq!(data_files(dir.path()), files_before + 1);
        backend.discard_staged("t", vec![discarded]).await.unwrap();
        assert_eq!(data_files(dir.path()), files_before);
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 4);
    }

    /// A recorded staged append is published exactly once: a repeat finds the
    /// earlier publish, still after compaction rewrote its fragments and
    /// version cleanup pruned every version that referenced its files; and a
    /// record whose storage is only partly present is refused, not guessed.
    /// The record of a staged append is Lance's serde form of its fragments,
    /// kept in a bulk-load marker on disk until the load is published. A
    /// marker written by one Lance version is published by the next, so the
    /// form is a compatibility contract: this pins the fields of a record as
    /// Lance 13 and 14 both write it, and that such a record still publishes.
    #[tokio::test]
    async fn staged_record_keeps_its_stored_form() {
        use crate::backend::traits::RecordedPublish;

        let (_dir, backend) = create_test_backend().await;
        backend
            .create_table("t", vec![test_batch(vec![1], vec![1])])
            .await
            .unwrap();
        let before = backend.get_table_version("t").await.unwrap();
        let staged = backend
            .stage_append("t", vec![test_batch(vec![2, 3], vec![2, 3])])
            .await
            .unwrap();
        let record = backend
            .staged_record("t", std::slice::from_ref(&staged))
            .unwrap()
            .expect("pending rows have a record");
        drop(staged);

        let keys = |value: &serde_json::Value| -> Vec<String> {
            let mut keys: Vec<String> = value
                .as_object()
                .expect("an object")
                .keys()
                .cloned()
                .collect();
            keys.sort();
            keys
        };
        let fragment = &record.as_array().expect("a list of fragments")[0];
        assert_eq!(
            keys(fragment),
            ["files", "id", "physical_rows"],
            "{fragment}"
        );
        assert_eq!(
            keys(&fragment["files"][0]),
            [
                "base_id",
                "column_indices",
                "fields",
                "file_major_version",
                "file_minor_version",
                "file_size_bytes",
                "path"
            ],
            "{fragment}"
        );

        // The record as stored, with nothing but its JSON, still publishes.
        let stored: serde_json::Value =
            serde_json::from_str(&serde_json::to_string(&record).unwrap()).unwrap();
        assert_eq!(
            backend
                .publish_staged_record("t", &stored, before)
                .await
                .unwrap(),
            RecordedPublish::Published
        );
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn staged_record_publishes_exactly_once() {
        use crate::backend::traits::RecordedPublish;

        let (dir, backend) = create_test_backend().await;
        backend
            .create_table("t", vec![test_batch(vec![1], vec![1])])
            .await
            .unwrap();
        let before = backend.get_table_version("t").await.unwrap();

        let staged = backend
            .stage_append("t", vec![test_batch(vec![2, 3], vec![2, 3])])
            .await
            .unwrap();
        let record = backend
            .staged_record("t", std::slice::from_ref(&staged))
            .unwrap()
            .expect("pending rows have a record");
        drop(staged);

        // Another writer's commit lands first; the first attempt still publishes.
        backend
            .write("t", vec![test_batch(vec![4], vec![4])], WriteMode::Append)
            .await
            .unwrap();
        assert_eq!(
            backend
                .publish_staged_record("t", &record, before)
                .await
                .unwrap(),
            RecordedPublish::Published
        );
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 4);
        backend
            .write("t", vec![test_batch(vec![5], vec![5])], WriteMode::Append)
            .await
            .unwrap();
        assert_eq!(
            backend
                .publish_staged_record("t", &record, before)
                .await
                .unwrap(),
            RecordedPublish::AlreadyPublished,
            "a repeat must find the earlier publish"
        );
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 5);

        // Compaction rewrites the published fragments and cleanup prunes every
        // version that named their files, deleting the files.
        let report = backend
            .optimize_table("t", std::time::Duration::ZERO)
            .await
            .unwrap();
        assert!(
            report.fragments_removed > 0,
            "premise: compaction must rewrite the fragments, got {report:?}"
        );
        assert_eq!(
            backend
                .publish_staged_record("t", &record, before)
                .await
                .unwrap(),
            RecordedPublish::AlreadyPublished,
            "a publish whose versions and files were pruned must not be repeated"
        );
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 5);

        // Two staged fragments, one of whose files is lost: refuse.
        let first = backend
            .stage_append("t", vec![test_batch(vec![6], vec![6])])
            .await
            .unwrap();
        let second = backend
            .stage_append("t", vec![test_batch(vec![7], vec![7])])
            .await
            .unwrap();
        let staged = [first, second];
        let record = backend.staged_record("t", &staged).unwrap().unwrap();
        let fragments: Vec<lance::table::format::Fragment> =
            serde_json::from_value(record.clone()).unwrap();
        assert_eq!(fragments.len(), 2);
        std::fs::remove_file(
            dir.path()
                .join("t.lance")
                .join("data")
                .join(&fragments[0].files[0].path),
        )
        .unwrap();
        let after = backend.get_table_version("t").await.unwrap();
        let refused = backend.publish_staged_record("t", &record, after).await;
        assert!(
            refused.is_err(),
            "a partly missing record must be refused, got {refused:?}"
        );
        assert_eq!(backend.count_rows("t", None).await.unwrap(), 5);
    }

    /// Staged files older than Lance's 7-day grace period survive version
    /// cleanup while a hold is on their table -- dropped or kept until exit --
    /// and are reclaimed once the last hold is released.
    #[tokio::test]
    async fn held_staged_files_survive_cleanup() {
        let (dir, backend) = create_test_backend().await;
        backend
            .create_table("t", vec![test_batch(vec![1], vec![1])])
            .await
            .unwrap();
        let staged = backend
            .stage_append("t", vec![test_batch(vec![2], vec![2])])
            .await
            .unwrap();
        let record = backend
            .staged_record("t", std::slice::from_ref(&staged))
            .unwrap()
            .unwrap();
        let fragments: Vec<lance::table::format::Fragment> =
            serde_json::from_value(record).unwrap();
        let file = dir
            .path()
            .join("t.lance")
            .join("data")
            .join(&fragments[0].files[0].path);
        let aged = std::time::SystemTime::now() - std::time::Duration::from_secs(8 * 24 * 3600);
        std::fs::File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(aged)
            .unwrap();

        let first = backend.hold_staged_files("t");
        let second = backend.hold_staged_files("t");
        backend
            .optimize_table("t", std::time::Duration::ZERO)
            .await
            .unwrap();
        assert!(file.exists(), "held: cleanup must keep the staged file");

        drop(first);
        second.keep_until_exit();
        backend
            .optimize_table("t", std::time::Duration::ZERO)
            .await
            .unwrap();
        assert!(
            file.exists(),
            "kept until exit: cleanup must keep the staged file"
        );

        // A table no hold names is cleaned as before: the premise that an aged
        // unreferenced file is otherwise deleted.
        backend
            .create_table("u", vec![test_batch(vec![1], vec![1])])
            .await
            .unwrap();
        let staged_u = backend
            .stage_append("u", vec![test_batch(vec![2], vec![2])])
            .await
            .unwrap();
        let record_u = backend
            .staged_record("u", std::slice::from_ref(&staged_u))
            .unwrap()
            .unwrap();
        let fragments_u: Vec<lance::table::format::Fragment> =
            serde_json::from_value(record_u).unwrap();
        let file_u = dir
            .path()
            .join("u.lance")
            .join("data")
            .join(&fragments_u[0].files[0].path);
        std::fs::File::options()
            .write(true)
            .open(&file_u)
            .unwrap()
            .set_modified(aged)
            .unwrap();
        let hold_u = backend.hold_staged_files("u");
        drop(hold_u);
        backend
            .optimize_table("u", std::time::Duration::ZERO)
            .await
            .unwrap();
        assert!(
            !file_u.exists(),
            "released: cleanup must delete an aged unreferenced file"
        );
        drop((staged, staged_u));
    }

    /// One index that can never be brought up to date keeps none of the table's
    /// others from being so, whichever is taken first, and is named in the
    /// report. Lance commits nothing of a call in which any index fails.
    #[tokio::test]
    async fn optimize_goes_on_past_an_index_that_fails() {
        fn rows(ids: std::ops::Range<u64>) -> RecordBatch {
            let values: Vec<f32> = ids
                .clone()
                .flat_map(|id| (0..4).map(move |part| ((id * 7 + part) % 31) as f32))
                .collect();
            let item = Arc::new(Field::new("item", DataType::Float32, true));
            let vectors = arrow_array::FixedSizeListArray::new(
                item.clone(),
                4,
                Arc::new(arrow_array::Float32Array::from(values)),
                None,
            );
            let schema = Arc::new(arrow_schema::Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new("v", DataType::FixedSizeList(item, 4), false),
            ]));
            let ids = Arc::new(UInt64Array::from_iter_values(ids));
            RecordBatch::try_new(schema, vec![ids, Arc::new(vectors)]).unwrap()
        }

        let (_dir, backend) = create_test_backend().await;
        backend.create_table("t", vec![rows(0..100)]).await.unwrap();
        for name in ["aaa", "zzz"] {
            backend
                .create_scalar_index("t", &["id"], ScalarIndexType::BTree, Some(name))
                .await
                .unwrap();
        }
        // Accepted over too few rows to train on, and refused by every later
        // training: no vector has 0 parts.
        let params = VectorIndexParams {
            metric: DistanceMetric::Cosine,
            kind: VectorIndexKind::IvfPq {
                num_partitions: 1,
                num_sub_vectors: 0,
                num_bits: 8,
            },
        };
        backend
            .create_vector_index("t", "v", "bad", params)
            .await
            .unwrap();
        backend
            .write("t", vec![rows(100..500)], WriteMode::Append)
            .await
            .unwrap();

        let report = backend
            .optimize_table("t", std::time::Duration::from_secs(3600))
            .await
            .unwrap();
        assert_eq!(report.failed_indexes, ["bad"]);

        let dataset = backend.directory.open("t").await.unwrap();
        let indexes = lance::index::DatasetIndexExt::load_indices(&dataset)
            .await
            .unwrap();
        for name in ["aaa", "zzz"] {
            let covered: std::collections::BTreeSet<u32> = indexes
                .iter()
                .filter(|index| index.name == name)
                .filter_map(|index| index.fragment_bitmap.as_ref())
                .flat_map(|fragments| fragments.iter())
                .collect();
            for fragment in dataset.get_fragments() {
                let id = u32::try_from(fragment.id()).unwrap();
                assert!(covered.contains(&id), "{name} lacks fragment {id}");
            }
        }
        let listed = backend.list_indexes("t").await.unwrap();
        for index in listed {
            assert_eq!(index.covers_rows, index.name != "bad", "{}", index.name);
        }
    }

    /// **Phase 4B probe — does any per-query I/O count move across a compaction?**
    ///
    /// The deferred DQP compaction lever needs a witness, and `CompactionStats`
    /// cannot be one: `Lever::activated` takes two per-*query* `Witness`es while
    /// the stats are per-*run*. So the lever is blocked on finding a per-query
    /// counter that changes when fragments merge.
    ///
    /// `ExecutionSummaryCounts` is the candidate. [`attach_scan_stats`] already
    /// receives `iops`, `requests` and `bytes_read` on every scan and reads none
    /// of them — only the three index fields. Fewer fragments should mean fewer
    /// file opens, so `iops` is the natural place to look.
    ///
    /// This measures rather than assumes, and it lives here rather than in the
    /// DQP suite for a reason: those counts are visible only inside the callback
    /// closure. Reaching them from `crates/uni` means plumbing them through
    /// `QueryCounters` -> `QueryMetrics` -> `Witness`, which is exactly the
    /// production change this probe exists to justify or rule out.
    ///
    /// The conclusion is gated on a **confirmed merge**. A probe that observes
    /// nothing and concludes "unobservable" is how the index lever was wrongly
    /// deferred once already — that probe used a predicate shape that could
    /// never consult an index, so it measured nothing and blamed the counter.
    #[tokio::test]
    async fn probe_compaction_moves_lance_io_counts() {
        use std::sync::Mutex;

        /// One scan's raw counts.
        #[derive(Debug, Clone, Default)]
        struct Counts {
            iops: usize,
            requests: usize,
            bytes_read: usize,
        }

        async fn scan_counts(
            backend: &LanceDbBackend,
            table: &str,
            filter: Option<&str>,
        ) -> Counts {
            let dataset = backend.directory.open(table).await.unwrap();
            let mut scanner = dataset.scan();
            if let Some(f) = filter {
                scanner.filter(f).unwrap();
            }
            let seen: Arc<Mutex<Counts>> = Arc::new(Mutex::new(Counts::default()));
            let sink = Arc::clone(&seen);
            scanner.scan_stats_callback(Arc::new(
                move |s: &lance::dataset::scanner::ExecutionSummaryCounts| {
                    let mut g = sink.lock().unwrap();
                    g.iops += s.iops;
                    g.requests += s.requests;
                    g.bytes_read += s.bytes_read;
                },
            ));
            let mut stream = scanner.try_into_stream().await.unwrap();
            while let Some(b) = stream.next().await {
                b.unwrap();
            }
            let g = seen.lock().unwrap();
            g.clone()
        }

        let (_dir, backend) = create_test_backend().await;
        let table = "probe_io";

        // Five separate appends, so there are five fragments to merge. Append
        // only: a delete would leave a deletion file and change what compaction
        // does.
        backend
            .create_table(table, vec![test_batch(vec![0], vec![0])])
            .await
            .unwrap();
        for i in 1..5u64 {
            backend
                .write(
                    table,
                    vec![test_batch(
                        (i * 100..i * 100 + 100).collect(),
                        (0..100).collect(),
                    )],
                    WriteMode::Append,
                )
                .await
                .unwrap();
        }

        const SHAPES: [(&str, Option<&str>); 2] =
            [("full", None), ("filtered", Some("value > 50"))];
        const TRIALS: usize = 3;

        let mut before = Vec::new();
        for (name, filter) in SHAPES {
            for t in 0..TRIALS {
                before.push((name, t, scan_counts(&backend, table, filter).await));
            }
        }

        // The transition, and the proof it happened. Retention is irrelevant
        // here; what matters is `fragments_removed`.
        let report = backend
            .optimize_table(table, std::time::Duration::from_secs(7 * 24 * 3600))
            .await
            .unwrap();
        println!("\n[probe:compaction-io] optimize report: {report:?}");
        assert!(
            report.fragments_removed >= 2 && report.fragments_added < report.fragments_removed,
            "no merge happened, so nothing below is evidence about observability. \
             This is the trap that mis-deferred the index lever: a probe that \
             measures nothing must not conclude 'unobservable'. report={report:?}"
        );

        let mut after = Vec::new();
        for (name, filter) in SHAPES {
            for t in 0..TRIALS {
                after.push((name, t, scan_counts(&backend, table, filter).await));
            }
        }

        println!("| shape    | trial | iops b/a  | requests b/a | bytes_read b/a |");
        let mut iops_dropped = 0;
        let mut requests_dropped = 0;
        for ((name, t, b), (_, _, a)) in before.iter().zip(after.iter()) {
            println!(
                "| {name:<8} | {t}     | {:>3} / {:<3} | {:>3} / {:<8} | {:>7} / {:<7} |",
                b.iops, a.iops, b.requests, a.requests, b.bytes_read, a.bytes_read
            );
            if a.iops < b.iops {
                iops_dropped += 1;
            }
            if a.requests < b.requests {
                requests_dropped += 1;
            }
        }

        let n = before.len();
        // The denominator. Without I/O before, a zero delta says nothing —
        // the same argument `scans_reported` exists for.
        assert!(
            before.iter().all(|(_, _, c)| c.iops > 0),
            "no I/O was reported at all, so the comparison below is vacuous"
        );

        println!(
            "\nverdict: iops strictly lower on {iops_dropped}/{n} trials, \
             requests on {requests_dropped}/{n}"
        );

        // Clause 2 of the decision rule: **100%**, not a majority. An
        // intermittent witness fails the oracle's 80% activation floor for
        // reasons having nothing to do with the transition, which is why the
        // existing levers pin 1.0 in their own tests.
        assert_eq!(
            (iops_dropped, requests_dropped),
            (n, n),
            "the drop is not unanimous, so `iops` is not a dependable witness"
        );

        // Clause 4: the delta must **scale with how much was merged**. A
        // counter that moves the same amount whether five fragments merged or
        // two is a `> 0` constant wearing a number, and a lever built on it
        // would report activation it did not earn.
        let two_frag = "probe_io_small";
        backend
            .create_table(two_frag, vec![test_batch(vec![0], vec![0])])
            .await
            .unwrap();
        backend
            .write(
                two_frag,
                vec![test_batch((100..200).collect(), (0..100).collect())],
                WriteMode::Append,
            )
            .await
            .unwrap();

        let small_before = scan_counts(&backend, two_frag, None).await;
        let small_report = backend
            .optimize_table(two_frag, std::time::Duration::from_secs(7 * 24 * 3600))
            .await
            .unwrap();
        assert!(
            small_report.fragments_removed >= 2,
            "the two-fragment table did not merge: {small_report:?}"
        );
        let small_after = scan_counts(&backend, two_frag, None).await;

        let big_drop = before[0].2.iops - after[0].2.iops;
        let small_drop = small_before.iops - small_after.iops;
        println!(
            "scaling: {} fragments merged -> iops {} -> {} (drop {big_drop}); \
             {} fragments merged -> iops {} -> {} (drop {small_drop})",
            report.fragments_removed,
            before[0].2.iops,
            after[0].2.iops,
            small_report.fragments_removed,
            small_before.iops,
            small_after.iops
        );
        assert!(
            big_drop > small_drop,
            "merging {} fragments moved `iops` no more than merging {} did, so \
             the counter reports that compaction happened but not how much. \
             big={big_drop}, small={small_drop}",
            report.fragments_removed,
            small_report.fragments_removed
        );

        // Clause 3: not a cold-open artefact. Production opens a fresh
        // `Dataset` per scan (`LanceDirectory::open` always loads), so the
        // repeated trials above are already the production shape — but read
        // twice through **one** handle to record what a future dataset cache
        // would do to this witness. Reported, not asserted: it does not change
        // today's verdict, and pinning it would pin an implementation detail.
        let dataset = backend.directory.open(table).await.unwrap();
        let mut warm = Vec::new();
        for _ in 0..2 {
            let seen: Arc<Mutex<Counts>> = Arc::new(Mutex::new(Counts::default()));
            let sink = Arc::clone(&seen);
            let mut scanner = dataset.scan();
            scanner.scan_stats_callback(Arc::new(
                move |s: &lance::dataset::scanner::ExecutionSummaryCounts| {
                    sink.lock().unwrap().iops += s.iops;
                },
            ));
            let mut stream = scanner.try_into_stream().await.unwrap();
            while let Some(b) = stream.next().await {
                b.unwrap();
            }
            let g = seen.lock().unwrap();
            warm.push(g.iops);
        }
        println!("warm re-read through one handle: iops {warm:?}");
    }

    /// `LanceDirectory` reimplements lancedb's table listing and path layout
    /// from its source (`database/listing.rs:724,941`). Those are compatibility
    /// contracts, not APIs, so assert equivalence directly against lancedb
    /// rather than against a hand-written expectation: create tables through
    /// the lancedb path, then require both sides to agree.
    ///
    /// If lancedb ever changes its layout, this fails loudly instead of
    /// silently detaching primary reads from fork branch reads.
    #[tokio::test]
    async fn lance_directory_listing_matches_lancedb() {
        use crate::backend::lance_directory::LanceDirectory;

        let (dir, backend) = create_test_backend().await;
        let uri = dir.path().to_str().unwrap();
        let directory = LanceDirectory::connect(uri, None).await.unwrap();

        // A fresh directory: both must report no tables. `read_dir` on a
        // never-written base path must not be an error.
        assert!(directory.table_names().await.unwrap().is_empty());

        // Names chosen to exercise sort order and uni's real naming scheme
        // (`vertices_{label}`, `adjacency_{type}_{dir}`), including an
        // underscore-heavy name and one that sorts before the others.
        for name in [
            "vertices_Person",
            "adjacency_KNOWS_fwd",
            "deltas_KNOWS_bwd",
            "vertices_Zebra",
        ] {
            backend
                .create_table(name, vec![test_batch(vec![1], vec![10])])
                .await
                .unwrap();
        }

        let via_lancedb = backend.table_names().await.unwrap();
        let via_directory = directory.table_names().await.unwrap();

        let mut expected = via_lancedb.clone();
        expected.sort();
        assert_eq!(
            via_directory, expected,
            "LanceDirectory listing diverged from lancedb's: {via_directory:?} vs {expected:?}"
        );

        // Every listed name must resolve to an openable dataset — this is what
        // makes primary and the fork branch path agree on the layout.
        for name in &via_directory {
            directory.open(name).await.unwrap();
        }
    }

    #[tokio::test]
    async fn lock_table_for_write_provides_mutual_exclusion() {
        // The MUVERA FDE backfill holds this guard across its scan→overwrite so a
        // concurrent flush append cannot interleave and be lost (issue #96). Prove the
        // guard actually serializes two holders of the same table name: a second
        // acquisition must not proceed while the first is held, and a different table
        // name must not block.
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_dir, backend) = create_test_backend().await;
        let backend = Arc::new(backend);

        let held = backend.lock_table_for_write("vertices_Doc").await;

        // A different table name is independent — acquiring it must not block.
        let other = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            backend.lock_table_for_write("vertices_Other"),
        )
        .await;
        assert!(
            other.is_ok(),
            "a different table's lock must be independent"
        );
        drop(other);

        // A second acquisition of the SAME name must block until the first is dropped.
        let entered = Arc::new(AtomicBool::new(false));
        let b2 = Arc::clone(&backend);
        let e2 = Arc::clone(&entered);
        let waiter = tokio::spawn(async move {
            let _g = b2.lock_table_for_write("vertices_Doc").await;
            e2.store(true, Ordering::SeqCst);
        });

        // While we hold the guard, the waiter must not have acquired it.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !entered.load(Ordering::SeqCst),
            "second holder acquired the same-name lock while it was still held"
        );

        drop(held);
        // Now the waiter can proceed.
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("waiter did not acquire the lock after release")
            .unwrap();
        assert!(entered.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn test_table_lifecycle() {
        let (_dir, backend) = create_test_backend().await;

        // Create empty table
        backend
            .create_empty_table("test", test_schema())
            .await
            .unwrap();
        assert!(backend.table_exists("test").await.unwrap());

        let names = backend.table_names().await.unwrap();
        assert!(names.contains(&"test".to_string()));

        // Drop table
        backend.drop_table("test").await.unwrap();
        assert!(!backend.table_exists("test").await.unwrap());
    }

    #[tokio::test]
    async fn test_scan_with_filter() {
        let (_dir, backend) = create_test_backend().await;

        backend
            .create_table("test", vec![test_batch(vec![1, 2, 3], vec![100, 200, 300])])
            .await
            .unwrap();

        // Scan all
        let batches = backend.scan(ScanRequest::all("test")).await.unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 3);

        // Scan with filter
        let batches = backend
            .scan(ScanRequest::all("test").with_filter(FilterExpr::compare(
                "id",
                CmpOp::Gt,
                Scalar::Int(1),
            )))
            .await
            .unwrap();
        let total: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total, 2);
    }

    /// Fail-closed contract (review C1): a scan against an existing table that
    /// errors (here: an unparsable SQL filter) must surface as `Err`, never be
    /// silently masked into `Ok(vec![])` — otherwise the MERGE existence-check
    /// would read "no rows" and create a duplicate. A scan against a table that
    /// simply doesn't exist still legitimately returns an empty result.
    #[tokio::test]
    async fn test_scan_propagates_errors_but_tolerates_missing_table() {
        let (_dir, backend) = create_test_backend().await;

        // Missing table → empty, not an error.
        let batches = backend.scan(ScanRequest::all("never_created")).await;
        assert!(
            matches!(batches, Ok(ref b) if b.is_empty()),
            "scan of a non-existent table must be Ok(empty), got {batches:?}"
        );

        backend
            .create_table("test", vec![test_batch(vec![1, 2, 3], vec![100, 200, 300])])
            .await
            .unwrap();

        // A real scan failure on an existing table (unparsable filter referencing
        // a non-existent column) must propagate as Err, not collapse to empty.
        let result = backend
            .scan(
                ScanRequest::all("test")
                    .with_filter(FilterExpr::equals("no_such_column", Scalar::Int(1))),
            )
            .await;
        assert!(
            result.is_err(),
            "a scan failure on an existing table must propagate as Err, got Ok"
        );
    }

    #[tokio::test]
    async fn test_write_append_and_overwrite() {
        let (_dir, backend) = create_test_backend().await;

        backend
            .create_table("test", vec![test_batch(vec![1, 2], vec![100, 200])])
            .await
            .unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 2);

        // Append
        backend
            .write(
                "test",
                vec![test_batch(vec![3], vec![300])],
                WriteMode::Append,
            )
            .await
            .unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 3);

        // Overwrite
        backend
            .write(
                "test",
                vec![test_batch(vec![10], vec![1000])],
                WriteMode::Overwrite,
            )
            .await
            .unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_replace_table_atomic() {
        let (_dir, backend) = create_test_backend().await;

        backend
            .create_table("test", vec![test_batch(vec![1, 2, 3], vec![100, 200, 300])])
            .await
            .unwrap();

        // Replace with new data
        backend
            .replace_table_atomic(
                "test",
                vec![test_batch(vec![4, 5], vec![400, 500])],
                test_schema(),
            )
            .await
            .unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn test_version_and_rollback() {
        let (_dir, backend) = create_test_backend().await;

        backend
            .create_table("test", vec![test_batch(vec![1], vec![100])])
            .await
            .unwrap();

        let v1 = backend.get_table_version("test").await.unwrap().unwrap();
        assert!(v1 > 0);

        // Append to create a new version
        backend
            .write(
                "test",
                vec![test_batch(vec![2], vec![200])],
                WriteMode::Append,
            )
            .await
            .unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 2);

        // Rollback to v1
        backend.rollback_table("test", v1).await.unwrap();
        assert_eq!(backend.count_rows("test", None).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn test_recover_staging() {
        let (_dir, backend) = create_test_backend().await;

        // No staging table — should be a no-op
        backend.recover_staging("test").await.unwrap();
        assert!(!backend.table_exists("test").await.unwrap());
    }

    #[tokio::test]
    async fn test_get_table_schema() {
        let (_dir, backend) = create_test_backend().await;

        // Non-existent table
        assert!(backend.get_table_schema("missing").await.unwrap().is_none());

        // Create table and check schema
        backend
            .create_empty_table("test", test_schema())
            .await
            .unwrap();
        let schema = backend.get_table_schema("test").await.unwrap().unwrap();
        assert_eq!(schema.fields().len(), 2);
    }

    #[tokio::test]
    async fn test_cache_invalidation() {
        // The `table_cache` was removed for async-flush correctness
        // (see `get_or_open_table` doc comment). `invalidate_cache`
        // and `clear_cache` are still public on the backend trait but
        // are no-ops on `table_cache` now (they retain the legacy
        // signature for callers). This test now just exercises that
        // scan-then-invalidate doesn't error out.
        let (_dir, backend) = create_test_backend().await;

        backend
            .create_table("test", vec![test_batch(vec![1], vec![100])])
            .await
            .unwrap();

        let _ = backend.scan(ScanRequest::all("test")).await.unwrap();
        backend.invalidate_cache("test"); // no-op now, just check it doesn't panic
        let _ = backend.scan(ScanRequest::all("test")).await.unwrap();
        backend.clear_cache();
        let _ = backend.scan(ScanRequest::all("test")).await.unwrap();
    }
}
