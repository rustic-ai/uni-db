// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Background index rebuild manager for async index building during bulk loading.
//!
//! This module provides `IndexRebuildManager` which handles background index
//! rebuilding with status tracking, retry logic, and persistence for restart recovery.

use crate::storage::index_manager::{IndexKinds, IndexRebuildStatus, IndexRebuildTask};
use crate::storage::manager::StorageManager;
use anyhow::{Result, anyhow};
use chrono::Utc;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{error, info};
use uni_common::config::IndexRebuildConfig;
use uni_common::core::schema::{IndexDefinition, IndexStatus, SchemaManager};
use uni_common::core::snapshot::SnapshotManifest;
use uuid::Uuid;

/// Persisted state for index rebuild tasks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexRebuildState {
    /// All tracked tasks.
    pub tasks: Vec<IndexRebuildTask>,
    /// When this state was last updated.
    pub last_updated: chrono::DateTime<Utc>,
}

impl Default for IndexRebuildState {
    fn default() -> Self {
        Self {
            tasks: Vec::new(),
            last_updated: Utc::now(),
        }
    }
}

/// Checks whether indexes need rebuilding based on growth and time thresholds.
pub struct RebuildTriggerChecker {
    config: IndexRebuildConfig,
}

impl RebuildTriggerChecker {
    pub fn new(config: IndexRebuildConfig) -> Self {
        Self { config }
    }

    /// Returns the list of labels whose indexes need rebuilding based on
    /// configured growth and time thresholds.
    ///
    /// Skips indexes with `Building` or `Failed` status.
    pub fn labels_needing_rebuild(
        &self,
        manifest: &SnapshotManifest,
        indexes: &[IndexDefinition],
    ) -> Vec<String> {
        let mut labels: HashSet<String> = HashSet::new();
        let now = Utc::now();

        for idx in indexes {
            let meta = idx.metadata();

            // Skip indexes that are already being rebuilt or have permanently failed
            if meta.status == IndexStatus::Building || meta.status == IndexStatus::Failed {
                continue;
            }

            let label = idx.label();

            // `Stale` means "needs building", and nothing acted on it: only the
            // growth and time triggers below could pick an index up, so a stale
            // index was rebuilt just in case one of them happened to fire later.
            // Every writer of `Stale` means the same thing — a retryable rebuild
            // failure (`handle_rebuild_failure`), a failed Lance build
            // (`BuildOutcome::Failed`), drift detected at flush, and bulk load —
            // so the status is a trigger in its own right (#233 Tier 3).
            //
            // This is also what makes a dropped rebuild schedule recoverable:
            // the index stays `Stale` and the next trigger pass picks it up,
            // where before it waited on an unrelated trigger.
            if meta.status == IndexStatus::Stale {
                labels.insert(label.to_string());
                continue;
            }

            // Analysis trigger: a full-text index built before the analysis
            // of its configuration changed (a built-in stop-word list was
            // revised) holds terms a query is no longer analyzed into.
            if idx.built_under_outdated_analysis() {
                labels.insert(label.to_string());
                continue;
            }

            // Growth trigger: current count exceeds row_count_at_build * (1 + ratio)
            if self.config.growth_trigger_ratio > 0.0
                && let Some(built_count) = meta.row_count_at_build
            {
                let current_count = manifest.vertices.get(label).map(|ls| ls.count).unwrap_or(0);
                let threshold =
                    (built_count as f64 * (1.0 + self.config.growth_trigger_ratio)) as u64;
                if current_count > threshold {
                    labels.insert(label.to_string());
                    continue;
                }
            }

            // Time trigger: index age exceeds max_index_age
            if let Some(max_age) = self.config.max_index_age
                && let Some(built_at) = meta.last_built_at
            {
                let age = now.signed_duration_since(built_at);
                if age.to_std().unwrap_or_default() > max_age {
                    labels.insert(label.to_string());
                }
            }
        }

        labels.into_iter().collect()
    }
}

/// Re-queue failed tasks whose retry delay has elapsed.
///
/// A task is retried when it has attempts left (`retry_count < max_retries`)
/// and `retry_delay` has passed since it failed. The rebuild worker calls this
/// on its own tick rather than arming a timer task per failure: such a task was
/// detached, so it held the manager (and through it the `StorageManager`) for
/// up to `retry_delay` after the database was gone.
fn requeue_due_retries(
    config: &IndexRebuildConfig,
    tasks: &mut HashMap<String, IndexRebuildTask>,
    now: chrono::DateTime<Utc>,
) {
    let Ok(delay) = chrono::Duration::from_std(config.retry_delay) else {
        return;
    };
    for task in tasks.values_mut() {
        let due = task
            .completed_at
            .and_then(|failed_at| failed_at.checked_add_signed(delay))
            .is_some_and(|retry_at| retry_at <= now);
        if task.status == IndexRebuildStatus::Failed && task.retry_count < config.max_retries && due
        {
            task.status = IndexRebuildStatus::Pending;
        }
    }
}

/// Manages background index rebuilding with status tracking and retry logic.
///
/// The manager maintains a queue of index rebuild tasks and processes them
/// in the background. Tasks can be monitored via `status()` and retried
/// via `retry_failed()`.
pub struct IndexRebuildManager {
    storage: Arc<StorageManager>,
    schema_manager: Arc<SchemaManager>,
    tasks: Arc<RwLock<HashMap<String, IndexRebuildTask>>>,
    config: IndexRebuildConfig,
    store: Arc<dyn ObjectStore>,
    state_path: ObjectPath,
}

/// The list of queued rebuilds: primary's, or `fork`'s own.
///
/// They were one file, so each manager put its own list in place of the
/// others', and primary's took over a fork's rebuilds. Dropping a fork deletes
/// everything below its catalog folder, this list too.
fn queue_path(fork: Option<&uni_common::core::fork::ForkId>) -> ObjectPath {
    match fork {
        None => ObjectPath::from("index_rebuild_state.json"),
        Some(id) => ObjectPath::from(format!("catalog/forks/{id}/index_rebuild_state.json")),
    }
}

impl IndexRebuildManager {
    /// Create a new IndexRebuildManager.
    pub async fn new(
        storage: Arc<StorageManager>,
        schema_manager: Arc<SchemaManager>,
        config: IndexRebuildConfig,
    ) -> Result<Self> {
        let store = storage.store();
        let fork = storage.fork_scope().map(|scope| scope.fork_id());
        let state_path = queue_path(fork.as_ref());

        let manager = Self {
            storage,
            schema_manager,
            tasks: Arc::new(RwLock::new(HashMap::new())),
            config,
            store,
            state_path,
        };

        // Load persisted state if it exists
        manager.load_state().await?;

        Ok(manager)
    }

    /// Load persisted state from storage.
    ///
    /// Leaves out the tasks of labels this view does not declare: they have no
    /// index to rebuild. Releases up to 7.0.1 kept the tasks of every fork in
    /// primary's list, those of labels only the fork had among them.
    async fn load_state(&self) -> Result<()> {
        match self.store.get(&self.state_path).await {
            Ok(result) => {
                let bytes = result.bytes().await?;
                let state: IndexRebuildState =
                    crate::store_utils::parse_stored(&self.state_path, &bytes)?;

                let schema = self.schema_manager.schema();
                let mut tasks = self.tasks.write();
                for task in state.tasks {
                    if schema.label_id_by_name(&task.label).is_none() {
                        info!(
                            label = %task.label,
                            "left out a queued index rebuild: the label is not declared here"
                        );
                        continue;
                    }
                    // Only restore non-completed tasks
                    if task.status != IndexRebuildStatus::Completed {
                        // Reset in-progress tasks to pending for retry
                        let mut task = task;
                        if task.status == IndexRebuildStatus::InProgress {
                            task.status = IndexRebuildStatus::Pending;
                            task.started_at = None;
                        }
                        tasks.insert(task.id.clone(), task);
                    }
                }
                info!(
                    "Loaded {} pending index rebuild tasks from state",
                    tasks.len()
                );
            }
            Err(object_store::Error::NotFound { .. }) => {
                // No persisted state, start fresh
            }
            // Going on without the queue would drop its rebuilds: the next
            // `save_state` replaces the file.
            Err(e) => {
                return Err(anyhow::Error::new(e).context(format!(
                    "could not read the index rebuild queue `{}`",
                    self.state_path
                )));
            }
        }
        Ok(())
    }

    /// Save current state to storage.
    async fn save_state(&self) -> Result<()> {
        // Lets tests observe (and delay) every state write, including one a
        // stray task makes after its database has shut down.
        fail::fail_point!("index_rebuild::save-state");
        let tasks: Vec<IndexRebuildTask> = self.tasks.read().values().cloned().collect();
        let state = IndexRebuildState {
            tasks,
            last_updated: Utc::now(),
        };
        let bytes = serde_json::to_vec_pretty(&state)?;
        self.store
            .put(&self.state_path, bytes.into())
            .await
            .map_err(|e| anyhow!("Failed to save index rebuild state: {}", e))?;
        Ok(())
    }

    /// Schedule labels for background index rebuild.
    ///
    /// Returns the task IDs for the scheduled rebuilds.
    ///
    /// # Errors
    ///
    /// Returns an error if the task state cannot be persisted; the tasks
    /// stay queued in memory either way.
    pub async fn schedule(&self, labels: Vec<String>) -> Result<Vec<String>> {
        self.schedule_kinds(labels, IndexKinds::ALL).await
    }

    /// [`Self::schedule`], rebuilding only the indexes of `kinds` on each
    /// label.
    ///
    /// # Errors
    ///
    /// As [`Self::schedule`].
    pub async fn schedule_kinds(
        &self,
        labels: Vec<String>,
        kinds: IndexKinds,
    ) -> Result<Vec<String>> {
        let task_ids = self.enqueue_kinds(labels, kinds);

        // Persist state
        self.save_state().await?;

        Ok(task_ids)
    }

    /// Queue labels for rebuild in memory, without persisting.
    ///
    /// For synchronous callers (the post-flush trigger check). The worker
    /// persists the task state when it claims the task, at its next tick; a
    /// crash before then loses only the queue entry, and the affected indexes
    /// were already marked `Stale`, which the next trigger pass re-queues.
    /// Returns the task IDs, reusing an existing pending or in-progress task
    /// for a label that already has one.
    pub fn enqueue(&self, labels: Vec<String>) -> Vec<String> {
        self.enqueue_kinds(labels, IndexKinds::ALL)
    }

    /// [`Self::enqueue`], rebuilding only the indexes of `kinds`.
    ///
    /// A pending task for the label takes the union of its kinds and
    /// `kinds`; an in-progress one is reused only when it covers `kinds`.
    pub fn enqueue_kinds(&self, labels: Vec<String>, kinds: IndexKinds) -> Vec<String> {
        let mut task_ids = Vec::with_capacity(labels.len());
        let now = Utc::now();

        {
            let mut tasks = self.tasks.write();
            for label in labels {
                // A pending task for this label absorbs these kinds; an
                // in-progress one serves only if it already covers them.
                let existing = tasks
                    .values_mut()
                    .find(|t| {
                        t.label == label
                            && (t.status == IndexRebuildStatus::Pending
                                || (t.status == IndexRebuildStatus::InProgress
                                    && t.kinds.union(kinds) == t.kinds))
                    })
                    .map(|t| {
                        t.kinds = t.kinds.union(kinds);
                        t.id.clone()
                    });

                if let Some(existing_id) = existing {
                    info!(
                        "Index rebuild for label '{}' already scheduled (task {})",
                        label, existing_id
                    );
                    task_ids.push(existing_id);
                    continue;
                }

                let task_id = Uuid::new_v4().to_string();
                let task = IndexRebuildTask {
                    id: task_id.clone(),
                    label: label.clone(),
                    status: IndexRebuildStatus::Pending,
                    created_at: now,
                    started_at: None,
                    completed_at: None,
                    error: None,
                    retry_count: 0,
                    kinds,
                };
                tasks.insert(task_id.clone(), task);
                task_ids.push(task_id);
                info!("Scheduled index rebuild for label '{}'", label);
            }
        }

        task_ids
    }

    /// Get status of all tasks.
    pub fn status(&self) -> Vec<IndexRebuildTask> {
        self.tasks.read().values().cloned().collect()
    }

    /// Get status of a specific task by ID.
    pub fn task_status(&self, task_id: &str) -> Option<IndexRebuildTask> {
        self.tasks.read().get(task_id).cloned()
    }

    /// Check if a label has a pending or in-progress index rebuild.
    pub fn is_index_building(&self, label: &str) -> bool {
        self.tasks.read().values().any(|t| {
            t.label == label
                && (t.status == IndexRebuildStatus::Pending
                    || t.status == IndexRebuildStatus::InProgress)
        })
    }

    /// Retry all failed tasks.
    pub async fn retry_failed(&self) -> Result<Vec<String>> {
        let mut retried = Vec::new();

        {
            let mut tasks = self.tasks.write();
            for task in tasks.values_mut() {
                if task.status == IndexRebuildStatus::Failed
                    && task.retry_count < self.config.max_retries
                {
                    task.status = IndexRebuildStatus::Pending;
                    task.error = None;
                    task.started_at = None;
                    task.completed_at = None;
                    retried.push(task.id.clone());
                    info!(
                        "Task {} for label '{}' scheduled for retry (attempt {})",
                        task.id,
                        task.label,
                        task.retry_count + 1
                    );
                }
            }
        }

        if !retried.is_empty() {
            self.save_state().await?;
        }

        Ok(retried)
    }

    /// Cancel a pending task.
    pub async fn cancel(&self, task_id: &str) -> Result<()> {
        {
            let mut tasks = self.tasks.write();
            if let Some(task) = tasks.get_mut(task_id) {
                if task.status == IndexRebuildStatus::Pending {
                    tasks.remove(task_id);
                    info!("Cancelled index rebuild task {}", task_id);
                } else if task.status == IndexRebuildStatus::InProgress {
                    return Err(anyhow!(
                        "Cannot cancel in-progress task. Wait for completion or restart."
                    ));
                } else {
                    return Err(anyhow!("Task {} is already completed or failed", task_id));
                }
            } else {
                return Err(anyhow!("Task {} not found", task_id));
            }
        }

        self.save_state().await?;
        Ok(())
    }

    /// Remove completed/failed tasks from tracking.
    pub async fn cleanup_completed(&self) -> Result<usize> {
        let removed;
        {
            let mut tasks = self.tasks.write();
            let before = tasks.len();
            tasks.retain(|_, t| {
                t.status == IndexRebuildStatus::Pending
                    || t.status == IndexRebuildStatus::InProgress
            });
            removed = before - tasks.len();
        }

        if removed > 0 {
            self.save_state().await?;
        }

        Ok(removed)
    }

    /// Start background worker that processes pending tasks.
    ///
    /// This spawns a tokio task that periodically checks for pending
    /// tasks and processes them.
    pub fn start_background_worker(
        self: Arc<Self>,
        mut shutdown_rx: tokio::sync::broadcast::Receiver<()>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(self.config.worker_check_interval);

            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        self.process_next_pending_task().await;
                    }
                    _ = shutdown_rx.recv() => {
                        info!("Index rebuild worker shutting down");
                        let _ = self.save_state().await;
                        break;
                    }
                }
            }
        })
    }

    /// Claim and process the next pending index rebuild task, if any.
    ///
    /// First re-queues failed tasks whose retry delay has elapsed, then marks
    /// one pending task as in-progress, executes the rebuild, updates task
    /// status and index metadata, and persists state.
    async fn process_next_pending_task(self: &Arc<Self>) {
        // Held from the claim until the outcome is in the catalog, so a
        // snapshot restore (which pauses builds) never interleaves with a
        // build: one that read the store before the rewind cannot record or
        // commit anything after it. While a restore runs this waits, and the
        // queued tasks run afterwards against the restored store.
        let _permit = self.storage.index_build_permit().await;
        // A handle that may no longer write builds nothing.
        if self.storage.write_fence().check().is_err() {
            return;
        }
        // Find and claim a pending task
        let task_to_process = {
            let mut tasks = self.tasks.write();
            requeue_due_retries(&self.config, &mut tasks, Utc::now());
            let pending = tasks
                .values_mut()
                .find(|t| t.status == IndexRebuildStatus::Pending);

            if let Some(task) = pending {
                task.status = IndexRebuildStatus::InProgress;
                task.started_at = Some(Utc::now());
                Some((task.id.clone(), task.label.clone(), task.kinds))
            } else {
                None
            }
        };

        let Some((task_id, label, kinds)) = task_to_process else {
            return;
        };

        // Save state before processing
        if let Err(e) = self.save_state().await {
            error!("Failed to save state before processing: {}", e);
        }

        info!("Starting index rebuild for label '{}'", label);
        self.set_index_status_for_label(&label, kinds, IndexStatus::Building);

        // Execute the index rebuild
        let result = self.execute_rebuild(&label, kinds).await;

        match result {
            Ok(()) => self.handle_rebuild_success(&task_id, &label, kinds).await,
            Err(e) => self.handle_rebuild_failure(&task_id, &label, kinds, e),
        }

        // Save state and schema after processing
        if let Err(e) = self.save_state().await {
            error!("Failed to save state after processing: {}", e);
        }
        if let Err(e) = self.schema_manager.save().await {
            error!("Failed to save schema after index rebuild: {}", e);
        }
    }

    /// Handle a successful index rebuild: mark task completed and update index metadata.
    async fn handle_rebuild_success(&self, task_id: &str, label: &str, kinds: IndexKinds) {
        let now = Utc::now();
        let row_count = self.get_label_row_count(label).await;

        {
            let mut tasks = self.tasks.write();
            if let Some(task) = tasks.get_mut(task_id) {
                task.status = IndexRebuildStatus::Completed;
                task.completed_at = Some(now);
                task.error = None;
            }
        }
        info!("Index rebuild completed for label '{}'", label);

        // Only the indexes the rebuild left built are Online. One whose build
        // failed (`Stale`, retried later) or cannot be built at all (`Failed`)
        // keeps that status: marking every index on the label Online reported
        // indexes with no artifact behind them, which the planner then trusted
        // (#356).
        self.update_index_metadata_for_label_where(
            label,
            kinds,
            IndexStatus::Online,
            Some(now),
            row_count,
            |status| !matches!(status, IndexStatus::Stale | IndexStatus::Failed),
        );
    }

    /// Handle a failed index rebuild: mark task failed; the worker retries it
    /// after `retry_delay` while attempts remain.
    fn handle_rebuild_failure(
        &self,
        task_id: &str,
        label: &str,
        kinds: IndexKinds,
        err: anyhow::Error,
    ) {
        let (retry_count, exhausted) = {
            let mut tasks = self.tasks.write();
            if let Some(task) = tasks.get_mut(task_id) {
                task.status = IndexRebuildStatus::Failed;
                task.completed_at = Some(Utc::now());
                task.error = Some(err.to_string());
                task.retry_count += 1;
                (
                    task.retry_count,
                    task.retry_count >= self.config.max_retries,
                )
            } else {
                (0, true)
            }
        };
        error!("Index rebuild failed for label '{}': {}", label, err);

        if exhausted {
            self.set_unbuilt_status_for_label(label, kinds, IndexStatus::Failed);
        } else {
            self.set_unbuilt_status_for_label(label, kinds, IndexStatus::Stale);
            info!(
                "Will retry index rebuild for '{}' after delay (attempt {}/{})",
                label, retry_count, self.config.max_retries
            );
        }
    }

    /// Set the lifecycle status for the indexes of `kinds` on a given label.
    fn set_index_status_for_label(&self, label: &str, kinds: IndexKinds, status: IndexStatus) {
        self.set_index_status_where(label, kinds, status, |_| true);
    }

    /// [`Self::set_index_status_for_label`] after a failed rebuild, for the
    /// indexes it left unbuilt: one index that fails does not stop the others,
    /// and those built are `Online` (the rebuild began by setting every one
    /// `Building`). One that can never be built (`Failed`) stays so.
    fn set_unbuilt_status_for_label(&self, label: &str, kinds: IndexKinds, status: IndexStatus) {
        self.set_index_status_where(label, kinds, status, |current| {
            !matches!(current, IndexStatus::Online | IndexStatus::Failed)
        });
    }

    /// Set the status of the indexes of `kinds` on a label whose current status
    /// `select` accepts.
    fn set_index_status_where(
        &self,
        label: &str,
        kinds: IndexKinds,
        status: IndexStatus,
        select: impl Fn(&IndexStatus) -> bool,
    ) {
        let schema = self.schema_manager.schema();
        for idx in &schema.indexes {
            if idx.label() == label && kinds.covers(idx) && select(&idx.metadata().status) {
                let name = idx.name().to_string();
                if let Err(e) = self.schema_manager.update_index_metadata(&name, |m| {
                    m.status = status.clone();
                }) {
                    // A discarded status write leaves the index reporting its
                    // *previous* status, so an index that just failed to build
                    // still reads `Online` and every gate that consults the
                    // status is misled — the shape the index-status-honesty work
                    // already fixed once elsewhere. There is no caller to
                    // propagate to on these background paths, so it is recorded
                    // loudly and counted instead (#233 Tier 3).
                    metrics::counter!("uni_index_status_write_failures_total").increment(1);
                    tracing::error!(
                        index = %name,
                        target_status = ?status,
                        error = %e,
                        "failed to record index status; the index still reports its previous status"
                    );
                }
            }
        }
    }

    /// Update index metadata (status, build time, row count) for the indexes on
    /// a label whose current status `select` accepts.
    fn update_index_metadata_for_label_where(
        &self,
        label: &str,
        kinds: IndexKinds,
        status: IndexStatus,
        last_built_at: Option<chrono::DateTime<Utc>>,
        row_count: Option<u64>,
        select: impl Fn(&IndexStatus) -> bool,
    ) {
        let schema = self.schema_manager.schema();
        for idx in &schema.indexes {
            if idx.label() == label && kinds.covers(idx) && select(&idx.metadata().status) {
                let name = idx.name().to_string();
                if let Err(e) = self.schema_manager.update_index_metadata(&name, |m| {
                    m.status = status.clone();
                    if let Some(ts) = last_built_at {
                        m.last_built_at = Some(ts);
                        m.analysis_revision = uni_common::core::schema::FTS_ANALYSIS_REVISION;
                    }
                    if let Some(count) = row_count {
                        m.row_count_at_build = Some(count);
                    }
                }) {
                    metrics::counter!("uni_index_status_write_failures_total").increment(1);
                    tracing::error!(
                        index = %name,
                        target_status = ?status,
                        error = %e,
                        "failed to record index build metadata; the index still \
                         reports its previous status and build time"
                    );
                }
            }
        }
    }

    /// The label's row count in the latest snapshot; `None` when the snapshot
    /// has none for it or could not be read (logged). The index is then
    /// recorded without a count, which leaves its earlier count in place.
    async fn get_label_row_count(&self, label: &str) -> Option<u64> {
        let manifest = match self.storage.snapshot_manager().load_latest_snapshot().await {
            Ok(manifest) => manifest?,
            Err(e) => {
                tracing::warn!(
                    label,
                    error = %e,
                    "the rebuilt indexes' row count was not updated: the latest snapshot could \
                     not be read"
                );
                return None;
            }
        };
        manifest.vertices.get(label).map(|ls| ls.count)
    }

    /// Execute the actual index rebuild for a label.
    #[cfg(feature = "lance-backend")]
    async fn execute_rebuild(&self, label: &str, kinds: IndexKinds) -> Result<()> {
        fail::fail_point!("index_rebuild::execute", |_| Err(anyhow!(
            "injected index rebuild failure"
        )));
        let idx_mgr = self.storage.rebuild_index_manager();
        let failed = idx_mgr.rebuild_indexes_for_label_kinds(label, kinds).await;
        // Every reader reads the rebuilt indexes before the catalog records
        // them built. Published also when one of them failed: the others are
        // built.
        self.storage.publish_cut().await?;
        // A vector index the storage engine refuses stays `Stale`; repeating
        // the label's whole rebuild at once would refuse it again.
        super::index_manager::first_fault(failed)
    }

    /// Execute the actual index rebuild for a label (stub when lance-backend is disabled).
    #[cfg(not(feature = "lance-backend"))]
    async fn execute_rebuild(&self, _label: &str, _kinds: IndexKinds) -> Result<()> {
        Err(anyhow!("Index rebuild requires the lance-backend feature"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uni_common::core::schema::IndexMetadata;

    /// A failed task with attempts left becomes pending once `retry_delay`
    /// has passed, and not before; an exhausted one stays failed.
    #[test]
    fn failed_task_is_requeued_by_the_worker_after_the_retry_delay() {
        let config = IndexRebuildConfig {
            max_retries: 3,
            retry_delay: std::time::Duration::from_secs(60),
            ..Default::default()
        };
        let failed_at = Utc::now();
        let task = |id: &str, retry_count| IndexRebuildTask {
            id: id.to_string(),
            label: "L".to_string(),
            status: IndexRebuildStatus::Failed,
            created_at: failed_at,
            started_at: Some(failed_at),
            completed_at: Some(failed_at),
            error: Some("boom".to_string()),
            retry_count,
            kinds: IndexKinds::ALL,
        };
        let mut tasks: HashMap<String, IndexRebuildTask> = [
            ("retryable".to_string(), task("retryable", 1)),
            ("exhausted".to_string(), task("exhausted", 3)),
        ]
        .into_iter()
        .collect();

        requeue_due_retries(
            &config,
            &mut tasks,
            failed_at + chrono::Duration::seconds(59),
        );
        assert_eq!(tasks["retryable"].status, IndexRebuildStatus::Failed);

        requeue_due_retries(
            &config,
            &mut tasks,
            failed_at + chrono::Duration::seconds(60),
        );
        assert_eq!(tasks["retryable"].status, IndexRebuildStatus::Pending);
        assert_eq!(tasks["exhausted"].status, IndexRebuildStatus::Failed);
    }

    #[test]
    fn test_index_rebuild_status_serialize() {
        let status = IndexRebuildStatus::Pending;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"Pending\"");

        let parsed: IndexRebuildStatus = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed, IndexRebuildStatus::Pending);
    }

    #[test]
    fn test_index_rebuild_task_serialize() {
        let task = IndexRebuildTask {
            id: "test-id".to_string(),
            label: "Person".to_string(),
            status: IndexRebuildStatus::Pending,
            created_at: Utc::now(),
            started_at: None,
            completed_at: None,
            error: None,
            retry_count: 0,
            kinds: IndexKinds {
                vector: true,
                scalar: false,
            },
        };

        let json = serde_json::to_string(&task).unwrap();
        let parsed: IndexRebuildTask = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.id, task.id);
        assert_eq!(parsed.label, task.label);
        assert_eq!(parsed.status, task.status);
        assert_eq!(parsed.kinds, task.kinds);
    }

    /// A task persisted before kinds existed rebuilds every kind.
    #[test]
    fn task_without_kinds_rebuilds_every_kind() {
        let json = r#"{"id":"t","label":"L","status":"Pending",
            "created_at":"2026-01-01T00:00:00Z","started_at":null,
            "completed_at":null,"error":null,"retry_count":0}"#;
        let parsed: IndexRebuildTask = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.kinds, IndexKinds::ALL);
    }

    fn make_test_manifest(label: &str, count: u64) -> SnapshotManifest {
        use uni_common::core::snapshot::LabelSnapshot;

        let mut manifest = SnapshotManifest::new("test".into(), 1);
        manifest
            .vertices
            .insert(label.to_string(), LabelSnapshot { version: 1, count });
        manifest
    }

    fn make_scalar_index(label: &str, status: IndexStatus, meta: IndexMetadata) -> IndexDefinition {
        use uni_common::core::schema::{ScalarIndexConfig, ScalarIndexType};
        IndexDefinition::Scalar(ScalarIndexConfig {
            name: format!("idx_{}", label),
            label: label.to_string(),
            properties: vec!["prop".to_string()],
            index_type: ScalarIndexType::BTree,
            where_clause: None,
            metadata: IndexMetadata { status, ..meta },
            key: None,
        })
    }

    #[test]
    fn test_trigger_growth_fires() {
        let config = IndexRebuildConfig {
            growth_trigger_ratio: 0.5,
            ..Default::default()
        };
        let checker = RebuildTriggerChecker::new(config);

        // Built at 100 rows, now 151 (> 100 * 1.5 = 150)
        let manifest = make_test_manifest("Person", 151);
        let indexes = vec![make_scalar_index(
            "Person",
            IndexStatus::Online,
            IndexMetadata {
                row_count_at_build: Some(100),
                ..Default::default()
            },
        )];

        let labels = checker.labels_needing_rebuild(&manifest, &indexes);
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0], "Person");
    }

    #[test]
    fn test_trigger_growth_below_threshold() {
        let config = IndexRebuildConfig {
            growth_trigger_ratio: 0.5,
            ..Default::default()
        };
        let checker = RebuildTriggerChecker::new(config);

        // Built at 100 rows, now 120 (< 100 * 1.5 = 150)
        let manifest = make_test_manifest("Person", 120);
        let indexes = vec![make_scalar_index(
            "Person",
            IndexStatus::Online,
            IndexMetadata {
                row_count_at_build: Some(100),
                ..Default::default()
            },
        )];

        let labels = checker.labels_needing_rebuild(&manifest, &indexes);
        assert!(labels.is_empty());
    }

    #[test]
    fn test_trigger_time_based() {
        let config = IndexRebuildConfig {
            growth_trigger_ratio: 0.0, // disable growth trigger
            max_index_age: Some(std::time::Duration::from_secs(3600)), // 1 hour
            ..Default::default()
        };
        let checker = RebuildTriggerChecker::new(config);

        // Built 2 hours ago
        let two_hours_ago = Utc::now() - chrono::Duration::hours(2);
        let manifest = make_test_manifest("Person", 100);
        let indexes = vec![make_scalar_index(
            "Person",
            IndexStatus::Online,
            IndexMetadata {
                last_built_at: Some(two_hours_ago),
                row_count_at_build: Some(100),
                ..Default::default()
            },
        )];

        let labels = checker.labels_needing_rebuild(&manifest, &indexes);
        assert_eq!(labels.len(), 1);
    }

    /// A full-text index built before the built-in analysis changed holds
    /// terms a query is no longer analyzed into (Lance 14 revised its
    /// stop-word lists), so it is rebuilt whatever its growth or age. The
    /// controls: an index built under the current revision, one whose
    /// tokenizer the revision does not affect, and one never built.
    #[test]
    fn test_trigger_fires_on_outdated_fulltext_analysis() {
        use uni_common::core::schema::{
            FTS_ANALYSIS_REVISION, FullTextIndexConfig, TokenizerConfig,
        };
        let checker = RebuildTriggerChecker::new(IndexRebuildConfig {
            growth_trigger_ratio: 0.0,
            max_index_age: None,
            ..Default::default()
        });
        let manifest = make_test_manifest("Doc", 100);
        let index = |tokenizer: TokenizerConfig, built: bool, analysis_revision: u32| {
            IndexDefinition::FullText(FullTextIndexConfig {
                name: "doc_text".to_string(),
                label: "Doc".to_string(),
                properties: vec!["text".to_string()],
                tokenizer,
                with_positions: false,
                metadata: IndexMetadata {
                    row_count_at_build: Some(100),
                    last_built_at: built.then(Utc::now),
                    analysis_revision,
                    ..Default::default()
                },
            })
        };
        let needs = |index: IndexDefinition| {
            !checker
                .labels_needing_rebuild(&manifest, &[index])
                .is_empty()
        };

        assert!(needs(index(TokenizerConfig::Standard, true, 0)));
        assert!(needs(index(TokenizerConfig::Whitespace, true, 0)));
        assert!(!needs(index(
            TokenizerConfig::Standard,
            true,
            FTS_ANALYSIS_REVISION
        )));
        assert!(!needs(index(
            TokenizerConfig::Ngram { min: 2, max: 3 },
            true,
            0
        )));
        assert!(!needs(index(TokenizerConfig::Standard, false, 0)));
    }

    /// A `Stale` index is rebuilt because it is stale, not by coincidence.
    ///
    /// `Stale` is written by every path that means "this needs building" — a
    /// retryable rebuild failure, a failed Lance build (`BuildOutcome::Failed`),
    /// drift detected at flush, and bulk load — and nothing acted on it: only the
    /// growth and time triggers could pick an index up, so a stale index waited
    /// on an unrelated trigger happening to fire (#233 Tier 3).
    ///
    /// Both triggers are disabled here, so the only thing that can select this
    /// index is its status.
    #[test]
    fn test_trigger_fires_on_stale_status_alone() {
        let config = IndexRebuildConfig {
            growth_trigger_ratio: 0.0,
            max_index_age: None,
            ..Default::default()
        };
        let checker = RebuildTriggerChecker::new(config);

        let manifest = make_test_manifest("Person", 100);
        let stale = make_scalar_index(
            "Person",
            IndexStatus::Stale,
            IndexMetadata {
                // Matching the manifest, so growth could not fire even if enabled.
                row_count_at_build: Some(100),
                last_built_at: Some(Utc::now()),
                ..Default::default()
            },
        );
        assert_eq!(
            checker.labels_needing_rebuild(&manifest, &[stale]),
            vec!["Person".to_string()]
        );

        // The control: identical metadata, `Online`, must not be selected — or
        // the assertion above would pass for any index at all.
        let online = make_scalar_index(
            "Person",
            IndexStatus::Online,
            IndexMetadata {
                row_count_at_build: Some(100),
                last_built_at: Some(Utc::now()),
                ..Default::default()
            },
        );
        assert!(
            checker
                .labels_needing_rebuild(&manifest, &[online])
                .is_empty()
        );
    }

    #[test]
    fn test_trigger_skips_building_and_failed() {
        let config = IndexRebuildConfig {
            growth_trigger_ratio: 0.5,
            ..Default::default()
        };
        let checker = RebuildTriggerChecker::new(config);

        // Would trigger (151 > 150), but status is Building
        let manifest = make_test_manifest("Person", 151);
        let building = vec![make_scalar_index(
            "Person",
            IndexStatus::Building,
            IndexMetadata {
                row_count_at_build: Some(100),
                ..Default::default()
            },
        )];
        assert!(
            checker
                .labels_needing_rebuild(&manifest, &building)
                .is_empty()
        );

        // Same with Failed status
        let failed = vec![make_scalar_index(
            "Person",
            IndexStatus::Failed,
            IndexMetadata {
                row_count_at_build: Some(100),
                ..Default::default()
            },
        )];
        assert!(
            checker
                .labels_needing_rebuild(&manifest, &failed)
                .is_empty()
        );
    }
}
