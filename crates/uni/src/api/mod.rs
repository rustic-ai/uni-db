// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use dashmap::DashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use uni_common::core::fork::ForkId;

/// Streaming appender, re-exported from `uni-bulk`.
///
/// Shim kept so `crate::api::appender::*` paths resolve unchanged after
/// the bulk-engine extraction.
pub mod appender {
    pub use uni_bulk::appender::*;
}
pub mod builder;
pub(crate) mod bulk_events;
pub(crate) mod commit_events;
/// Bulk writer engine, re-exported from `uni-bulk`.
///
/// Shim kept so `crate::api::bulk::*` paths resolve unchanged after the
/// bulk-engine extraction.
pub mod bulk {
    pub use uni_bulk::bulk::*;
}
pub mod compaction;
pub(crate) mod for_update;
pub mod fork;
/// Fork diff/promote types and engine, re-exported from `uni-fork`.
///
/// Shim kept so `crate::api::fork_diff::*` paths resolve unchanged after the
/// fork-engine extraction. `compute_diff`/`run_promote` are generic over the
/// `uni_fork` host traits, which uni-db implements for `Session`/`Transaction`.
pub mod fork_diff {
    pub use uni_fork::diff::{SharedLineage, compute_diff, compute_diff_with_lineage, run_promote};
    pub use uni_fork::types::*;
}
pub(crate) mod fork_admin;
pub(crate) mod fork_check;
pub(crate) mod fork_maintenance;
pub mod fork_schema;
pub mod functions;
/// Session/commit hooks — moved to `uni-plugin-host`; re-exported to keep the
/// `uni_db::api::hooks::*` path stable.
pub mod hooks {
    pub use uni_plugin_host::hooks::*;
}
pub(crate) mod host_executor;
pub mod impl_locy;
pub mod impl_query;
pub mod indexes;
pub(crate) mod locy_authz;
pub mod locy_builder;
pub mod locy_result;
pub mod locy_rule_catalog;
pub mod multi_agent;
pub mod plugin_trust;
pub(crate) mod plugins;
/// Commit notifications — moved to `uni-plugin-host`; re-exported to keep the
/// `uni_db::api::notifications::*` path stable.
pub mod notifications {
    pub use uni_plugin_host::notifications::*;
}
pub mod prepared;
pub mod retry;
pub mod rule_registry;
pub mod schema;
pub mod session;
pub(crate) mod statement;
pub(crate) mod statement_hooks;
pub(crate) mod statement_stack;
pub mod sync;
pub mod template;
pub mod transaction;
pub(crate) mod tx_gate;
pub(crate) mod wal_recovery;
pub use wal_recovery::RecoveryTriggerSkip;
pub(crate) mod writer_lock;
/// Trigger dispatch engine — moved to `uni-plugin-host`; re-exported to keep
/// the `uni_db::api::triggers::*` path stable.
pub mod triggers {
    pub use uni_plugin_host::triggers::*;
}
pub mod xervo;

use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::local::LocalFileSystem;
use tracing::info;
use uni_common::core::snapshot::SnapshotManifest;
use uni_common::{CloudStorageConfig, UniConfig};
use uni_common::{Result, UniError};
use uni_xervo::api::ModelAliasSpec;
use uni_xervo::runtime::ModelRuntime;

use uni_common::core::schema::SchemaManager;
use uni_store::runtime::id_allocator::IdAllocator;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::runtime::wal::WriteAheadLog;
use uni_store::runtime::wal_lineage;
use uni_store::storage::manager::StorageManager;

use uni_store::runtime::writer::Writer;

use crate::shutdown::ShutdownHandle;

/// Re-exported so `uni_db::api::UniPluginEntry` keeps resolving after the
/// plugin surface moved into the `plugins` submodule.
pub use plugins::UniPluginEntry;
use plugins::register_builtin_plugins;
#[cfg(feature = "pyo3-plugins")]
pub(crate) use plugins::{py_plugin_err_to_uni, with_loading_registrar};

use std::collections::HashMap;

/// Shared inner state of a Uni database instance. Not intended for direct use.
#[doc(hidden)]
pub struct UniInner {
    pub(crate) storage: Arc<StorageManager>,
    pub(crate) schema: Arc<SchemaManager>,
    pub(crate) properties: Arc<PropertyManager>,
    pub(crate) writer: Option<Arc<Writer>>,
    /// The L0 tier this view reads through when it has no [`Writer`].
    ///
    /// `Some` on every live view. It is redundant when `writer` is `Some`
    /// (`Executor::get_context` prefers the writer's manager) and load-bearing
    /// on a **read-only open**, where the WAL was replayed into this manager and
    /// the writer was then dropped.
    ///
    /// `None` means *deliberately L0-free*: a pinned snapshot view
    /// ([`UniInner::at_snapshot`]), whose rows are entirely in L1.
    /// The database root as the caller named it: the path or URI passed to
    /// `open`/`create`, or the `uni_mem_*` scratch root for a temporary
    /// database. Deliberately not `storage.base_path()`, which points at the
    /// `storage/` subdirectory — a caller cleaning up after a temporary
    /// database needs the root, not a child of it.
    pub(crate) uri: String,
    pub(crate) l0_manager: Option<Arc<uni_store::runtime::l0_manager::L0Manager>>,
    /// The parent's id allocator, kept even on a read-only open so a fork can
    /// bootstrap its own allocator above the parent's HWM. See issue #169.
    pub(crate) id_allocator: Option<Arc<uni_store::runtime::id_allocator::IdAllocator>>,
    pub(crate) xervo_runtime: Option<Arc<ModelRuntime>>,
    pub(crate) config: UniConfig,
    pub(crate) procedure_registry: Arc<uni_query::ProcedureRegistry>,
    /// Framework-wide plugin registry — `BuiltinPlugin` and (optionally)
    /// `ApocCorePlugin` register here at construction time. The
    /// `procedure_registry` holds an `Arc` of this same registry so
    /// `CALL` dispatch can resolve plugin-registered procedures.
    pub(crate) plugin_registry: Arc<uni_plugin::PluginRegistry>,
    /// Per-installed-plugin lifecycle bookkeeping for M10 reload.
    ///
    /// Keyed by [`uni_plugin::PluginId`]. The value holds a clone of the
    /// installed plugin object (so `shutdown()` runs on removal), the
    /// shared [`uni_plugin::lifecycle::PluginLifecycle`] handle the
    /// `EpochFencedReload` driver advances, and the monotonic generation
    /// counter exposed through [`uni_plugin::PluginHandle::generation`].
    ///
    /// Shared by `Arc` across `at_snapshot` / `at_fork` clones because
    /// the underlying `plugin_registry` is shared too — reloading a
    /// plugin on any session must be observable to siblings.
    pub(crate) plugins: Arc<parking_lot::RwLock<HashMap<uni_plugin::PluginId, UniPluginEntry>>>,
    /// Install serialization, install order and the built-ins' teardown
    /// list; shared with derived views like `plugins`.
    pub(crate) plugin_admin: Arc<plugins::PluginAdmin>,
    /// Whether this inner owns the plugins: the primary database does, and
    /// shuts them down at teardown; a fork or snapshot view does not.
    pub(crate) owns_plugins: bool,
    /// In-memory deferral queue for `TriggerOutcome::Defer` (M11 v1).
    /// Persistent backing is `TODO(M11-persist)`. The background tick
    /// task spawned in `Uni::build` drives this queue; the trigger
    /// router pushes to it on `Defer`.
    pub(crate) defer_queue: Arc<crate::api::triggers::DeferralQueue>,
    /// WS-E: per-`Uni` EventualConsistency coalescing queue. Buffers
    /// `FireMode::EventualConsistency` after-phase fires into per-trigger
    /// buckets and flushes a single coalesced `DeferredItem` per bucket on
    /// the shared deferral tick. Shared by `Arc` into each commit's
    /// (ephemeral) `TriggerRouter`, exactly like `defer_queue`; coalesced
    /// work rides `defer_queue`'s durability, so this needs no sidecar.
    pub(crate) ec_queue: Arc<crate::api::triggers::EcQueue>,
    /// M11 background-job scheduler host. Owns the
    /// [`uni_plugin::scheduler::Scheduler`] primitive that the
    /// `uni.periodic.*` procedures register jobs against. Driver task
    /// is tracked by the shared [`Self::shutdown_handle`].
    pub(crate) scheduler_host: Arc<crate::scheduler::SchedulerHost>,
    pub(crate) shutdown_handle: Arc<ShutdownHandle>,
    /// Global registry of pre-compiled Locy rules.
    ///
    /// Cloned into every new Session. Use `db.register_rules()` to add rules
    /// globally, or `session.register_rules()` for session-scoped rules.
    pub(crate) locy_rule_registry: Arc<std::sync::RwLock<impl_locy::LocyRuleRegistry>>,
    /// Durable backing for the database-level Locy rule registry.
    ///
    /// `Some` only on the primary database inner; `None` on session, fork, and
    /// snapshot inners (set in [`Self::derived_clone`]) so those registries
    /// stay ephemeral and never write the catalog.
    pub(crate) locy_rule_persister: Option<Arc<locy_rule_catalog::LocyRulePersister>>,
    /// Timestamp when this database instance was built.
    pub(crate) start_time: Instant,
    /// Broadcast channel for commit notifications.
    pub(crate) commit_tx: tokio::sync::broadcast::Sender<Arc<notifications::CommitNotification>>,
    /// The CDC runtime that delivers [`Self::commit_tx`]'s notifications to
    /// CDC outputs. `Some` only on the primary inner: a derived (fork /
    /// snapshot) inner has its own `commit_tx`, which no CDC runtime reads.
    /// Bulk loads open their chunked mutation streams on it.
    pub(crate) cdc_runtime: Option<Arc<crate::cdc_runtime::CdcRuntime>>,
    /// Write lease configuration for multi-agent access.
    pub(crate) write_lease: Option<multi_agent::WriteLease>,
    /// The writable handle's hold on its store (lock, lease or custom
    /// provider). `None` for read-only handles, derived views and
    /// `WriteLease::Unenforced`.
    pub(crate) writer_hold: Option<Arc<writer_lock::WriterHold>>,
    /// Host plugin trust policy — signature enforcement + trust root.
    /// Consulted at every plugin-load site. Default: Disabled + empty root
    /// (accept everything, as before).
    pub(crate) plugin_trust: Arc<plugin_trust::PluginTrustConfig>,
    /// Number of currently active sessions.
    pub(crate) active_session_count: AtomicUsize,
    /// Total queries executed across all sessions.
    pub(crate) total_queries: AtomicU64,
    /// Total transactions committed across all sessions.
    pub(crate) total_commits: AtomicU64,
    /// Database-level registry of custom scalar functions.
    pub(crate) custom_functions: Arc<std::sync::RwLock<uni_query::CustomFunctionRegistry>>,
    /// The triggers that did not fire for the commits recovered from the WAL
    /// at open ([`Uni::recovery_trigger_skips`]).
    pub(crate) recovery_trigger_skips: parking_lot::Mutex<Vec<RecoveryTriggerSkip>>,
    /// DataFusion `SessionContext` template with all Cypher UDFs
    /// pre-registered. Cloned per query (O(1) Arc bump) when the executor
    /// has no custom UDFs installed, skipping the ~140 µs cost of building
    /// a fresh `SessionContext` and re-registering UDFs every call.
    ///
    /// **Safe to share** because: (a) no code path mutates the session via
    /// `.write()` outside of the cold-path custom-UDF branch in
    /// `create_datafusion_planner` (verified by grep); (b) custom UDFs are
    /// registered on a fresh, isolated `SessionContext` to avoid leaking
    /// into this template.
    pub(crate) df_session_template: Arc<datafusion::execution::context::SessionContext>,
    /// Pre-configured `Executor` template with all session-constant fields
    /// already populated (storage, config, xervo_runtime, procedure_registry,
    /// writer, df_session_template, prop_manager). Cloned per query
    /// (cheap Arc bumps + a fresh `warnings` Mutex via manual `Clone` impl),
    /// after which only per-query fields (transaction_l0, id_reservoir,
    /// custom_functions, cancellation_token) need to be set.
    ///
    /// Skips ~25 µs/query of `Executor::root` + repeated setter dispatches.
    pub(crate) executor_template: Arc<uni_query::Executor>,
    /// Fork registry — persists `catalog/fork_registry.json` and runs
    /// the create/drop 2PC. Built once during `Uni::open` and shared
    /// by the primary `UniInner` and every forked-session inner.
    pub(crate) fork_registry: Arc<uni_store::fork::ForkRegistryHandle>,
    /// Phase 2 Day 11 — number of `Transaction`s currently alive on
    /// this `UniInner`. A transaction increments at construction and
    /// decrements on `Drop` (whether committed, rolled back, or
    /// silently dropped). `Uni::drop_fork` peeks this counter via the
    /// `fork_inners` cache to surface uncommitted-tx state as a
    /// typed `UniError::ForkInflightTx` instead of letting the drop
    /// proceed and silently discard the work.
    pub(crate) inflight_tx_count: Arc<AtomicUsize>,
    /// Phase 2 Day 8 cache: same-fork-name `Session::fork(name)` calls
    /// share the same `Arc<UniInner>` so sibling sessions on the same
    /// fork see each other's commits without flushing through Lance
    /// (which would otherwise be the only synchronization point at the
    /// branch level). Held as `Weak` so the inner is reclaimed when
    /// the last session drops; `ForkBuilder::build` rebuilds on the
    /// next call. Initialized empty on the primary `UniInner`; each
    /// forked inner clones the same `Arc<DashMap>` so siblings see
    /// the registry from any direction.
    pub(crate) fork_inners: Arc<DashMap<ForkId, Weak<UniInner>>>,

    // ── Cached metrics (updated on commit, read by sync `metrics()`) ─────
    /// Cached L0 mutation count (updated after every commit).
    pub(crate) cached_l0_mutation_count: AtomicUsize,
    /// Cached L0 estimated size in bytes (updated after every commit).
    pub(crate) cached_l0_estimated_size: AtomicUsize,
    /// Cached WAL log sequence number (updated after every commit).
    pub(crate) cached_wal_lsn: AtomicU64,
    /// Temp directory guard — auto-deletes on drop. Only set for `Uni::temporary()`.
    /// Scratch-directory guard for `Uni::temporary()`, removed when the last
    /// holder drops.
    ///
    /// Shared as an `Arc` with every background task that can write into the
    /// directory, so removal is ordered by *ownership* rather than by timing.
    /// Previously this was a bare `TempDir` on `UniInner`: teardown removed the
    /// directory successfully and the auto-flush task, waking on the very same
    /// shutdown broadcast, then wrote its final-flush manifest and recreated
    /// the tree. See `ScratchDir`. Issue #167.
    pub(crate) _temp_dir: Option<Arc<ScratchDir>>,
    /// Transparent plan cache for the transaction write path.
    ///
    /// Caches the pre-rewrite logical plan keyed by query-text hash +
    /// [`PlanVersion`], so repeated `Transaction::execute` of the same statement shape
    /// (e.g. ingest `UNWIND … CREATE`) skips parse and planning. Shared db-wide
    /// via `Arc`. Forks/snapshots get a fresh empty cache in `derived_clone`
    /// because their storage layout (and thus the fork-fusion rewrite) differs.
    /// The logical-plan rewrites (`rewrite_for_fork_fusion`, `fuse_create_set`)
    /// and parameter binding still run per execution, so cached reuse is
    /// parameter-value independent.
    pub(crate) plan_cache: Arc<std::sync::Mutex<crate::api::session::PlanCache>>,
    /// The one background index-rebuild manager of this view, with its
    /// worker task.
    ///
    /// Set at build when automatic rebuilds are enabled, otherwise created on
    /// the first background rebuild. One per view matters twice over: every
    /// manager's worker loops until shutdown, so a manager per call leaked a
    /// worker per call, and every manager rewrites the same
    /// `index_rebuild_state.json` from its own task map, so two of them
    /// overwrite each other's tasks.
    pub(crate) index_rebuild: tokio::sync::OnceCell<Arc<uni_store::storage::IndexRebuildManager>>,
}

/// What a cached or prepared plan was made against.
///
/// A plan is reused only while this is unchanged. The catalog is not all of it:
/// a label may since have become a plugin's, which a plan made before would
/// still write to, and read from the graph. A function may aggregate in one
/// session only, and sessions share the plan cache of their transactions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct PlanVersion {
    schema: u32,
    /// The revision of the database's plugin registry.
    plugins: u64,
    /// The revision of the session's own; 0 without one.
    session_plugins: u64,
}

/// Capacity of the transaction-write-path plan cache (entries).
///
/// Matches the read-path [`crate::api::session`] cache (1000 entries, LFU
/// eviction). Large enough to retain every distinct ingest statement shape a
/// workload uses; raising it only helps when a session cycles through more than
/// this many *distinct* query texts.
pub(crate) const TX_PLAN_CACHE_CAPACITY: usize = 1000;

/// Write throttle pressure as a value in 0.0–1.0.
///
/// Indicates how much back-pressure the storage layer is exerting.
/// 0.0 means no throttling; 1.0 means fully throttled.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct ThrottlePressure(f64);

impl ThrottlePressure {
    /// Create a new throttle pressure value, clamped to 0.0–1.0.
    pub fn new(value: f64) -> Self {
        Self(value.clamp(0.0, 1.0))
    }

    /// The raw pressure value (0.0–1.0).
    pub fn value(&self) -> f64 {
        self.0
    }

    /// Returns `true` if any throttle pressure is active.
    pub fn is_throttled(&self) -> bool {
        self.0 > 0.0
    }
}

impl std::fmt::Display for ThrottlePressure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:.1}%", self.0 * 100.0)
    }
}

impl Default for ThrottlePressure {
    fn default() -> Self {
        Self(0.0)
    }
}

/// Snapshot of database-level metrics.
#[derive(Debug, Clone)]
pub struct DatabaseMetrics {
    /// Current L0 mutation count (cumulative since last flush).
    pub l0_mutation_count: usize,
    /// Estimated L0 buffer size in bytes.
    pub l0_estimated_size_bytes: usize,
    /// Schema version number.
    pub schema_version: u64,
    /// Time since the database instance was created.
    pub uptime: Duration,
    /// Number of currently active sessions.
    pub active_sessions: usize,
    /// Uncompacted flush generations: L0 flushes to L1 since the last
    /// compaction. The count the write throttle compares against
    /// `UniConfig::throttle`'s soft and hard limits.
    pub l1_run_count: usize,
    /// How hard the write throttle is pushing back, from `l1_run_count`:
    /// `0.0` below the soft limit, rising through the soft band, `1.0` at the
    /// hard limit (writes stall, or with compaction disabled are refused).
    /// `0.0` without a writer.
    pub write_throttle_pressure: ThrottlePressure,
    /// Writes (statements, batches, or unscoped writer calls) that waited on
    /// the write throttle since this database was opened.
    pub write_throttle_waits: u64,
    /// Total time those writes spent waiting.
    pub write_throttle_wait_time: Duration,
    /// Writes refused with [`UniError::WriteStalled`] since this database
    /// was opened.
    pub writes_stalled: u64,
    /// Current compaction status.
    pub compaction_status: uni_store::CompactionStatus,
    /// WAL size in bytes (0 until storage instrumentation).
    pub wal_size_bytes: u64,
    /// Highest WAL log sequence number that has been flushed (0 when no WAL is configured).
    pub wal_lsn: u64,
    /// Total queries executed across all sessions.
    pub total_queries: u64,
    /// Total transactions committed across all sessions.
    pub total_commits: u64,
    /// Bytes held by the storage engine's metadata cache (Lance's shared
    /// session), bounded by `UniConfig::lance_metadata_cache_bytes`. Shared
    /// with every fork of this database. `0` for a backend without one.
    pub storage_metadata_cache_bytes: u64,
    /// Bytes held by the storage engine's index cache, bounded by
    /// `UniConfig::lance_index_cache_bytes`. `0` for a backend without one.
    pub storage_index_cache_bytes: u64,
    /// Bytes of cached adjacency CSRs, leased or not, across this database,
    /// its forks and its pinned views (they share one budget). At or under
    /// [`Self::adjacency_cache_max_bytes`] whenever no running query holds a
    /// CSR; above it only by the CSRs running queries read.
    pub adjacency_cache_bytes: u64,
    /// The adjacency cache budget, `UniConfig::cache_size`.
    pub adjacency_cache_max_bytes: u64,
    /// Cached CSRs evicted to stay within the budget since the database
    /// opened.
    pub adjacency_cache_evictions: u64,
    /// CSRs built from storage since the database opened (cache misses).
    /// Rising steadily under a repeated workload means the working set does
    /// not fit the budget.
    pub adjacency_cache_warms: u64,
    /// CSRs built although each alone was larger than the whole budget
    /// (admitted for the query that needed them, evicted after).
    pub adjacency_cache_oversize_admissions: u64,
    /// Estimated bytes of edges held in the in-memory overlay that no
    /// compaction has folded into a CSR yet. Not charged to the budget.
    pub adjacency_overlay_bytes: u64,
    /// Estimated bytes of deleted-edge history kept for pinned readers. Not
    /// charged to the budget.
    pub adjacency_shadow_bytes: u64,
    /// Estimated bytes held by the property cache, bounded by
    /// `UniConfig::cache_size`.
    pub property_cache_bytes: u64,
}

/// Main entry point for Uni embedded database.
///
/// `Uni` is the lifecycle and admin handle. All data access goes through
/// [`Session`](session::Session) (reads) and [`Transaction`](transaction::Transaction) (writes).
///
/// # Examples
///
/// ```no_run
/// use uni_db::Uni;
///
/// #[tokio::main]
/// async fn main() -> Result<(), uni_db::UniError> {
///     let db = Uni::open("./my_db").build().await?;
///
///     // All data access goes through sessions
///     let session = db.session();
///     let results = session.query("MATCH (n) RETURN count(n)").await?;
///     println!("Count: {:?}", results);
///     Ok(())
/// }
/// ```
pub struct Uni {
    pub(crate) inner: Arc<UniInner>,
}

// No Deref<Target = UniInner> — Uni is an opaque handle.
// All field access goes through `self.inner.field` explicitly.

/// Build the cached `Arc<Executor>` template held on `UniInner`.
///
/// Populates every session-constant field on `Executor` so each query can
/// clone this template (cheap Arc bumps + a fresh `warnings` Mutex via the
/// manual `Clone` impl) instead of running `Executor::root` + six setters.
#[allow(clippy::too_many_arguments)]
fn build_executor_template(
    storage: Arc<StorageManager>,
    config: UniConfig,
    writer: Option<Arc<uni_store::runtime::writer::Writer>>,
    l0_manager: Option<Arc<uni_store::runtime::l0_manager::L0Manager>>,
    xervo_runtime: Option<Arc<ModelRuntime>>,
    procedure_registry: Arc<uni_query::ProcedureRegistry>,
    properties: Arc<PropertyManager>,
    df_session_template: Arc<datafusion::execution::context::SessionContext>,
) -> Arc<uni_query::Executor> {
    let mut e = uni_query::Executor::root(storage);
    e.set_config(config);
    e.set_xervo_runtime(xervo_runtime);
    e.set_procedure_registry(procedure_registry);
    if let Some(w) = writer {
        e.set_writer(w);
    }
    // Only reachable when there is no writer; `get_context` prefers the writer's
    // manager. This is what keeps a read-only open's WAL-replayed L0 visible.
    if let Some(m) = l0_manager {
        e.set_l0_manager(m);
    }
    e.set_prop_manager(properties);
    e.set_df_session_template(df_session_template);
    Arc::new(e)
}

/// A storage-layer error as a `UniError`: a typed error the storage layer
/// raised (wrapped in `anyhow`) keeps its variant, anything else is internal.
pub(crate) fn storage_error(e: anyhow::Error) -> UniError {
    match e.downcast::<UniError>() {
        Ok(typed) => typed,
        Err(e) => UniError::Internal(e),
    }
}

impl UniInner {
    /// Whether this handle (or the read-only handle a fork was opened from)
    /// writes nothing. A fork of a read-only handle has a writer of its own,
    /// whose commits its fence refuses.
    pub(crate) fn is_read_only(&self) -> bool {
        self.writer.is_none() || self.storage.write_fence().is_read_only()
    }

    /// Copy a label's rows from the main vertex table into its label table
    /// right after the label entered the live catalog (#304).
    ///
    /// Goes through the writer when there is one, so flushes that read the
    /// schema before the declaration are waited out first; see
    /// `Writer::backfill_declared_label`.
    ///
    /// # Errors
    ///
    /// Propagates the barrier's and the backfill's failures.
    pub(crate) async fn backfill_declared_label(&self, label: &str) -> anyhow::Result<usize> {
        match &self.writer {
            Some(writer) => writer.backfill_declared_label(label).await,
            None => self.storage.backfill_declared_label(label).await,
        }
    }

    /// This view's background index-rebuild manager, created with its worker
    /// on first use.
    ///
    /// # Errors
    ///
    /// Fails if a new manager cannot load the persisted rebuild state.
    pub(crate) async fn index_rebuild_manager(
        &self,
    ) -> Result<Arc<uni_store::storage::IndexRebuildManager>> {
        self.index_rebuild
            .get_or_try_init(|| async {
                let manager = Arc::new(
                    uni_store::storage::IndexRebuildManager::new(
                        self.storage.clone(),
                        self.schema.clone(),
                        self.config.index_rebuild.clone(),
                    )
                    .await
                    .map_err(UniError::Internal)?,
                );
                let handle =
                    Arc::clone(&manager).start_background_worker(self.shutdown_handle.subscribe());
                track_task_with_scratch_claim(
                    &self.shutdown_handle,
                    self._temp_dir.as_ref(),
                    handle,
                );
                Ok(manager)
            })
            .await
            .cloned()
    }

    /// What judges the statements of a caller running with `plugins`: the
    /// policies of the instance registry, over the current catalog.
    pub(crate) fn judge(&self, plugins: uni_query::PluginContext) -> uni_query::authz::Judge {
        uni_query::authz::Judge::new(plugins, Some(self.schema.schema()))
    }

    /// Build a [`uni_bulk::BulkBackend`] handle bundle from this inner's
    /// fields for the bulk-write driver (`bulk_writer`/`appender`).
    pub(crate) fn bulk_backend(self: &Arc<Self>) -> uni_bulk::BulkBackend {
        uni_bulk::BulkBackend {
            storage: self.storage.clone(),
            writer: self.writer.clone(),
            schema: self.schema.clone(),
            shutdown: self.shutdown_handle.clone(),
            config: self.config.clone(),
            // The view's one manager, so a deferred rebuild after a bulk load
            // does not start a worker of its own. Weak: the backend must not
            // keep the database alive.
            rebuild_manager: Some({
                let inner = Arc::downgrade(self);
                Arc::new(move || {
                    let inner = inner.clone();
                    Box::pin(async move {
                        let inner = inner
                            .upgrade()
                            .ok_or_else(|| anyhow::anyhow!("the database was dropped"))?;
                        inner
                            .index_rebuild_manager()
                            .await
                            .map_err(anyhow::Error::from)
                    })
                })
            }),
            // A re-drive publishes into the database directory, so it holds
            // the scratch-directory claim, as every tracked writer does.
            track_task: Some({
                let shutdown = Arc::clone(&self.shutdown_handle);
                let scratch = self._temp_dir.clone();
                Arc::new(move |handle| {
                    track_task_with_scratch_claim(&shutdown, scratch.as_ref(), handle);
                })
            }),
            // Weak, like `rebuild_manager`: the backend must not keep the
            // database alive.
            events: Some(Arc::new(bulk_events::DbBulkEventSink::new(self))),
            // Set by the transaction whose principal the load acts for.
            authorize: None,
        }
    }

    /// Build a derived `UniInner` that shares most of `self`'s state but
    /// swaps in a different storage view (a pinned snapshot or a fork
    /// branch).
    ///
    /// The five arguments are the only fields that differ between a
    /// snapshot/fork inner and `self`: `storage`, `schema`, `properties`,
    /// `writer`, `locy_rule_registry`, and the `executor_template` built
    /// from them. Everything else is either cloned from `self` (registries,
    /// trust config, fork bookkeeping, …) or reset fresh per the spec's
    /// per-view isolation contract (cancellation token, broadcast channel,
    /// metrics counters). Used by both [`Self::at_snapshot`] and
    /// [`Self::at_fork`] so a new field is added in exactly one place.
    #[allow(clippy::too_many_arguments)]
    fn derived_clone(
        &self,
        storage: Arc<StorageManager>,
        schema: Arc<SchemaManager>,
        properties: Arc<PropertyManager>,
        writer: Option<Arc<Writer>>,
        l0_manager: Option<Arc<uni_store::runtime::l0_manager::L0Manager>>,
        locy_rule_registry: Arc<std::sync::RwLock<impl_locy::LocyRuleRegistry>>,
        executor_template: Arc<uni_query::Executor>,
    ) -> UniInner {
        let (commit_tx, _) = tokio::sync::broadcast::channel(self.config.commit_channel_capacity);
        UniInner {
            storage,
            schema,
            properties,
            writer,
            uri: self.uri.clone(),
            l0_manager,
            // A derived (snapshot/fork) inner keeps the parent's allocator
            // handle so a nested fork can still read its HWM (#169).
            id_allocator: self.id_allocator.clone(),
            xervo_runtime: self.xervo_runtime.clone(),
            config: self.config.clone(),
            procedure_registry: self.procedure_registry.clone(),
            plugin_registry: self.plugin_registry.clone(),
            plugins: self.plugins.clone(),
            plugin_admin: Arc::clone(&self.plugin_admin),
            owns_plugins: false,
            defer_queue: self.defer_queue.clone(),
            ec_queue: self.ec_queue.clone(),
            scheduler_host: Arc::clone(&self.scheduler_host),
            // Derived from the parent's, so the parent's shutdown (and `Drop for
            // Uni`) signals, counts, and waits for the tasks this view starts:
            // they write the same directory. Released when this inner drops.
            shutdown_handle: Arc::new(self.shutdown_handle.derive()),
            locy_rule_registry,
            // Fork/snapshot inners must not persist rule mutations: keep them
            // ephemeral so a fork's registrations never touch the primary
            // catalog.
            locy_rule_persister: None,
            start_time: Instant::now(),
            commit_tx,
            // No CDC runtime reads a derived inner's `commit_tx`.
            cdc_runtime: None,
            write_lease: None,
            writer_hold: None,
            plugin_trust: self.plugin_trust.clone(),
            active_session_count: AtomicUsize::new(0),
            total_queries: AtomicU64::new(0),
            total_commits: AtomicU64::new(0),
            custom_functions: self.custom_functions.clone(),
            // Recovery runs on the primary only.
            recovery_trigger_skips: parking_lot::Mutex::new(Vec::new()),
            df_session_template: self.df_session_template.clone(),
            executor_template,
            fork_registry: self.fork_registry.clone(),
            fork_inners: self.fork_inners.clone(),
            inflight_tx_count: Arc::new(AtomicUsize::new(0)),
            cached_l0_mutation_count: AtomicUsize::new(0),
            cached_l0_estimated_size: AtomicUsize::new(0),
            cached_wal_lsn: AtomicU64::new(0),
            _temp_dir: None,
            // Fork/snapshot inners read a different storage layout, so they
            // must not reuse the primary's cached (fork-fusion-shaped) plans.
            plan_cache: Arc::new(std::sync::Mutex::new(crate::api::session::PlanCache::new(
                TX_PLAN_CACHE_CAPACITY,
            ))),
            // A different storage view rebuilds into different datasets.
            index_rebuild: tokio::sync::OnceCell::new(),
        }
    }

    /// Open a point-in-time view of the database at the given snapshot.
    ///
    /// Returns a new `UniInner` that is pinned to the specified snapshot state.
    /// The returned instance is read-only.
    pub(crate) async fn at_snapshot(&self, snapshot_id: &str) -> Result<UniInner> {
        // The view takes the catalog, the tables and the labels one by one.
        // Checked at the end, so that they are of one state.
        let state = self.storage.store_states().settled().await?;
        let manifest = self
            .storage
            .snapshot_manager()
            .load_snapshot_if_present(snapshot_id)
            .await
            .map_err(UniError::Internal)?
            .ok_or_else(|| UniError::SnapshotNotFound {
                snapshot_id: snapshot_id.to_owned(),
            })?;

        // The snapshot's tables may hold edge rows a later endpoint
        // verification never read (compaction can drop them from the live
        // tables), so plans over it distrust verifications newer than it. A
        // private copy of the schema: this view is read-only.
        let schema = self
            .schema
            .with_overlay(&uni_common::core::fork::SchemaDelta::empty());
        // An explicit snapshot reads its tables at the versions its restore
        // point tagged; a flush manifest has none and reads the live tables
        // under its version ceiling.
        let restore_point = self
            .storage
            .snapshot_manager()
            .load_restore_point(snapshot_id)
            .await
            .map_err(UniError::Internal)?;
        // Those versions have the columns the catalog named then: a property
        // renamed, dropped or retyped since is read as it was.
        let then = restore_point
            .as_ref()
            .and_then(|point| point.catalog.as_ref())
            .and_then(|then| self.schema.schema().as_of(then));
        if let Some(then) = then {
            schema.replace_schema(then);
        }
        schema
            .distrust_verifications_after(manifest.created_at)
            .map_err(UniError::Internal)?;
        let pinned_storage = Arc::new(match &restore_point {
            Some(point) => {
                self.storage
                    .pinned_at_restore_point(manifest, &point.tables, Arc::clone(&schema))
            }
            None => self.storage.pinned(manifest),
        });
        if !pinned_storage.history_is_whole() {
            // A flush manifest is read from the live tables, and semantic
            // compaction has since merged the rows it would read.
            return Err(UniError::InvalidArgument {
                arg: "snapshot_id".to_string(),
                message: format!(
                    "snapshot '{snapshot_id}' was written by a flush, not taken with \
                     create_snapshot, and compaction, or the declaration of a property, \
                     has since changed the history it needs; only explicit snapshots \
                     stay readable after that"
                ),
            });
        }
        // The copied VID-to-labels index holds the live labels; traversals
        // filter target labels through it.
        pinned_storage
            .rewind_vid_labels_index_to_pin(&self.storage)
            .await
            .map_err(UniError::Internal)?;
        state.check()?;

        let prop_manager = Arc::new(PropertyManager::with_plugin_registry(
            pinned_storage.clone(),
            schema.clone(),
            self.properties.cache_size(),
            self.plugin_registry.clone(),
        ));

        // Both `None`s below are load-bearing, not oversight. `create_snapshot`
        // flushes before pinning, so a pinned view's rows are entirely in L1 and
        // the live L0 holds only post-snapshot writes that MUST stay invisible
        // here. Do not "fix" these to the live L0 — see the detached-L0 guard in
        // `ProjectionBuilder::build`, which exempts exactly this case.
        let executor_template = build_executor_template(
            pinned_storage.clone(),
            self.config.clone(),
            None,
            None,
            self.xervo_runtime.clone(),
            self.procedure_registry.clone(),
            prop_manager.clone(),
            self.df_session_template.clone(),
        );
        Ok(self.derived_clone(
            pinned_storage,
            schema,
            prop_manager,
            None,
            None,
            Arc::new(std::sync::RwLock::new(
                impl_locy::LocyRuleRegistry::default(),
            )),
            executor_template,
        ))
    }

    /// Construct a fork-scoped clone of this `UniInner`.
    ///
    /// Mirror of [`Self::at_snapshot`] for forks: the returned inner
    /// reads through the fork's Lance branches via `base_paths`, and
    /// its schema is `primary_schema ⊕ overlay`. In Phase 1 the writer
    /// is `None` — fork-scoped writes are gated at the API layer in
    /// `Session::tx`. Phase 2 will populate `writer` once L0 routing
    /// lands.
    ///
    /// The cancellation token, broadcast channel, and metrics are all
    /// fresh per the spec §4.3–4.6 contract: a forked session has
    /// per-fork notifications, hooks, params, and metrics. The Locy
    /// rule registry is a deep clone of primary's so rule registration
    /// on a forked session does not leak to primary.
    ///
    /// `vertices_at_fork_point` is the version of the parent's main vertex
    /// table that a fork created just now was branched at, and `None` for one
    /// that is opened again.
    ///
    /// Also returns the bulk loads on this fork that recovery completed and
    /// whose events are still to be delivered: hand them to
    /// `bulk_events::deliver_recovered_loads` once the inner is shared.
    pub(crate) async fn at_fork(
        &self,
        scope: Arc<uni_store::fork::ForkScope>,
        vertices_at_fork_point: Option<u64>,
    ) -> Result<(
        UniInner,
        Vec<uni_bulk::RecoveredLoad>,
        Vec<wal_recovery::RecoveredCommit>,
    )> {
        // Phase 3 (nested forks): `self` may itself be a fork-scoped
        // UniInner, in which case `self.schema` already encodes
        // `primary ⊕ parent_overlay`. Layering the child's overlay on
        // top here gives `primary ⊕ parent_overlay ⊕ child_overlay`
        // without any explicit chain walk — `with_overlay` clones the
        // current manager's view into a fresh merged snapshot
        // (`schema.rs:929-966`), so each level produces its own frozen
        // snapshot at session-open time. Additions made on the parent
        // *after* the child was created stay isolated from the child by
        // construction, which matches the spec's fork-point snapshot
        // isolation.
        let merged_schema = self.schema.with_overlay(&scope.overlay());
        self.plugin_registry.watch_schema(&merged_schema);
        // A NOT NULL property declared after this fork was created may lack a
        // value on rows the fork already holds; the view records it nullable.
        relax_post_fork_not_null(&scope, &merged_schema);
        // A verification of declared endpoints that started after this fork
        // was created never read the fork's base data, so it must not narrow
        // the fork's plans. A nested fork inherits its ancestors' bases too,
        // which were created earlier still, so it trusts no verification at
        // all -- only types enforced since creation.
        let fork_info = scope.fork_info();
        let trusted_since = if fork_info.parent_fork_id.is_some() {
            chrono::DateTime::<chrono::Utc>::MIN_UTC
        } else {
            fork_info.created_at
        };
        merged_schema
            .distrust_verifications_after(trusted_since)
            .map_err(UniError::Internal)?;
        if self.is_read_only() {
            read_post_fork_labels_schemaless(&scope, &merged_schema);
        }
        let forked_storage = Arc::new(
            self.storage
                .at_fork_with_schema(scope.clone(), merged_schema.clone()),
        );

        // Complete a bulk load on this fork that passed its commit point but
        // whose publish was interrupted, before anything reads the fork: its
        // marker lives in the fork's catalog namespace, which the primary's
        // open never looks at. A no-op when no marker is present. Its events
        // are delivered as an ordinary fork load's are (triggers; a fork has
        // no CDC), by the caller.
        // Skipped on a read-only database (no primary writer), which writes
        // nothing: a writable open completes the load.
        let recovered_loads = if !self.is_read_only() {
            uni_bulk::recover_interrupted_bulk_load(&forked_storage)
                .await
                .map_err(UniError::Internal)?
        } else {
            Default::default()
        };

        // A fork that is opened again may have been made by an older release or
        // at another path; one created just now was not. A read-only handle
        // corrects nothing, and its searches say what does.
        if vertices_at_fork_point.is_none() {
            if !self.is_read_only() {
                fork_check::repair_inherited_indexes(&fork_info, &self.storage).await;
            }
            fork_check::warn_of_a_copy(&fork_info, &self.storage).await;
        }

        // The fork's view of its vertices' labels began as a copy of the
        // parent's, which has none of the vertices the fork flushed in an
        // earlier session or that were recovered just now, and has those the
        // parent wrote since the fork point, under the same ids. The copy was
        // taken above, and a flush or a load commits before it changes the
        // parent's, so if the parent's table is still where the fork branched
        // off the copy is what the fork holds.
        let as_branched = vertices_at_fork_point.is_some()
            && self
                .storage
                .main_vertex_version()
                .await
                .map_err(UniError::Internal)?
                == vertices_at_fork_point;
        if !as_branched {
            forked_storage
                .follow_fork_point(&self.storage)
                .await
                .map_err(UniError::Internal)?;
        }

        let prop_manager = Arc::new(PropertyManager::with_plugin_registry(
            forked_storage.clone(),
            merged_schema.clone(),
            self.properties.cache_size(),
            self.plugin_registry.clone(),
        ));

        // Deep-copy the rule registry so fork-local rule registrations
        // do not bleed into primary. Mirrors today's `Session::clone`
        // semantics for `rule_registry` (`session.rs:189`).
        let rule_registry = {
            let primary = self
                .locy_rule_registry
                .read()
                .map_err(|e| UniError::Internal(anyhow::anyhow!("rule_registry poisoned: {e}")))?;
            Arc::new(std::sync::RwLock::new(primary.clone()))
        };

        // Phase 2 Day 4: build a fork-scoped Writer so that
        // `forked.tx().commit()` can land mutations on the fork's
        // branches. The Writer uses a per-fork IdAllocator (Day 3),
        // a per-fork WAL stream (Day 5), and the fork-scoped storage's
        // BranchedBackend (Day 2). User writes are still gated at
        // `Session::tx()` until Day 7.
        // The fork's own latest snapshot, recorded at each fork flush under
        // `catalog/forks/{fork_id}/latest`. `None` for a fork that never
        // flushed.
        let mut fork_latest_snapshot = forked_storage
            .snapshot_manager()
            .load_latest_snapshot()
            .await
            .map_err(UniError::Internal)?;
        if fork_latest_snapshot.is_none() {
            // A fork that never flushed has no manifest; one whose pointer a
            // power loss emptied has, and resumes from its newest, as the
            // primary's open does.
            fork_latest_snapshot = forked_storage
                .snapshot_manager()
                .newest_snapshot()
                .await
                .map_err(UniError::Internal)?;
            if let Some(manifest) = &fork_latest_snapshot {
                tracing::warn!(
                    fork_id = %scope.fork_id(),
                    snapshot_id = %manifest.snapshot_id,
                    "the fork's `latest` pointer is missing; resuming from its newest manifest"
                );
            }
        }
        // The fork's MVCC version floor: above the parent's fork-point HWM, so
        // in-tx fork reads see inherited rows, AND above every version the
        // fork itself already flushed, exactly as primary's open resumes from
        // its snapshot's HWM. WAL replay below only advances the counter past
        // the *unflushed* writes; starting at the fork point instead let a
        // reopened fork stamp a write at or below a version it had already
        // flushed, so a delete of a flushed edge lost to the older insert.
        let fork_start_version = fork_latest_snapshot
            .as_ref()
            .map_or(0, |s| s.version_high_water_mark + 1)
            .max(scope.fork_info().fork_point_version_hwm);
        let forked_writer = uni_store::fork::writer_factory::new_for_fork(
            forked_storage.clone(),
            merged_schema.clone(),
            &scope.fork_id(),
            fork_start_version,
            self.config.clone(),
        )
        .await
        .map_err(UniError::Internal)?;
        // As on the primary, before replay: without it every fork write to a
        // label with an auto-embedding index failed with "runtime not
        // configured", though reads on the same fork session had the runtime.
        if let Some(runtime) = &self.xervo_runtime {
            forked_writer
                .set_xervo_runtime(runtime.clone())
                .map_err(UniError::Internal)?;
        }
        forked_writer
            .set_generated_columns(Arc::new(
                uni_query::query::generated_columns::GeneratedColumnEvaluator::new(
                    Arc::clone(&self.plugin_registry),
                    Arc::clone(&self.custom_functions),
                ),
            ))
            .map_err(UniError::Internal)?;

        // Phase 2 Day 6: replay any persisted WAL entries for this
        // fork into the freshly-built L0. Without this, a process
        // restart would silently drop committed-but-not-yet-flushed
        // fork mutations.
        //
        // Gate replay on the fork's own persisted `wal_high_water_mark`
        // (review M2). The fork-scoped SnapshotManager (review C1) records
        // it at each fork flush under `catalog/forks/{fork_id}/latest`; a
        // crash between the durable branch write and complete WAL truncation
        // would otherwise replay already-flushed segments from 0 and
        // double-apply them. A fork that has never flushed (or a pre-fix
        // on-disk fork) has no per-fork snapshot, so we fall back to 0 —
        // correct, since nothing has been moved out of the WAL yet.
        let fork_wal_hwm = fork_latest_snapshot
            .as_ref()
            .map_or(0, |s| s.wal_high_water_mark);
        let forked_writer_arc = Arc::new(forked_writer);
        // Commits the fork's WAL holds that the crashed process never
        // announced are announced by the caller, as recovered loads are.
        let (replayed, recovered_commits) = wal_recovery::replay_wal(
            &forked_writer_arc,
            &forked_storage,
            &prop_manager,
            &self.plugin_registry,
            &self.custom_functions,
            fork_wal_hwm,
            // A read-only handle announces nothing, as on the primary.
            !self.is_read_only(),
        )
        .await?;
        if !self.is_read_only() {
            forked_writer_arc
                .set_aside_torn_wal_tail()
                .await
                .map_err(UniError::Internal)?;
        }
        if replayed > 0 {
            // As on the primary: the replayed ids may lie above what the
            // allocator's file and the fork's manifest record.
            forked_writer_arc.raise_id_floor_from_l0().await;
        }
        // Replay re-resolves edge types by name and may intern a schemaless
        // one the overlay never recorded (a crash between the commit and its
        // overlay write). Record it now, before a flush can move its edges
        // into `deltas_{type}_*` where only the name finds them. Skipped on a
        // read-only database (no primary writer), which persists nothing.
        if !self.is_read_only() {
            crate::api::fork::record_fork_schemaless_edge_types(&scope, &merged_schema)
                .await
                .map_err(UniError::Internal)?;
        }
        // A label primary declared after this fork was created arrives in the
        // merged schema, so this view reads it from its label table. But the
        // fork's rows of it were written while it was schemaless, into the
        // fork's branch of the main table only: primary's declaration
        // backfilled primary's label table, never the fork's. Copy them now,
        // as the declaration would have. See `migrate_post_fork_labels`.
        if !self.is_read_only() {
            migrate_post_fork_labels(&scope, &merged_schema, &forked_writer_arc)
                .await
                .map_err(UniError::Internal)?;
        }
        promote_post_fork_properties(
            &scope,
            &merged_schema,
            &forked_writer_arc,
            !self.is_read_only(),
        )
        .await
        .map_err(UniError::Internal)?;
        // Rows of vertices under labels they have left, which the fork took over
        // from a primary not mended yet or wrote itself. A fork made just now
        // took over mended ones.
        #[cfg(feature = "lance-backend")]
        if !self.is_read_only() && vertices_at_fork_point.is_none() {
            forked_storage
                .repair_fork_rows(&fork_info.parent_snapshot_id)
                .await
                .map_err(UniError::Internal)?;
        }
        // The fork's catalog view is never saved, so a downgrade stays in it.
        forked_writer_arc
            .distrust_conformance_after_unmarked_writes(false)
            .await
            .map_err(UniError::Internal)?;
        // As on the primary: a fork load completed by recovery above has its
        // edges' declared endpoints checked once the fork's WAL is replayed.
        uni_bulk::check_recovered_bulk_endpoints(
            &forked_storage,
            &forked_writer_arc,
            !self.is_read_only(),
        )
        .await
        .map_err(UniError::Internal)?;
        if !self.is_read_only() {
            forked_writer_arc
                .prepare_edge_keys()
                .await
                .map_err(UniError::Internal)?;
        }
        if replayed > 0 {
            tracing::info!(
                fork_id = %scope.fork_id(),
                replayed,
                "fork WAL replay restored persisted mutations into L0"
            );
        }

        let executor_template = build_executor_template(
            forked_storage.clone(),
            self.config.clone(),
            Some(forked_writer_arc.clone()),
            Some(Arc::clone(&forked_writer_arc.l0_manager)),
            self.xervo_runtime.clone(),
            self.procedure_registry.clone(),
            prop_manager.clone(),
            self.df_session_template.clone(),
        );
        Ok((
            self.derived_clone(
                forked_storage,
                merged_schema,
                prop_manager,
                Some(Arc::clone(&forked_writer_arc)),
                Some(Arc::clone(&forked_writer_arc.l0_manager)),
                rule_registry,
                executor_template,
            ),
            recovered_loads,
            recovered_commits,
        ))
    }
}

/// Whether the WAL still holds every commit this store ever made: its oldest
/// segment is LSN 1, the first a fresh log assigns.
///
/// Only a published flush truncates the WAL, deleting the segments at or below
/// its mark, so a store with no manifest whose log still starts at LSN 1 has
/// lost nothing to truncation. A store whose manifests were lost after a flush
/// (issue #72) has had its oldest segments truncated and fails this. So does a
/// fresh store whose very first WAL write failed (that LSN is consumed but no
/// segment holds it): it is refused as before, conservatively.
///
/// # Errors
///
/// The WAL could not be listed or read.
async fn wal_holds_every_commit(wal: &WriteAheadLog) -> Result<bool> {
    let replay = wal
        .replay_segments_since(0)
        .await
        .map_err(UniError::Internal)?;
    Ok(replay.segments.first().is_some_and(|s| s.lsn == 1))
}

/// Labels primary declared after `scope`'s fork was created whose table the
/// fork has no branch of.
///
/// Rows of a schemaless label live only in the main vertex table. Declaring
/// the label on primary backfills primary's label table (#304) and adds the
/// label to the schema every fork merges on open, so a reopened fork reads the
/// label from its label table -- where the fork has no rows: they are in its
/// branch of the main table, and its label table is unbranched (it reads
/// empty). A label whose table the fork has a branch of was declared when the
/// fork's rows of it were flushed, or was backfilled already.
///
/// Only labels created after the fork are considered, so an open does not
/// scan the main table for every declared label. A catalog saved before
/// labels carried `created_at` loads them as created now, which only costs
/// an idempotent backfill.
fn labels_awaiting_fork_backfill(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::Schema,
) -> Vec<String> {
    let created = scope.fork_info().created_at;
    schema
        .labels
        .iter()
        .filter(|(_, meta)| {
            matches!(
                meta.state,
                uni_common::core::schema::SchemaElementState::Active
            ) && meta.created_at >= created
        })
        .map(|(name, _)| name.clone())
        .filter(|name| {
            scope
                .branch_for(&uni_store::backend::table_names::vertex_table_name(name))
                .is_none()
        })
        .collect()
}

/// Backfill a writable fork's label tables for the labels
/// [`labels_awaiting_fork_backfill`] names.
///
/// Copies the fork's rows from its fused view of the main table into its
/// branch of the label table, exactly as the declaration does on primary.
/// The backfill is idempotent and appends only, so it is fork-safe: the
/// writes land on a private branch tip (`BranchedBackend::ensure_branch_for_new`
/// starts it empty even though primary's table already has rows), never on
/// main, so no primary row written after the fork point leaks in.
///
/// # Errors
///
/// Propagates the backfill's failures.
async fn migrate_post_fork_labels(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::SchemaManager,
    writer: &uni_store::runtime::writer::Writer,
) -> anyhow::Result<()> {
    for label in labels_awaiting_fork_backfill(scope, &schema.schema()) {
        let copied = writer.backfill_declared_label(&label).await?;
        if copied > 0 {
            tracing::info!(
                fork_id = %scope.fork_id(),
                label,
                copied,
                "backfilled a fork's rows of a label primary declared after the fork"
            );
        }
    }
    Ok(())
}

/// Give a fork its own values of the properties its parent declared after the
/// fork was created.
///
/// The declaration gave the fork's branches the typed columns and left the
/// fork's values where undeclared ones are, so a reopened fork read null for
/// `n.p` while `properties(n)` had the value. The values move into the columns
/// here; a property with a value that its declared type cannot hold, or any
/// on a read-only handle, is undeclared in the view of the fork instead, which
/// then reads it as a session does that was open before the declaration. See
/// `StorageManager::promote_on_fork`.
///
/// "After the fork" is told as in [`relax_post_fork_not_null`].
///
/// # Errors
///
/// Propagates the failures of the promotion.
async fn promote_post_fork_properties(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::SchemaManager,
    writer: &uni_store::runtime::writer::Writer,
    write: bool,
) -> anyhow::Result<()> {
    let since = scope.fork_info().schema_version_at_creation;
    let current = schema.schema();
    let mut view: Option<uni_common::core::schema::Schema> = None;
    for (entity, props) in &current.properties {
        let declared: Vec<(String, uni_common::DataType)> = props
            .iter()
            .filter(|(name, meta)| {
                meta.added_in >= since && !uni_common::core::schema::is_derived_property_name(name)
            })
            .map(|(name, meta)| (name.clone(), meta.r#type.clone()))
            .collect();
        if declared.is_empty() {
            continue;
        }
        let undeclared = writer
            .storage
            .promote_on_fork(entity, &declared, &writer.committed_l0_context(), write)
            .await?;
        for property in &undeclared {
            view.get_or_insert_with(|| (*current).clone())
                .undeclare_in_view(entity, property);
            tracing::info!(
                fork_id = %scope.fork_id(),
                entity,
                property,
                "this fork reads a property that primary declared after the fork as undeclared"
            );
        }
    }
    if let Some(view) = view {
        schema.replace_schema(view);
    }
    Ok(())
}

/// Record nullable, in a fork's merged view, every `NOT NULL` property its
/// parent declared after the fork was created.
///
/// Primary stores a `NOT NULL` declared over its own populated label or edge
/// type nullable (`StorageManager::new_property_nullability`), but it counts
/// only its own rows: a fork holding rows of the entity without the value
/// (schemaless rows written before the declaration, flushed or still in the
/// fork's WAL) saw the declaration as `NOT NULL`, and its next flush failed on
/// the non-nullable column, for good. The fork's view, never saved, holds the
/// property nullable instead.
///
/// The fork's own writes are not held to it either (`required_for_writes` is
/// cleared in the view), unlike primary's writes after a populated
/// declaration: the fork did not declare it, it was created under a schema
/// without it, and its rows of the entity written before the declaration
/// (which primary cannot count) are indistinguishable from those written
/// after. The constraint binds where the parent's data is written: promoting
/// such a row to primary is refused by primary's own check. A `NOT NULL`
/// primary declared before the fork was created is inherited and enforced on
/// the fork's writes. A property the fork
/// declared itself (`SchemaDelta::added_properties`) keeps its declaration:
/// the fork's own populated check applied to it. "After the fork" is
/// `PropertyMeta::added_in` at or above `ForkInfo::schema_version_at_creation`
/// (`added_in` is the version before the declaring DDL's bump).
fn relax_post_fork_not_null(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::SchemaManager,
) {
    let since = scope.fork_info().schema_version_at_creation;
    let overlay = scope.overlay();
    let current = schema.schema();
    let mut view = (*current).clone();
    let mut relaxed: Vec<String> = Vec::new();
    for (entity, props) in &mut view.properties {
        for (name, meta) in props.iter_mut() {
            let fork_local = overlay
                .added_properties
                .iter()
                .any(|a| &a.owner == entity && &a.property == name);
            if meta.required_on_write() && meta.added_in >= since && !fork_local {
                meta.nullable = true;
                meta.required_for_writes = false;
                relaxed.push(format!("{entity}.{name}"));
            }
        }
    }
    if relaxed.is_empty() {
        return;
    }
    schema.replace_schema(view);
    tracing::info!(
        fork_id = %scope.fork_id(),
        properties = ?relaxed,
        "fork view records NOT NULL properties declared after the fork as nullable"
    );
}

/// Leave the labels [`labels_awaiting_fork_backfill`] names out of a
/// read-only fork view's schema.
///
/// A read-only view writes nothing, so it cannot backfill them; read as
/// declared, it would find their label tables empty. Left undeclared, they are
/// read as schemaless labels are -- from the main table and L0, by label name
/// -- which is where every row this fork has of them is. The schema is the
/// view's own merged copy, never saved.
fn read_post_fork_labels_schemaless(
    scope: &uni_store::fork::ForkScope,
    schema: &uni_common::core::schema::SchemaManager,
) {
    let current = schema.schema();
    let pending = labels_awaiting_fork_backfill(scope, &current);
    if pending.is_empty() {
        return;
    }
    let mut view = (*current).clone();
    for label in &pending {
        view.labels.remove(label);
        view.properties.remove(label);
    }
    view.indexes
        .retain(|i| !pending.iter().any(|l| l == i.label()));
    view.constraints.retain(|c| {
        !matches!(&c.target,
            uni_common::core::schema::ConstraintTarget::Label(l) if pending.contains(l))
    });
    schema.replace_schema(view);
    tracing::info!(
        fork_id = %scope.fork_id(),
        labels = ?pending,
        "read-only fork view reads labels primary declared after the fork as schemaless \
         until a writable open backfills them"
    );
}

impl Uni {
    /// Borrow this instance's background-job scheduler host.
    ///
    /// The host owns a [`uni_plugin::scheduler::Scheduler`] primitive
    /// driven by a tokio loop spawned at `Uni::build` time. The
    /// preferred Rust entry point is [`Uni::periodic_schedule`], which
    /// routes through the host's `SchedulerControl` impl so the
    /// schedule kind is captured by the durable persistence backend
    /// and survives restart:
    ///
    /// ```no_run
    /// # async fn ex(db: uni_db::Uni) {
    /// use std::time::Duration;
    /// use uni_plugin::QName;
    /// use uni_plugin::traits::background::Schedule;
    ///
    /// db.periodic_schedule(
    ///     QName::new("myorg", "nightly"),
    ///     Schedule::Periodic(Duration::from_secs(86_400)),
    /// );
    /// # }
    /// ```
    ///
    /// The job's [`BackgroundJobProvider`](
    /// uni_plugin::traits::background::BackgroundJobProvider) must
    /// have been registered into the [`uni_plugin::PluginRegistry`]
    /// (via `PluginRegistrar::background_job`) before its qname can
    /// be scheduled; a name nobody provides is refused.
    #[must_use]
    pub fn scheduler_host(&self) -> &Arc<crate::scheduler::SchedulerHost> {
        &self.inner.scheduler_host
    }

    /// Register a background job to fire on `schedule`.
    ///
    /// This is the Rust analogue of `CALL uni.periodic.schedule(...)`
    /// — the Cypher wrapper procedure registers via this same path.
    /// The job's [`BackgroundJobProvider`](
    /// uni_plugin::traits::background::BackgroundJobProvider) must
    /// already be registered in the [`uni_plugin::PluginRegistry`]
    /// (via `PluginRegistrar::background_job` during plugin
    /// registration). The provider is found by the name as written, wherever
    /// `id` is split into namespace and local part.
    ///
    /// # Errors
    ///
    /// [`UniError::InvalidArgument`] when no provider has the name, and an
    /// error if the schedule could not be made durable. The job is not
    /// scheduled then; one that already was keeps its schedule.
    pub fn periodic_schedule(
        &self,
        id: uni_plugin::QName,
        schedule: uni_plugin::traits::background::Schedule,
    ) -> Result<()> {
        // Route through the `SchedulerHost`'s `SchedulerControl` impl
        // (not the bare `Scheduler`) so the persistence layer captures
        // the schedule kind for restart durability.
        <crate::scheduler::SchedulerHost as uni_plugin::scheduler::SchedulerControl>::add_scheduled_job(
            &self.inner.scheduler_host,
            id,
            schedule,
        )
        .map_err(|e| UniError::recover(&e).unwrap_or_else(|| UniError::Internal(e.into())))
    }

    /// Cancel a scheduled job. Returns `true` if a job with this id
    /// was registered; `false` otherwise. Rust analogue of
    /// `CALL uni.periodic.cancel(...)`.
    ///
    /// # Errors
    ///
    /// Returns an error if the cancellation could not be made durable. The job
    /// is still scheduled then, and can be cancelled again.
    pub fn periodic_cancel(&self, id: &uni_plugin::QName) -> Result<bool> {
        // #233 Tier 1: this called the bare `Scheduler`, bypassing the
        // `SchedulerControl` impl that deletes the persisted row — so a
        // cancelled job came back at the next restart. `periodic_schedule`
        // above already routes through the host for exactly this reason; the
        // two were asymmetric.
        <crate::scheduler::SchedulerHost as uni_plugin::scheduler::SchedulerControl>::cancel(
            &self.inner.scheduler_host,
            id,
        )
        .map_err(|e| UniError::Internal(anyhow::anyhow!("{e}")))
    }

    /// Snapshot every known job and its current lifecycle state.
    /// Rust analogue of `CALL uni.periodic.list()`.
    #[must_use]
    pub fn periodic_list(&self) -> Vec<uni_plugin::scheduler::SchedulerJobRecord> {
        self.inner.scheduler_host.scheduler().list()
    }

    /// Open or create a database at the given path.
    ///
    /// If the database does not exist, it will be created.
    ///
    /// # Arguments
    ///
    /// * `uri` - Local path or object store URI.
    ///
    /// # Returns
    ///
    /// A [`UniBuilder`] to configure and build the database instance.
    pub fn open(uri: impl Into<String>) -> UniBuilder {
        UniBuilder::new(uri.into())
    }

    /// Open an existing database at the given path or object-store URI.
    ///
    /// [`build`](UniBuilder::build) fails with [`UniError::NotFound`] when no
    /// database is stored there: a missing or empty directory, or an empty
    /// object-store prefix. Nothing is written in that case.
    pub fn open_existing(uri: impl Into<String>) -> UniBuilder {
        let mut builder = UniBuilder::new(uri.into());
        builder.create_if_missing = false;
        builder
    }

    /// Create a new database at the given path or object-store URI.
    ///
    /// [`build`](UniBuilder::build) fails when a database is already stored
    /// there. An empty directory or prefix is not a database, and a new one
    /// is created in it.
    pub fn create(uri: impl Into<String>) -> UniBuilder {
        let mut builder = UniBuilder::new(uri.into());
        builder.fail_if_exists = true;
        builder
    }

    /// Create a temporary database that is deleted when dropped.
    ///
    /// Useful for tests and short-lived processing.
    /// The underlying directory is automatically cleaned up when the `Uni` is dropped.
    pub fn temporary() -> UniBuilder {
        let temp_dir = tempfile::Builder::new()
            .prefix("uni_mem_")
            .tempdir()
            .expect("failed to create temporary directory");
        let uri = temp_dir.path().to_string_lossy().to_string();
        let mut builder = UniBuilder::new(uri);
        builder.temp_dir = Some(temp_dir);
        builder
    }

    /// Open an in-memory database (alias for temporary).
    pub fn in_memory() -> UniBuilder {
        Self::temporary()
    }

    // ── Session Factory (primary entry point for data access) ────────

    /// Create a new Session for data access.
    ///
    /// Sessions are cheap, synchronous, and infallible. All reads go through
    /// sessions, and sessions are the factory for transactions (writes).
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use uni_db::Uni;
    /// # async fn example(db: &Uni) -> uni_db::Result<()> {
    /// let session = db.session();
    /// let rows = session.query("MATCH (n) RETURN n LIMIT 10").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn session(&self) -> session::Session {
        session::Session::new(self.inner.clone())
    }

    /// Open a session authenticated as the given credentials (M5i).
    ///
    /// Iterates the registered [`uni_plugin::traits::connector::AuthProvider`]s
    /// in registration order; the first provider whose `scheme()`
    /// matches the credential type is asked to `authenticate`. On
    /// success, the resulting [`uni_plugin::traits::connector::Principal`]
    /// is attached to the session and propagates into downstream
    /// authorization checks.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::AuthenticationFailed`] when no registered
    /// provider matches the credential scheme or the matched
    /// provider's `authenticate` returned an error.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # fn demo(db: &uni_db::Uni) -> uni_db::Result<()> {
    /// use uni_db::Credentials;
    /// let creds = Credentials::Basic {
    ///     username: "alice".into(),
    ///     password: "hunter2".into(),
    /// };
    /// let session = db.session_with_credentials(creds)?;
    /// # let _ = session;
    /// # Ok(())
    /// # }
    /// ```
    pub fn session_with_credentials(&self, creds: crate::Credentials) -> Result<session::Session> {
        let scheme = match &creds {
            uni_plugin::traits::connector::Credentials::Basic { .. } => "basic",
            uni_plugin::traits::connector::Credentials::Bearer(_) => "bearer",
            uni_plugin::traits::connector::Credentials::MtlsCert(_) => "mtls",
        };
        let providers = self.inner.plugin_registry.auth_providers();
        // Try each matching provider in registration order; succeed on
        // the first one that authenticates. This lets a host stack its
        // own provider alongside the built-in one — either may hold the
        // credentials. `matched_any` distinguishes "no provider for this
        // scheme" from "providers were tried and all rejected".
        let mut matched_any = false;
        let mut last_error: Option<String> = None;
        for provider in providers.iter().filter(|p| p.scheme() == scheme) {
            matched_any = true;
            match provider.authenticate(&creds) {
                Ok(principal) => {
                    return Ok(self.session().with_principal(Arc::new(principal)));
                }
                Err(e) => {
                    last_error = Some(e.0);
                }
            }
        }
        if !matched_any {
            return Err(UniError::AuthenticationFailed {
                reason: format!("no AuthProvider registered for scheme `{scheme}`"),
            });
        }
        Err(UniError::AuthenticationFailed {
            reason: last_error.unwrap_or_else(|| "all matching providers rejected".to_owned()),
        })
    }

    /// Create a session template builder for pre-configured session factories.
    ///
    /// Templates pre-compile Locy rules, bind parameters, and attach hooks
    /// once, then cheaply stamp out sessions per-request.
    pub fn session_template(&self) -> template::SessionTemplateBuilder {
        template::SessionTemplateBuilder::new(self.inner.clone())
    }

    // ── Database Metrics ──────────────────────────────────────────────

    /// Snapshot the database-level metrics.
    ///
    /// This is a cheap, synchronous read of cached atomic values.
    /// L0 metrics (`l0_mutation_count`, `l0_estimated_size_bytes`, `wal_lsn`)
    /// reflect the state as of the last successful commit.
    pub fn metrics(&self) -> DatabaseMetrics {
        let schema_version = self.inner.schema.schema().schema_version as u64;
        let compaction_status = self.inner.storage.compaction_status().unwrap_or_default();
        let throttle = self
            .inner
            .writer
            .as_ref()
            .map(|w| w.write_throttle_stats())
            .unwrap_or_default();
        let cache_usage = self
            .inner
            .storage
            .backend()
            .cache_usage()
            .unwrap_or_default();
        let adjacency = self.inner.storage.adjacency_manager();
        let adjacency_budget = adjacency.budget();
        DatabaseMetrics {
            l0_mutation_count: self.inner.cached_l0_mutation_count.load(Ordering::Relaxed),
            l0_estimated_size_bytes: self.inner.cached_l0_estimated_size.load(Ordering::Relaxed),
            schema_version,
            uptime: self.inner.start_time.elapsed(),
            active_sessions: self.inner.active_session_count.load(Ordering::Relaxed),
            l1_run_count: compaction_status.l1_runs,
            write_throttle_pressure: ThrottlePressure::new(if self.inner.writer.is_some() {
                uni_store::runtime::writer::write_throttle_pressure(
                    &self.inner.config.throttle,
                    self.inner.config.compaction.enabled,
                    compaction_status.l1_runs,
                )
            } else {
                0.0
            }),
            write_throttle_waits: throttle.waits,
            write_throttle_wait_time: throttle.wait_time,
            writes_stalled: throttle.stalled,
            compaction_status,
            wal_size_bytes: 0u64,
            wal_lsn: self.inner.cached_wal_lsn.load(Ordering::Relaxed),
            total_queries: self.inner.total_queries.load(Ordering::Relaxed),
            total_commits: self.inner.total_commits.load(Ordering::Relaxed),
            storage_metadata_cache_bytes: cache_usage.metadata_bytes,
            storage_index_cache_bytes: cache_usage.index_bytes,
            adjacency_cache_bytes: adjacency_budget.used_bytes() as u64,
            adjacency_cache_max_bytes: adjacency_budget.max_bytes() as u64,
            adjacency_cache_evictions: adjacency_budget.evictions(),
            adjacency_cache_warms: adjacency_budget.warms(),
            adjacency_cache_oversize_admissions: adjacency_budget.oversize_admissions(),
            adjacency_overlay_bytes: adjacency.overlay_bytes() as u64,
            adjacency_shadow_bytes: adjacency.shadow_bytes() as u64,
            property_cache_bytes: self.inner.properties.cached_bytes() as u64,
        }
    }

    /// Returns the write lease configuration, if any.
    /// Write lease enforcement is Phase 2.
    pub fn write_lease(&self) -> Option<&multi_agent::WriteLease> {
        self.inner.write_lease.as_ref()
    }

    // ── Global Locy Rule Management ───────────────────────────────────

    /// Access the global rule registry for managing pre-compiled Locy rules.
    ///
    /// Rules registered here are cloned into every new Session.
    pub fn rules(&self) -> rule_registry::RuleRegistry<'_> {
        match &self.inner.locy_rule_persister {
            Some(persister) => rule_registry::RuleRegistry::with_persister(
                &self.inner.locy_rule_registry,
                persister,
            ),
            None => rule_registry::RuleRegistry::new(&self.inner.locy_rule_registry),
        }
        .with_plugin_registry(&self.inner.plugin_registry)
    }

    // ── Configuration & Introspection ─────────────────────────────────

    /// Get configuration.
    pub fn config(&self) -> &UniConfig {
        &self.inner.config
    }

    /// Returns the procedure registry for registering test procedures.
    #[doc(hidden)]
    pub fn procedure_registry(&self) -> &Arc<uni_query::ProcedureRegistry> {
        &self.inner.procedure_registry
    }

    /// Returns the framework-wide [`uni_plugin::PluginRegistry`].
    ///
    /// Built once at `Uni::build()` time and populated with `BuiltinPlugin`
    /// (always) and `ApocCorePlugin` (when the `apoc-core` feature is on).
    /// Future user plugins added via [`Uni::add_plugin`] register into the
    /// same instance.
    pub fn plugin_registry(&self) -> &Arc<uni_plugin::PluginRegistry> {
        &self.inner.plugin_registry
    }

    /// Get schema manager.
    #[doc(hidden)]
    pub fn schema_manager(&self) -> Arc<SchemaManager> {
        self.inner.schema.clone()
    }

    #[doc(hidden)]
    pub fn writer(&self) -> Option<Arc<Writer>> {
        self.inner.writer.clone()
    }

    #[doc(hidden)]
    pub fn storage(&self) -> Arc<StorageManager> {
        self.inner.storage.clone()
    }

    /// Whether the bulk load `load_id` is applied.
    ///
    /// `true` once the load passed its commit point: its rows are visible, or
    /// -- after a crash or a `BulkCommitIncomplete` -- the next open completes
    /// it. `false` when it never reached the commit point, so nothing of it is
    /// or will be visible and retrying it is safe. This is how a caller
    /// settles a `BulkCommitOutcomeUnknown`, or a crash in the middle of
    /// `BulkWriter::commit`, without risking a double load. `load_id` comes
    /// from `BulkWriter::load_id`, `BulkStats::load_id`, or the error.
    ///
    /// Answered from the load's commit marker while it exists and from a
    /// small receipt (`catalog/bulk_loads_applied/{load_id}.json`) written
    /// before the marker is deleted. A load on a fork keeps its marker and
    /// receipt under the fork's catalog namespace and is answered by
    /// `Session::bulk_load_applied` on a session of that fork; here it answers
    /// `false`.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::InvalidArgument`] if `load_id` is not a load id (a
    /// UUID), and [`UniError::Internal`] if the store cannot be read: an
    /// unreadable answer is never reported as `false`.
    pub async fn bulk_load_applied(&self, load_id: &str) -> Result<bool> {
        if uuid::Uuid::parse_str(load_id).is_err() {
            return Err(UniError::InvalidArgument {
                arg: "load_id".to_string(),
                message: format!("'{load_id}' is not a bulk load id"),
            });
        }
        uni_bulk::flush_intent::bulk_load_applied(&self.inner.storage, load_id)
            .await
            .map_err(UniError::Internal)
    }

    /// Flush all uncommitted changes to persistent storage (L1).
    ///
    /// This forces a write of the current in-memory buffer (L0) to columnar files.
    /// It also creates a new snapshot.
    pub async fn flush(&self) -> Result<()> {
        if let Some(writer) = &self.inner.writer {
            writer
                .flush_to_l1(None)
                .await
                .map(|_| ())
                .map_err(|e| match e.downcast::<UniError>() {
                    Ok(typed) => typed,
                    Err(other) => UniError::Internal(other),
                })
        } else {
            Err(UniError::ReadOnly {
                operation: "flush".to_string(),
            })
        }
    }

    /// Create a named point-in-time snapshot of the database.
    ///
    /// Flushes current changes, records the state, and persists the snapshot
    /// under the given name so it can be retrieved later.
    /// Returns the snapshot ID.
    pub async fn create_snapshot(&self, name: &str) -> Result<String> {
        if name.is_empty() {
            return Err(UniError::Internal(anyhow::anyhow!(
                "Snapshot name cannot be empty"
            )));
        }

        let snapshot_id = if let Some(writer) = &self.inner.writer {
            writer
                .create_snapshot(Some(name.to_string()))
                .await
                .map_err(typed_or_internal)?
        } else {
            return Err(UniError::ReadOnly {
                operation: "create_snapshot".to_string(),
            });
        };

        self.inner
            .storage
            .snapshot_manager()
            .save_named_snapshot(name, &snapshot_id)
            .await
            .map_err(typed_or_internal)?;

        Ok(snapshot_id)
    }

    /// List all available snapshots.
    ///
    /// # Errors
    ///
    /// [`UniError::Internal`] when the snapshots cannot be listed or one of
    /// their manifests not be read. A manifest that is damaged is left out,
    /// with a warning in the log: one bad file must not hide the others.
    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotManifest>> {
        let snapshots = self.inner.storage.snapshot_manager();
        snapshots
            .sound_snapshots()
            .await
            .map_err(UniError::Internal)
    }

    /// Restore the database to a snapshot taken with [`Self::create_snapshot`]
    /// (or `CALL uni.admin.snapshot.create`).
    ///
    /// Takes effect at once, in this handle and on disk: every later read sees
    /// the snapshot's vertices, edges and property values and nothing written
    /// after it, whether those writes were flushed or not. Writes after the
    /// restore build on the restored state. The schema catalog is restored
    /// too: labels, edge types, properties, indexes and constraints declared,
    /// dropped, renamed or retyped after the snapshot are back as they were,
    /// and so are the values of a property renamed or dropped since.
    /// Background index builds wait for the restore and then run against the
    /// restored store.
    ///
    /// # Errors
    ///
    /// [`UniError::ReadOnly`] on a read-only handle;
    /// [`UniError::SnapshotNotFound`] for an unknown id;
    /// [`UniError::RestoreBlockedByForks`] while the database has forks (a
    /// restore does not rewind fork branches, so drop them first);
    /// [`UniError::RestoreBlocked`] while a transaction is open or a bulk load
    /// is publishing;
    /// [`UniError::Internal`] when the snapshot was not taken by
    /// `create_snapshot` (a manifest written by an ordinary flush has no
    /// restore point) or was taken before restore points recorded the
    /// catalog, or when a step fails. A failure after the rewind started is
    /// completed by the next open; until then this handle refuses reads and
    /// writes with [`UniError::WriterFenced`].
    ///
    /// # Cancellation
    ///
    /// Dropping the future before the restore replaces anything leaves
    /// everything as it was. From there on the restore goes on to its end in the
    /// background, and [`Self::shutdown`] waits for it.
    ///
    /// What runs meanwhile sees one state or the other: a statement, a
    /// transaction or a schema change that begins while the state is replaced
    /// waits, and a statement, transaction or bulk load that began before ends
    /// with [`UniError::StoreRestored`].
    pub async fn restore_snapshot(&self, snapshot_id: &str) -> Result<()> {
        let writer = self
            .inner
            .writer
            .as_ref()
            .ok_or_else(|| UniError::ReadOnly {
                operation: "restore_snapshot".to_string(),
            })?;
        writer
            .restore_snapshot(snapshot_id)
            .await
            .map_err(|e| match e.downcast::<UniError>() {
                Ok(typed) => typed,
                Err(other) => UniError::Internal(other),
            })
    }

    /// Delete a snapshot: its restore point, its names, its manifest, and the
    /// tags pinning the storage versions it recorded.
    ///
    /// A restorable snapshot keeps every version it recorded for as long as
    /// it exists, whatever `compaction.version_retention` says. Once deleted,
    /// the next compaction's version cleanup reclaims the versions no other
    /// snapshot pins. Other snapshots are unaffected and stay restorable.
    /// Also `CALL uni.admin.snapshot.delete(id)`.
    ///
    /// # Errors
    ///
    /// [`UniError::ReadOnly`] on a read-only handle;
    /// [`UniError::SnapshotNotFound`] for an unknown id;
    /// [`UniError::Internal`] while a restore is incomplete (reopen to
    /// complete it), while a fork was created from the snapshot, or when a
    /// step fails. A failed deletion can be run again.
    pub async fn delete_snapshot(&self, snapshot_id: &str) -> Result<()> {
        let writer = self
            .inner
            .writer
            .as_ref()
            .ok_or_else(|| UniError::ReadOnly {
                operation: "delete_snapshot".to_string(),
            })?;
        writer
            .delete_snapshot(snapshot_id)
            .await
            .map_err(|e| match e.downcast::<UniError>() {
                Ok(typed) => typed,
                Err(other) => UniError::Internal(other),
            })
    }

    // ── Compaction ──────────────────────────────────────────────────────

    /// Access compaction operations.
    pub fn compaction(&self) -> compaction::Compaction<'_> {
        compaction::Compaction { inner: &self.inner }
    }

    // ── Indexes ──────────────────────────────────────────────────────────

    /// Access index management operations.
    pub fn indexes(&self) -> indexes::Indexes<'_> {
        indexes::Indexes { inner: &self.inner }
    }

    // ── Custom Functions ──────────────────────────────────────────────

    /// Access custom Cypher function management.
    pub fn functions(&self) -> functions::Functions<'_> {
        functions::Functions { inner: &self.inner }
    }

    /// The triggers that did not fire for the commits this open recovered
    /// (from the write-ahead log, or a bulk load the crash interrupted, which
    /// counts as one commit), and why.
    ///
    /// The open announces the commits a crashed process made durable but
    /// never announced, and fires their after-commit triggers. A trigger
    /// whose `WHEN` predicate does not compile then (it calls a custom
    /// function registered on the handle after the open, or a plugin function
    /// loaded after it) cannot be routed: it does not fire for those commits,
    /// while every other trigger does. Each such trigger is listed here, with
    /// its compile error and the number of recovered commits it missed, and
    /// logged at error level. Register the functions a predicate calls on the
    /// builder ([`UniBuilder::function`]) so they exist during recovery.
    #[must_use]
    pub fn recovery_trigger_skips(&self) -> Vec<RecoveryTriggerSkip> {
        self.inner.recovery_trigger_skips.lock().clone()
    }

    /// Shutdown the database gracefully, flushing pending data and stopping background tasks.
    ///
    /// This method flushes any pending data and waits for all background tasks to complete
    /// (with a timeout). After calling this method, the database instance should not be used.
    ///
    /// # Errors
    /// A failed final flush, among others; see [`Self::shutdown_in_place`].
    /// The background tasks stop and the writer lease is released either way.
    pub async fn shutdown(self) -> Result<()> {
        self.shutdown_in_place().await
    }

    /// Shuts the database down without consuming it.
    ///
    /// [`Self::shutdown`] takes `self`, which a shared handle (an `Arc<Uni>`
    /// behind a language binding) cannot satisfy — so the Python binding was
    /// calling `flush()` and calling it a shutdown. Real teardown then only
    /// happened at garbage-collection time through `Drop`, which *signals* the
    /// background tasks and does not wait for them; a temporary database's
    /// scratch directory was removed while writers were still finishing, and
    /// survived a few percent of the time.
    ///
    /// Every step runs even when an earlier one fails: the background tasks
    /// stop and the writer lease is released either way, so the store is not
    /// left locked by a handle that is going away.
    ///
    /// # Errors
    /// Returns the first of these that failed, in this order (the others are
    /// logged):
    /// - the final flush. Its commits are then only in the WAL. On a hybrid
    ///   store that WAL is on this host, so another host opening the store
    ///   does not see them: reopen the store from this host's local directory
    ///   first, which replays and flushes them.
    /// - publishing the read cut (index builds, compaction or widening this
    ///   handle made since its last publish, which the next open rolls back).
    /// - stopping the background tasks.
    ///
    /// Recording the WAL's announced mark is not an error: if it fails, the
    /// next open announces the latest commits again.
    pub async fn shutdown_in_place(&self) -> Result<()> {
        // Stop an in-flight compaction at its next safe point rather than
        // letting it run to completion against a closing database.
        self.inner.storage.cancel_compaction();

        let mut flush_result: Result<()> = Ok(());
        let mut publish_result: Result<()> = Ok(());
        if let Some(writer) = &self.inner.writer {
            // Whether anything is unflushed: commits in the current L0, a
            // buffer still being flushed, or an earlier flush that failed and
            // stranded its L0. A handle with nothing unflushed loses nothing
            // when its final flush fails (a fenced writer that never wrote,
            // say), so that failure is logged, not returned.
            let unflushed = writer.l0_manager.get_current().read().mutation_count > 0
                || !writer.l0_manager.get_pending_flush().is_empty()
                || writer
                    .flush_coordinator()
                    .is_some_and(|c| c.failed_flush_count() > 0);
            // Flush pending data.
            if let Err(e) = writer.flush_to_l1(None).await {
                if unflushed {
                    flush_result = Err(self.shutdown_flush_error(e));
                } else {
                    tracing::warn!(
                        error = %e,
                        "the final flush at shutdown failed with nothing unflushed"
                    );
                }
            }
            // Compaction, index builds and widening this handle made since its
            // last publish: other handles, and the next open, read them only
            // once a manifest names it.
            if let Err(e) = self.inner.storage.publish_cut().await {
                publish_result = Err(storage_error(e));
            }
            // A flush that did not run (or found nothing to flush) leaves
            // announced commits in the WAL; record that they were announced,
            // so the next open does not announce them again.
            if let Err(e) = writer.seal_wal().await {
                tracing::warn!(
                    error = %e,
                    "could not record the WAL's announced mark at shutdown; the next open \
                     announces the latest commits again",
                );
            }
            // Close the async-flush coordinator's submit channel so its
            // finalizer task exits now. The finalizer's JoinHandle is
            // tracked by `shutdown_handle`, but the loop blocks on
            // `submit_rx.recv()` and never sees the shutdown broadcast — so
            // without this the `shutdown_async` below would await it for the
            // full grace period. `shutdown()` drops the sender (the
            // finalizer then receives `None` and exits) and is idempotent.
            if let Some(coord) = writer.flush_coordinator() {
                coord.shutdown().await;
            }
        }

        let tasks_result = self
            .inner
            .shutdown_handle
            .shutdown_async()
            .await
            .map_err(UniError::Internal);

        // Background work that may call plugin code has stopped: shut the
        // plugins down, newest first (idempotent; `Drop` finds none left).
        self.inner.shutdown_plugins();

        // Every task has stopped (or failed to): give the store up for the
        // next writer either way. Keeping the lease would only block the
        // same-host reopen that replays the WAL, and it expires anyway.
        if let Some(hold) = &self.inner.writer_hold {
            hold.release().await;
        }

        self.reap_scratch_dir();

        let mut first: Option<UniError> = None;
        for (what, result) in [
            ("final flush", flush_result),
            ("read-cut publish", publish_result),
            ("stopping background tasks", tasks_result),
        ] {
            if let Err(e) = result {
                if first.is_none() {
                    first = Some(e);
                } else {
                    tracing::error!(error = %e, "shutdown: {what} also failed");
                }
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// The error a failed final flush returns from shutdown.
    ///
    /// A typed error keeps its variant. On a hybrid store, whose WAL is on
    /// this host, an untyped one also says where the commits are, since
    /// another host opening the store does not see them.
    fn shutdown_flush_error(&self, e: anyhow::Error) -> UniError {
        let hybrid = self
            .inner
            .storage
            .origin()
            .is_some_and(|o| o.local.is_some());
        tracing::error!(error = %e, hybrid, "Error flushing during shutdown");
        match e.downcast::<UniError>() {
            Ok(typed) => typed,
            // The cause is in the message itself: `UniError::Internal`
            // displays only the outermost message of its error.
            Err(e) if hybrid => UniError::Internal(anyhow::anyhow!(
                "the final flush at shutdown failed ({e:#}): the unflushed commits are only \
                 in this host's local WAL. Reopen the store from this host's local \
                 directory, which replays and flushes them, before opening it anywhere else"
            )),
            Err(e) => UniError::Internal(anyhow::anyhow!(
                "the final flush at shutdown failed ({e:#}): the unflushed commits are in the \
                 WAL, and the next open replays them"
            )),
        }
    }

    /// Drops this handle's claim on an `in_memory()` database's scratch
    /// directory; the directory is removed once the last claim is released.
    ///
    /// A temporary database is only in-memory from the caller's side: it is
    /// backed by a `uni_mem_*` directory. Removal used to be left to `TempDir`'s
    /// `Drop`, which calls `remove_dir_all` once and **discards the error**, so
    /// a leak was silent — and the survivors never expire. A suite opening
    /// thousands of databases strands tens per run; on a tmpfs `TMPDIR` that
    /// exhausts *inodes* rather than space, which presents as unrelated
    /// "failed to create temporary directory" errors while `df -h` looks fine.
    ///
    /// Ordering is by ownership: `ScratchDir` is shared with the background
    /// tasks that can write into the directory, so the removal cannot be
    /// undone by a task that is still running. See `ScratchDir`.
    fn reap_scratch_dir(&self) {
        // Safe to remove eagerly here, and only here: the caller
        // (`shutdown_in_place`) has already awaited every tracked task via
        // `shutdown_async`, so nothing is left that could recreate the
        // directory. Deferring to `ScratchDir::drop` instead would leave the
        // directory alive for as long as the handle is — which for a Python
        // `with Uni.temporary() as db:` block means past the block's end, until
        // garbage collection. `ScratchDir::drop` remains the backstop for the
        // bare-drop path, where nothing has been awaited.
        if let Some(dir) = self.inner._temp_dir.as_ref() {
            reap_dir(dir.path());
        }
    }

    /// The filesystem location backing this database.
    ///
    /// For a `temporary()` / `in_memory()` database this is the `uni_mem_*`
    /// scratch directory. Exposed so a caller who never calls [`Uni::shutdown`]
    /// can still account for the directory — without it there is no way to
    /// discover the path short of globbing `$TMPDIR`, which is unsafe when
    /// another process owns one.
    #[must_use]
    pub fn uri(&self) -> &str {
        &self.inner.uri
    }

    /// Number of tracked background tasks still running.
    ///
    /// Counts the tasks tracked by the shutdown handle and the async-flush
    /// stream tasks. Zero after [`Self::shutdown_in_place`] returns unless a
    /// task overran the shutdown grace period.
    #[must_use]
    pub fn background_task_count(&self) -> usize {
        self.inner.shutdown_handle.live_task_count() + self.live_flush_stream_count()
    }

    /// Async-flush stream tasks still running (zero without a writer or with
    /// async flush off).
    fn live_flush_stream_count(&self) -> usize {
        self.inner
            .writer
            .as_ref()
            .and_then(|w| w.flush_coordinator())
            .map_or(0, |coord| coord.live_stream_count())
    }
}

/// Removes a temporary database's scratch directory, retrying briefly.
///
/// Shared by [`Uni::shutdown_in_place`] and `UniInner`'s `Drop` so that both
/// the explicit and the implicit teardown path get the same retried removal.
fn reap_dir(path: &std::path::Path) {
    for attempt in 0..5 {
        match std::fs::remove_dir_all(path) {
            Ok(()) => return,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
            Err(e) if attempt == 4 => {
                tracing::warn!(
                    path = %path.display(),
                    error = %e,
                    "could not remove the temporary database directory; it will \
                     be left behind. Repeated leaks exhaust inodes on a tmpfs TMPDIR."
                );
            }
            Err(_) => std::thread::sleep(std::time::Duration::from_millis(20 * (attempt + 1))),
        }
    }
}

/// How long `Drop for Uni` waits for background tasks to finish.
///
/// Compaction stops at its next safe point once cancelled, so the wait is
/// normally milliseconds; the bound covers one in-flight Lance commit or index
/// rebuild. Past it the tasks are left running and a warning is logged.
pub const DROP_TASK_JOIN_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a writable open waits for another handle's compaction on the same
/// directory to finish before failing.
const FOREIGN_COMPACTION_WAIT: Duration = Duration::from_secs(30);

impl Drop for Uni {
    /// Stops background work and waits for it, bounded.
    ///
    /// Cancels compaction, waits for in-flight async-flush streams, signals
    /// every tracked task, and waits for those too — all within
    /// [`DROP_TASK_JOIN_TIMEOUT`] — so a pass or a stream does not keep
    /// rewriting a directory its owner has given up (and that the caller may
    /// delete or reopen next). The wait observes the tasks rather than driving
    /// them, so it depends on where the drop runs:
    ///
    /// * no runtime on this thread, or a `multi_thread` runtime: waits (on a
    ///   runtime worker, inside `block_in_place`);
    /// * a `current_thread` runtime: does not wait, since the tasks run on
    ///   this very thread and blocking it would stall them until the bound.
    ///   Call [`Uni::shutdown`] there instead.
    fn drop(&mut self) {
        self.inner.storage.cancel_compaction();
        let coord = self
            .inner
            .writer
            .as_ref()
            .and_then(|w| w.flush_coordinator());
        let handle = &self.inner.shutdown_handle;
        // Waits, in order and under one deadline: for the async-flush stream
        // tasks (awaited by the coordinator, not tracked by the shutdown
        // handle; one left running keeps writing Lance data into the directory
        // after `drop` returns), then — once their submissions are queued — for
        // the tracked tasks, the flush finalizer among them.
        let wait_all = || {
            let deadline = Instant::now() + DROP_TASK_JOIN_TIMEOUT;
            let mut streams = self.live_flush_stream_count();
            while streams > 0 && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(2));
                streams = self.live_flush_stream_count();
            }
            close_flush_submit_channel(coord);
            let remaining = deadline.saturating_duration_since(Instant::now());
            handle.shutdown_and_wait_blocking(remaining) + streams
        };
        let live = match tokio::runtime::Handle::try_current().map(|h| h.runtime_flavor()) {
            Err(_) => wait_all(),
            Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(wait_all),
            Ok(_) => {
                close_flush_submit_channel(coord);
                handle.shutdown_blocking();
                0
            }
        };
        if live > 0 {
            tracing::warn!(
                live,
                timeout = ?DROP_TASK_JOIN_TIMEOUT,
                "Uni dropped with background tasks still running; call \
                 `Uni::shutdown` to wait for them"
            );
        }
        // Give the store up for the next writer. Sessions still holding this
        // handle's data can read, but no longer write. The WAL is sealed
        // first: after the release another writer may own it.
        if let Some(hold) = &self.inner.writer_hold {
            self.inner.seal_wal_on_drop();
            hold.release_blocking();
        }
        tracing::debug!("Uni dropped, background tasks signalled");
    }
}

/// A storage error as its typed `UniError` when it carries one (a fenced
/// writer, a conflict), `Internal` otherwise.
/// Claims the store for the WAL `wal_id` (see
/// `uni_store::runtime::wal_lineage`), swapping from `replacing`; a claim
/// another writer replaced in the meantime trips the fence.
async fn claim_store(
    storage: &StorageManager,
    data_store: &Arc<dyn ObjectStore>,
    wal_id: &str,
    wal: &str,
    home: Option<&wal_lineage::WalHome>,
    replacing: Option<&wal_lineage::Claim>,
) -> Result<()> {
    storage.write_fence().check().map_err(typed_or_internal)?;
    match wal_lineage::claim(data_store, wal_id, wal, home, replacing).await {
        Ok(()) => Ok(()),
        Err(e) if e.downcast_ref::<wal_lineage::ClaimLost>().is_some() => {
            storage.write_fence().trip(e.to_string());
            Err(storage
                .write_fence()
                .check()
                .err()
                .map_or_else(|| UniError::Internal(e), typed_or_internal))
        }
        Err(e) => Err(UniError::Internal(e)),
    }
}

fn typed_or_internal(e: anyhow::Error) -> UniError {
    match e.downcast::<UniError>() {
        Ok(typed) => typed,
        Err(other) => UniError::Internal(other),
    }
}

/// Closes the async-flush coordinator's submit channel, if there is one.
///
/// The finalizer blocks on that channel and never sees the shutdown broadcast;
/// without closing it, a wait for the tracked tasks would run to its bound
/// every time. Buffered submissions are still finalized before it exits.
/// `shutdown_in_place` closes it for the same reason.
fn close_flush_submit_channel(
    coord: Option<&Arc<uni_store::runtime::flush_coordinator::FlushCoordinator>>,
) {
    if let Some(coord) = coord {
        coord.close_submit_channel();
    }
}

/// Tracks a background task, holding a claim on the scratch directory until it
/// exits.
///
/// Every tracked task is a potential writer, and several of them write
/// precisely *because* shutdown was signalled — the auto-flush task performs a
/// final flush on its way out when the WAL is off, the index rebuild worker
/// saves its state, and compaction finishes the run it started. Teardown removes the directory as soon as the
/// last claim is released, so wrapping each handle in a claim is what orders
/// the removal after the last writer instead of racing it. Issue #167.
fn track_task_with_scratch_claim(
    shutdown_handle: &ShutdownHandle,
    scratch: Option<&Arc<ScratchDir>>,
    handle: tokio::task::JoinHandle<()>,
) {
    let Some(claim) = scratch.map(Arc::clone) else {
        shutdown_handle.track_task(handle);
        return;
    };
    shutdown_handle.track_task(tokio::spawn(async move {
        let _claim = claim;
        let _ = handle.await;
    }));
}

/// Owns a temporary database's scratch directory and removes it when the last
/// holder drops.
///
/// Held as an `Arc` by `UniInner` **and** by every background task that can
/// write into the directory. That is the whole point: on the bare-drop path
/// (`db = Uni.temporary()` with no `with` block, from Python) `Drop for Uni`
/// used to only send a broadcast and await nothing; it now waits, bounded, but
/// not on a `current_thread` runtime, so the ordering is still needed.
/// With the guard owned solely by `UniInner`, teardown removed the directory
/// *successfully* and the auto-flush task — waking on that very same broadcast
/// to perform its final flush — then wrote a catalog manifest and recreated the
/// tree. Measured at 39/40 drops. (That flush now runs only with the WAL off,
/// but other tasks still write on the signal.) Sharing the guard orders the removal after
/// the last writer instead of racing it. Issue #167.
pub(crate) struct ScratchDir {
    dir: TempDir,
}

impl ScratchDir {
    pub(crate) fn new(dir: TempDir) -> Self {
        Self { dir }
    }

    pub(crate) fn path(&self) -> &std::path::Path {
        self.dir.path()
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        reap_dir(self.dir.path());
    }
}

impl UniInner {
    /// Record the WAL's announced mark (`Writer::seal_wal`) as this view
    /// closes, so a reopen does not announce the commits announced since the
    /// last WAL segment again. A temporary database is never reopened, and
    /// is skipped.
    ///
    /// Runs the write on the process-wide IO runtime: `Drop` is synchronous
    /// and may run on a runtime thread, or on none. Skipped, not waited for,
    /// while a flush holds the WAL (see `Writer::try_seal_wal`).
    fn seal_wal_on_drop(&self) {
        let Some(writer) = self.writer.as_ref() else {
            return;
        };
        if self._temp_dir.is_some() || !writer.wal_needs_seal() {
            return;
        }
        // On the thread of a `current_thread` runtime, a remote WAL cannot be
        // sealed by blocking: the store's connections are driven by that
        // runtime, which this would hold up, so the request waited out its
        // 30 s timeout before retrying. Leave the seal to the runtime.
        if writer.wal_is_remote()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && runtime.runtime_flavor() == tokio::runtime::RuntimeFlavor::CurrentThread
        {
            writer.spawn_wal_seal(&runtime);
            return;
        }
        // Never wait for `flush_lock` here: this blocks the dropping thread,
        // and the lock's holder may be a flush that only that thread can drive
        // (a `current_thread` runtime). Waiting deadlocked such a drop.
        let writer = Arc::clone(writer);
        let sealed = uni_store::runtime::io_runtime::block_on_io_runtime(async move {
            writer.try_seal_wal().await
        });
        let error = match sealed {
            Ok(Ok(true)) => return,
            Ok(Ok(false)) => "a flush holds the WAL".to_owned(),
            Ok(Err(e)) => e.to_string(),
            Err(e) => e.to_string(),
        };
        tracing::warn!(
            error,
            "could not record the WAL's announced mark as the database closed; the next open \
             announces the latest commits again",
        );
    }
}

impl Drop for UniInner {
    /// Signal this view's own background tasks, and reap the scratch directory
    /// on the implicit teardown path.
    ///
    /// A caller who never calls [`Uni::shutdown`] — `db = Uni.temporary()` with
    /// no `with` block, from Python — reached only `Drop for Uni`, which then
    /// sent a broadcast and awaited nothing. Cleanup then
    /// fell through to `TempDir`'s own `Drop`: one un-retried `remove_dir_all`
    /// whose error is discarded. That call walks and then unlinks, so a
    /// background flush landing mid-walk yields `ENOTEMPTY` and the directory
    /// survives silently — measured at ~39/40 drops before this ran. Issue #167.
    ///
    /// This sits on `UniInner` rather than on `Uni` deliberately: it must run
    /// when the *last* `Arc` dies, not when one handle goes out of scope while
    /// a `Session` still holds a reference to the data underneath it.
    fn drop(&mut self) {
        self.seal_wal_on_drop();
        // Fallback: a handle torn down without `Drop for Uni` (released
        // there and in `shutdown` already; release is idempotent).
        if let Some(hold) = &self.writer_hold {
            hold.release_blocking();
        }
        // Stop the tasks this view started; nothing can reach them any more. A
        // fork's last session going away is the common case. Tasks of views
        // derived from this one (a nested fork) are left alone, and the tasks
        // stay tracked by the root handle, whose shutdown still waits for them.
        self.shutdown_handle.release();
        // The last handle to the primary database is gone: shut its plugins
        // down (a no-op after `Uni::shutdown`, and on a fork or snapshot view).
        self.shutdown_plugins();
        // Releasing the `Arc` is the whole teardown: `ScratchDir::drop` removes
        // the directory once no background task still holds a claim.
        drop(self._temp_dir.take());
    }
}

/// Builder for configuring and opening a `Uni` database instance.
#[must_use = "builders do nothing until .build() is called"]
pub struct UniBuilder {
    uri: String,
    config: UniConfig,
    schema_file: Option<PathBuf>,
    xervo_catalog: Option<Vec<ModelAliasSpec>>,
    /// Pre-built Xervo runtime (bypasses catalog-based builder when set).
    prebuilt_xervo_runtime: Option<Arc<ModelRuntime>>,
    hybrid_remote_url: Option<String>,
    cloud_config: Option<CloudStorageConfig>,
    /// Raw `object_store` / Lance storage options; highest precedence.
    storage_options: std::collections::BTreeMap<String, String>,
    create_if_missing: bool,
    fail_if_exists: bool,
    read_only: bool,
    set_aside_stale_wal: bool,
    write_lease: Option<multi_agent::WriteLease>,
    plugin_trust: Arc<plugin_trust::PluginTrustConfig>,
    temp_dir: Option<TempDir>,
    /// When true, persisted Locy rules that no longer compile are skipped
    /// (with a warning) on open instead of failing the open.
    skip_invalid_locy_rules: bool,
    /// Custom functions registered before the open ([`Self::function`]).
    functions: Vec<(String, uni_query::CustomScalarFn)>,
}

impl UniBuilder {
    /// Creates a new builder for the given URI.
    pub fn new(uri: String) -> Self {
        Self {
            uri,
            config: UniConfig::default(),
            schema_file: None,
            xervo_catalog: None,
            prebuilt_xervo_runtime: None,
            hybrid_remote_url: None,
            cloud_config: None,
            storage_options: std::collections::BTreeMap::new(),
            create_if_missing: true,
            fail_if_exists: false,
            read_only: false,
            set_aside_stale_wal: false,
            write_lease: None,
            plugin_trust: Arc::new(plugin_trust::PluginTrustConfig::default()),
            temp_dir: None,
            skip_invalid_locy_rules: false,
            functions: Vec::new(),
        }
    }

    /// Registers a custom Cypher scalar function before the database opens.
    ///
    /// The same registration as `db.functions().register(name, func)`, made
    /// before anything the open runs compiles a function call: the open
    /// replays the write-ahead log and announces the commits a crashed
    /// process never announced, firing the after-commit triggers whose
    /// predicates match them, and reactivates the declared triggers. A
    /// trigger predicate that calls a custom function compiles there only if
    /// the function is registered here; one registered on the open handle
    /// comes too late for those commits, and the trigger does not fire for
    /// them (the open logs each such trigger and reports it in
    /// `Uni::recovery_trigger_skips`).
    pub fn function<F>(mut self, name: &str, func: F) -> Self
    where
        F: Fn(&[uni_common::Value]) -> Result<uni_common::Value> + Send + Sync + 'static,
    {
        self.functions.push((name.to_owned(), Arc::new(func)));
        self
    }

    /// Skips persisted Locy rules that no longer compile, instead of failing.
    ///
    /// By default, opening a database whose `catalog/locy_rules.json` contains
    /// a rule that no longer compiles (for example after a grammar change)
    /// fails with an error naming the offending rule. Enabling this skips such
    /// rules with a warning and retains them in the catalog file, so a fixed
    /// binary can recover them.
    pub fn skip_invalid_locy_rules(mut self, skip: bool) -> Self {
        self.skip_invalid_locy_rules = skip;
        self
    }

    /// Declares the schema in a JSON file when the database opens.
    ///
    /// The file has the catalog's own form (`catalog/schema.json`) and is
    /// applied as [`Uni::load_schema`] applies it, after the store is open:
    /// labels, edge types, properties and indexes it adds are declared, and
    /// existing ones must match. The file is decoded strictly: a key the
    /// schema format does not have is refused, naming its path.
    ///
    /// [`build`](Self::build) fails when the file cannot be read or decoded,
    /// when a declaration it makes is refused, and on a
    /// [`read_only`](Self::read_only) handle, which declares nothing.
    pub fn schema_file(mut self, path: impl AsRef<Path>) -> Self {
        self.schema_file = Some(path.as_ref().to_path_buf());
        self
    }

    /// Set Uni-Xervo catalog explicitly.
    pub fn xervo_catalog(mut self, catalog: Vec<ModelAliasSpec>) -> Self {
        self.xervo_catalog = Some(catalog);
        self
    }

    /// Set a pre-built Xervo runtime directly.
    ///
    /// This bypasses the catalog-based provider registration and uses the
    /// provided runtime as-is. Useful for testing with mock providers or
    /// for advanced scenarios where the caller controls runtime construction.
    ///
    /// Mutually exclusive with [`xervo_catalog()`](Self::xervo_catalog) —
    /// when both are set, this takes precedence.
    pub fn xervo_runtime(mut self, runtime: Arc<ModelRuntime>) -> Self {
        self.prebuilt_xervo_runtime = Some(runtime);
        self
    }

    /// Typed object-store configuration: endpoint, credentials, region.
    ///
    /// Applies to a remote-only store (`Uni::open("s3://bucket/prefix")`)
    /// and to the remote half of a [`hybrid`](Self::hybrid) store. A field
    /// left `None` falls back to the environment (`AWS_*`, `GOOGLE_*`,
    /// `AZURE_*`), and [`storage_option`](Self::storage_option) overrides
    /// any field.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let db = Uni::open("s3://my-bucket/graph")
    ///     .cloud_storage(CloudStorageConfig::S3 {
    ///         bucket: "my-bucket".into(),
    ///         region: Some("us-east-1".into()),
    ///         endpoint: Some("http://localhost:9000".into()),
    ///         access_key_id: Some("minio".into()),
    ///         secret_access_key: Some("minio-secret".into()),
    ///         session_token: None,
    ///         virtual_hosted_style: false,
    ///     })
    ///     .build()
    ///     .await?;
    /// ```
    pub fn cloud_storage(mut self, config: CloudStorageConfig) -> Self {
        self.cloud_config = Some(config);
        self
    }

    /// Sets one raw storage option, passed to both object-store clients.
    ///
    /// Keys are `object_store` configuration keys (`aws_endpoint`,
    /// `aws_region`, `google_service_account`, `azure_storage_use_emulator`,
    /// `timeout`, …; aliases such as `endpoint` are accepted). A key only
    /// Lance understands (`client_max_retries`, `use_opendal`, …) is passed
    /// to Lance alone. Options win over [`cloud_storage`](Self::cloud_storage)
    /// and the environment.
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.storage_options.insert(key.into(), value.into());
        self
    }

    /// Sets several raw storage options. See [`storage_option`](Self::storage_option).
    pub fn storage_options<K, V>(mut self, options: impl IntoIterator<Item = (K, V)>) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        for (k, v) in options {
            self.storage_options.insert(k.into(), v.into());
        }
        self
    }

    /// Hybrid mode: data in the object store at `remote_url`, the WAL and ID
    /// allocator in the local directory the builder was opened with.
    ///
    /// Configure the remote side with [`cloud_storage`](Self::cloud_storage),
    /// [`storage_option`](Self::storage_option), or the environment.
    pub fn hybrid(mut self, remote_url: &str) -> Self {
        self.hybrid_remote_url = Some(remote_url.to_string());
        self
    }

    /// Hybrid mode with a typed configuration.
    #[deprecated(note = "use `.hybrid(url).cloud_storage(config)`")]
    pub fn remote_storage(self, remote_url: &str, config: CloudStorageConfig) -> Self {
        self.hybrid(remote_url).cloud_storage(config)
    }

    /// Open the database in read-only mode.
    ///
    /// In read-only mode, no writer is created. All write operations
    /// (`tx()`, `execute()`, `bulk_writer()`, `appender()`) will return
    /// `ReadOnly` errors. Reads work normally.
    pub fn read_only(mut self) -> Self {
        self.read_only = true;
        self
    }

    /// Open a hybrid store whose local WAL is stale, setting the WAL aside.
    ///
    /// A hybrid host that crashed with unflushed commits, and whose store
    /// another host has opened since, holds a WAL that no longer describes
    /// the store; a plain open fails with [`UniError::StaleWal`]. With this
    /// option its segments are moved to `wal_set_aside/` in the same
    /// directory (never deleted) and the store opens as the object store has
    /// it. A WAL that is the store's own is replayed as usual.
    pub fn set_aside_stale_wal(mut self) -> Self {
        self.set_aside_stale_wal = true;
        self
    }

    /// Set the write lease strategy for multi-agent access.
    ///
    /// The default, [`WriteLease::Local`](multi_agent::WriteLease::Local),
    /// is the built-in lock or lease; see [`multi_agent::WriteLease`].
    pub fn write_lease(mut self, lease: multi_agent::WriteLease) -> Self {
        self.write_lease = Some(lease);
        self
    }

    /// Set the host plugin trust policy (signature enforcement + trust root).
    ///
    /// Applies to externally-loaded plugins (`add_plugin` and, as the
    /// signing subsystem lands, the WASM/Extism/Rhai/Python loaders).
    /// Compile-time built-in plugins are implicitly trusted. The default
    /// is [`SignaturePolicy::Disabled`](uni_plugin::verify::SignaturePolicy)
    /// with an empty trust root — accept everything, identical to prior
    /// behavior.
    pub fn plugin_trust(mut self, cfg: plugin_trust::PluginTrustConfig) -> Self {
        self.plugin_trust = Arc::new(cfg);
        self
    }

    /// Configure database options using `UniConfig`.
    pub fn config(mut self, config: UniConfig) -> Self {
        self.config = config;
        self
    }

    /// Open the database (async).
    pub async fn build(self) -> Result<Uni> {
        let mut taken = None;
        let result = self.build_holding(&mut taken).await;
        // A failed open gives the store back before it returns, so the
        // caller can retry at once. Awaited here rather than left to the
        // hold's drop, which on a `current_thread` runtime cannot finish the
        // release until the caller's runtime runs again.
        if result.is_err()
            && let Some(hold) = taken
        {
            hold.release().await;
        }
        result
    }

    /// [`build`](Self::build), reporting the store hold it takes in `taken`.
    async fn build_holding(self, taken: &mut Option<Arc<writer_lock::WriterHold>>) -> Result<Uni> {
        // Every builder input is named here, so a new one cannot be added
        // without deciding where it is read (`consumed-inputs` rule).
        let UniBuilder {
            uri,
            config,
            schema_file,
            xervo_catalog,
            prebuilt_xervo_runtime,
            hybrid_remote_url,
            cloud_config,
            storage_options,
            create_if_missing,
            fail_if_exists,
            read_only,
            set_aside_stale_wal,
            write_lease,
            plugin_trust,
            temp_dir,
            skip_invalid_locy_rules,
            functions,
        } = self;
        config.warn_deprecated_options();
        if let Some((arg, message)) = config.unsupported_option() {
            return Err(UniError::InvalidArgument {
                arg: arg.to_string(),
                message,
            });
        }
        // Load the schema file before anything writes: a file that cannot be
        // read or decoded fails the open, and a read-only handle cannot take
        // one at all.
        let schema_file = match schema_file {
            None => None,
            Some(path) if read_only => {
                return Err(UniError::InvalidArgument {
                    arg: "schema_file".to_string(),
                    message: format!(
                        "{} cannot be loaded by a read-only handle, which declares nothing; \
                         open the database writable to load it, or drop `.schema_file(..)`",
                        path.display()
                    ),
                });
            }
            Some(path) => Some(schema::read_schema_file(&path).await?),
        };
        // Share one guard between `UniInner` and every background task that can
        // write into the scratch directory, so removal is ordered after the
        // last writer rather than racing it. See `ScratchDir` (issue #167).
        let scratch_dir: Option<Arc<ScratchDir>> = temp_dir.map(|d| Arc::new(ScratchDir::new(d)));
        let primary_is_url = uri.contains("://");
        let is_hybrid = hybrid_remote_url.is_some();

        if is_hybrid && primary_is_url {
            return Err(UniError::Internal(anyhow::anyhow!(
                "Hybrid mode requires a local path as primary URI, found: {}",
                uri
            )));
        }

        // The local directory, for a local store or a hybrid store's WAL and
        // ID allocator. Whether a database is there is asked of the store
        // below, for local and object stores alike; a directory that exists
        // may be empty, and an object store has no directory to test.
        let ensure_dir = |path: &Path| -> Result<()> {
            if !path.exists() {
                if !create_if_missing {
                    return Err(UniError::NotFound {
                        path: path.to_path_buf(),
                    });
                }
                std::fs::create_dir_all(path).map_err(UniError::Io)?;
            }
            Ok(())
        };
        if !primary_is_url {
            ensure_dir(Path::new(&uri))?;
        } else if uri.starts_with("file://") {
            let path = url::Url::parse(&uri)
                .ok()
                .and_then(|u| u.to_file_path().ok())
                .ok_or_else(|| UniError::Internal(anyhow::anyhow!("Invalid file URI: {}", uri)))?;
            ensure_dir(&path)?;
        }
        // What a hybrid store keeps locally, by its real path. That of any other
        // local store comes from its location below; `uri` stays as it was given.
        let hybrid_dir: Option<PathBuf> = is_hybrid
            .then(|| uni_store::location::real_dir(Path::new(&uri)))
            .transpose()
            .map_err(UniError::Internal)?;

        // One resolved location for everything but a hybrid store's WAL and
        // ID allocator: the data root `R`, its option map, and the store
        // handles both object-store clients are built from.
        let location_spec = uni_store::location::LocationSpec {
            uri: hybrid_remote_url.clone().unwrap_or_else(|| uri.clone()),
            cloud: cloud_config.clone(),
            options: storage_options.clone(),
        };
        let location = uni_store::location::StoreLocation::resolve_from_env(
            &location_spec,
            &config.object_store,
        )
        .await
        .map_err(UniError::Internal)?;
        if is_hybrid
            && matches!(
                location.kind(),
                uni_store::location::LocationKind::Local { .. }
            )
        {
            return Err(UniError::Internal(anyhow::anyhow!(
                "Hybrid mode needs an object-store URI for the data, found: {}",
                location_spec.uri
            )));
        }

        // `Uni::create` / `Uni::open_existing`: is a database stored here?
        // Asked before anything writes, so a refused open leaves no trace.
        if fail_if_exists || !create_if_missing {
            let exists = location
                .holds_database()
                .await
                .map_err(UniError::Internal)?;
            if exists && fail_if_exists {
                return Err(UniError::Internal(anyhow::anyhow!(
                    "Database already exists at {}; open it with Uni::open or \
                     Uni::open_existing, or create the new database elsewhere",
                    location.root_uri()
                )));
            }
            if !exists && !create_if_missing {
                return Err(UniError::NotFound {
                    path: PathBuf::from(location.root_uri()),
                });
            }
        }

        // Decide the layout before anything writes.
        let (layout, record_layout) =
            match location.probe_layout().await.map_err(UniError::Internal)? {
                uni_store::location::LayoutProbe::Recorded(layout) => (layout, false),
                uni_store::location::LayoutProbe::Inferred(layout) => (layout, !read_only),
                uni_store::location::LayoutProbe::LegacyPrefixed { root_files } => {
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "The store at {root} looks like one written by uni-db 5.3.0 or older, \
                     which kept a prefixed store's metadata at the bucket root: its tables \
                     are under the prefix, but its catalog is not, and the bucket root holds \
                     {files}. Several prefixes may share those files, so they are not \
                     adopted automatically. To open this store, copy the bucket root's \
                     catalog/ (and, for a remote-only store, wal/ and id_allocator.json) \
                     under the prefix, then open it again. See the storage documentation \
                     on stores written before 6.0.",
                        root = location.root_uri(),
                        files = root_files.join(", "),
                    )));
                }
            };

        // One writer per store: take the lock (local) or lease (object store)
        // before the first write. Read-only handles take neither, and their
        // fence starts tripped: storage, the fork registry and every Lance
        // commit refuse a write through them.
        let fence = if read_only {
            uni_store::lease::WriteFence::read_only()
        } else {
            uni_store::lease::WriteFence::new()
        };
        let mut write_lease = write_lease;
        let writer_hold = if read_only {
            None
        } else {
            let lease_cfg = &config.writer_lease;
            writer_lock::acquire(
                &mut write_lease,
                &location,
                hybrid_dir.as_deref(),
                uni_store::lease::LeaseSettings {
                    ttl: lease_cfg.ttl,
                    renew_interval: lease_cfg.renew_interval,
                    acquire_grace: lease_cfg.acquire_grace,
                    clock_skew: lease_cfg.clock_skew,
                },
                &fence,
            )
            .await?
        };
        taken.clone_from(&writer_hold);
        if record_layout {
            location
                .write_layout_marker(layout)
                .await
                .map_err(UniError::Internal)?;
        }

        let data_store = location.meta_store();
        // The store the WAL and ID allocator use, when it is not `data_store`.
        let local_store_opt: Option<Arc<dyn ObjectStore>> = match &hybrid_dir {
            Some(dir) => Some(Arc::new(
                LocalFileSystem::new_with_prefix(dir).map_err(|e| UniError::Io(e.into()))?,
            )),
            None => None,
        };
        // The local directory those live in, when there is one.
        let wal_fs_root: Option<PathBuf> = hybrid_dir
            .clone()
            .or_else(|| location.fs_root().map(Path::to_path_buf));

        // Canonical schema location in metadata catalog.
        let schema_obj_path = object_store::path::Path::from("catalog/schema.json");
        // Legacy schema location used by older builds.
        let legacy_schema_obj_path = object_store::path::Path::from("schema.json");

        // Backward-compatible schema path migration:
        // if catalog/schema.json is missing but root schema.json exists,
        // copy root schema.json to catalog/schema.json.
        let has_catalog_schema = match data_store.get(&schema_obj_path).await {
            Ok(_) => true,
            Err(object_store::Error::NotFound { .. }) => false,
            Err(e) => return Err(UniError::Internal(e.into())),
        };
        // A read-only open writes nothing: it reads the legacy file in place.
        let mut schema_load_path = schema_obj_path.clone();
        if !has_catalog_schema && read_only {
            match data_store.head(&legacy_schema_obj_path).await {
                Ok(_) => schema_load_path = legacy_schema_obj_path.clone(),
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(UniError::Internal(e.into())),
            }
        } else if !has_catalog_schema {
            match data_store.get(&legacy_schema_obj_path).await {
                Ok(result) => {
                    let bytes = result
                        .bytes()
                        .await
                        .map_err(|e| UniError::Internal(e.into()))?;
                    data_store
                        .put(&schema_obj_path, bytes.into())
                        .await
                        .map_err(|e| UniError::Internal(e.into()))?;
                    info!(
                        legacy = %legacy_schema_obj_path,
                        target = %schema_obj_path,
                        "Migrated legacy schema path to catalog path"
                    );
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(UniError::Internal(e.into())),
            }
        }

        // Load schema (SchemaManager::load creates a default if missing)
        // Schema is always in data_store (Remote or Local)
        let schema_manager = Arc::new(
            SchemaManager::load_from_store(data_store.clone(), &schema_load_path)
                .await
                .map_err(UniError::Internal)?,
        );
        // A store in a local directory keeps the catalog under it; a restore
        // syncs it there before clearing its intent.
        if !is_hybrid && let Some(root) = location.fs_root() {
            schema_manager.set_local_file(root.join(schema_obj_path.as_ref()));
        }
        // The primary catalog (schema, Locy rules) is written only by a
        // handle that holds the store: a read-only handle's gate is closed
        // from the start, a writer's closes with its fence.
        let catalog_gate = if read_only {
            let closed = uni_store::lease::WriteFence::new();
            closed.trip("the handle is read-only");
            closed
        } else {
            Arc::clone(&fence)
        };
        schema_manager.set_write_gate(Arc::clone(&catalog_gate) as _);

        // Hoisted above the persisted-Locy-rule load below, which needs the
        // registry to compile rules against a registry-backed monotonicity
        // oracle. Nothing between here and its previous position depended on
        // it, and it still precedes the `Arc::new(storage)` wrap that
        // `set_plugin_registry` requires.
        // Plugin registry is built early so `PropertyManager` can
        // share it for registry-dispatched CRDT merges. Built-ins are
        // registered against this same Arc below; the registry is
        // shared by-reference, so the registrations are visible to
        // every later consumer.
        //
        // Built BEFORE the StorageManager is wrapped in `Arc` so the same
        // registry can be stamped onto it via `set_plugin_registry`, wiring
        // the durable CRDT merge paths (compaction, L0 flush) to the same
        // provider set that governs `PropertyManager`. Behavior-preserving
        // when no `CrdtKindProvider` is registered (native `try_merge`).
        let plugin_registry = Arc::new(uni_plugin::PluginRegistry::new());
        // A name is the graph's or a plugin's, never both: each asks the other
        // before it takes one.
        let claims = Arc::downgrade(&plugin_registry);
        schema_manager.set_name_claims(claims);
        plugin_registry.watch_schema(&schema_manager);
        // M11 A.2: pass the data directory so `SystemLabelPersistence`
        // can be wired as the meta-plugin persistence backend. Remote /
        // object-store URIs (those containing "://") have no local
        // sidecar root — for those, persistence falls back to
        // `NullPersistence`.
        let persistence_data_path: Option<std::path::PathBuf> = wal_fs_root.clone();
        // The `db.functions()` registry, shared by the query executors and
        // by every trigger-predicate compile (declaration and commit).
        // Functions registered on the builder are in place before WAL
        // recovery and declared-trigger reactivation compile any predicate.
        let custom_functions = Arc::new(std::sync::RwLock::new({
            let mut registry = uni_query::CustomFunctionRegistry::new();
            for (name, func) in functions {
                registry.register(name, func);
            }
            registry
        }));
        let builtin_install = register_builtin_plugins(
            &plugin_registry,
            persistence_data_path.as_deref(),
            &custom_functions,
            read_only,
        )
        .map_err(|e| UniError::Internal(anyhow::Error::new(e)))?;
        let custom_persistence_sink = builtin_install.cypher_sink;
        let builtin_plugins = builtin_install.plugins;

        // Load and recompile persisted Locy rules (catalog/locy_rules.json).
        // A missing file yields an empty registry; a rule that no longer
        // compiles fails the open unless `skip_invalid_locy_rules` is set.
        let locy_rules_obj_path = object_store::path::Path::from("catalog/locy_rules.json");
        let (locy_rule_persister, persisted_locy_sources) =
            locy_rule_catalog::LocyRulePersister::load(
                data_store.clone(),
                locy_rules_obj_path,
                Arc::clone(&catalog_gate),
            )
            .await?;
        let loaded_locy_registry = impl_locy::build_locy_registry_from_persisted(
            &persisted_locy_sources,
            skip_invalid_locy_rules,
            &uni_query::PluginContext {
                instance: Some(Arc::clone(&plugin_registry)),
                ..Default::default()
            },
        )?;
        let locy_rule_persister = Arc::new(locy_rule_persister);

        // Declarations (and the restore and recovery paths that redo their
        // storage half on open) judge the values a property already holds by
        // the write path's rule; see `uni_store::storage::declared_values`.
        uni_store::storage::declared_values::install_coercion(uni_query::coerce_declared_value);

        // Tables, indexes and snapshot manifests, under the location's table
        // root, with both object-store clients configured from one map.
        let mut storage = StorageManager::new_with_location(
            &location,
            layout,
            schema_manager.clone(),
            config.clone(),
        )
        .await
        .map_err(UniError::Internal)?;
        if let Some(local) = &local_store_opt {
            storage.set_local_store(Arc::clone(local));
        }
        storage.set_write_fence(Arc::clone(&fence));

        // Stamp the registry onto the owned StorageManager (before it is
        // shared) so compaction and L0 flush route custom CRDT merges through
        // it, matching the `PropertyManager` wiring below.
        storage.set_plugin_registry(Arc::clone(&plugin_registry));

        // A read-only handle does not own the writer, so its adjacency CSR is
        // not kept current by `insert_edge` and must be revalidated per read.
        // Confined to this case because revalidation costs a Lance manifest
        // read per source table per query (~0.9ms on a small traversal), and
        // the writer-owning handle provably does not need it. Issue #168.
        storage.set_requires_adjacency_revalidation(read_only);

        let storage = Arc::new(storage);

        // A handle dropped on this path a moment ago may still be inside a
        // compaction pass (a `current_thread` runtime cannot join it on drop).
        // Its table overwrites would discard this handle's first writes, so a
        // writable open waits it out. A no-op when nothing holds the lock.
        if !read_only {
            storage
                .wait_for_foreign_compaction(FOREIGN_COMPACTION_WAIT)
                .await
                .map_err(UniError::Internal)?;
        }

        // The fork registry, from the metadata store (the same store the
        // snapshot manager uses).
        let fork_registry = Arc::new(
            uni_store::fork::ForkRegistryHandle::load(data_store.clone())
                .await
                .map_err(|e| match e {
                    UniError::Internal(inner) => UniError::Internal(inner),
                    other => UniError::Internal(anyhow::anyhow!(other.to_string())),
                })?,
        );
        fork_registry.set_write_fence(Arc::clone(&fence));
        // Before anything below can clean up old versions, compaction first of
        // all: forks made by earlier releases need their fork points pinned.
        if !read_only && !fork_registry.snapshot().await.fork_points_pinned {
            let head = storage.head_backend();
            match (head.table_names().await, head.branching()) {
                (Ok(tables), Some(branching)) => {
                    uni_store::fork::recovery::pin_fork_points(
                        &fork_registry,
                        &tables,
                        branching.as_ref(),
                    )
                    .await;
                }
                (Err(e), Some(_)) => tracing::warn!(
                    "the tables of the store could not be listed to protect its forks against \
                     version cleanup; the next open tries again: {e:#}"
                ),
                (_, None) => {}
            }
        }

        // Create shutdown handle
        let shutdown_handle = Arc::new(ShutdownHandle::new(Duration::from_secs(30)));

        // Start background compaction with shutdown signal
        // Compaction rewrites tables: the writer's job, never a reader's.
        if !read_only {
            let compaction_handle = storage
                .clone()
                .start_background_compaction(shutdown_handle.subscribe());
            track_task_with_scratch_claim(
                &shutdown_handle,
                scratch_dir.as_ref(),
                compaction_handle,
            );
        }

        // Initialize property manager. Its cache is bounded by `cache_size`
        // bytes of (estimated) property values; it used to be bounded by
        // `cache_size / 1024` entries, which let large values (vectors) retain
        // several times the configured size.
        let prop_manager = Arc::new(PropertyManager::with_plugin_registry(
            storage.clone(),
            schema_manager.clone(),
            config.cache_size,
            plugin_registry.clone(),
        ));

        // Setup stores for WAL and IdAllocator (needed for version recovery check)
        let id_store = local_store_opt
            .clone()
            .unwrap_or_else(|| data_store.clone());
        let wal_store = local_store_opt
            .clone()
            .unwrap_or_else(|| data_store.clone());

        // Reconcile an interrupted bulk load before reading the latest snapshot:
        // a crash between the per-label and main table commits would otherwise
        // leave them divergent. Recovery rolls an uncommitted load back, or rolls
        // a committed-but-unfinalized one forward (it may flip the latest pointer,
        // so it must run first). A no-op when no marker is present (H9). The
        // loads it completes whose events were not delivered are delivered
        // once the database's event machinery exists, below.
        // Recovery writes, so it is the writer's; a reader sees the store as
        // the crash left it until a writer opens.
        // Reads see the table versions the latest manifest names (its read
        // cut). A writable handle records its commits from here, so a
        // manifest a recovery below saves names every table.
        storage
            .begin_read_cut(!read_only)
            .await
            .map_err(UniError::Internal)?;
        if !read_only {
            schema_manager.set_catalog_publisher(storage.catalog_publisher());
        }
        // Before anything reads rows by the names in the catalog, a recovery
        // below included: the rename or drop of a property may be in the
        // tables and not in the catalog yet.
        uni_store::storage::property_change::recover_interrupted_change(&storage, !read_only)
            .await
            .map_err(UniError::Internal)?;
        let recovered_loads = if read_only {
            Vec::new()
        } else {
            uni_bulk::recover_interrupted_bulk_load(&storage)
                .await
                .map_err(UniError::Internal)?
        };
        // A snapshot restore cut short rewinds the rest of the store and
        // publishes its manifest, so it too runs before the latest snapshot is
        // read.
        if !read_only {
            uni_store::snapshot::restore::recover_interrupted_restore(&storage)
                .await
                .map_err(UniError::Internal)?;
        }

        // Determine start version and WAL high water mark from latest snapshot.
        // Detects and recovers from a lost manifest pointer.
        let mut latest_snapshot = storage
            .snapshot_manager()
            .load_latest_snapshot()
            .await
            .map_err(UniError::Internal)?;
        // A writer may have replaced the state since a reader took its cut and
        // its catalog; both are then taken again.
        while read_only
            && latest_snapshot
                .as_ref()
                .is_some_and(|latest| storage.store_states().is_other(latest.restores))
        {
            storage
                .begin_read_cut(false)
                .await
                .map_err(UniError::Internal)?;
            uni_store::storage::property_change::recover_interrupted_change(&storage, false)
                .await
                .map_err(UniError::Internal)?;
            latest_snapshot = storage
                .snapshot_manager()
                .load_latest_snapshot()
                .await
                .map_err(UniError::Internal)?;
        }

        // The manifest the store resumes from, for its ID marks.
        let mut recovered_manifest = latest_snapshot.clone();
        // Labels and edge types whose tables a crashed first flush's discard
        // emptied: their indexes are rebuilt, as after a reconcile.
        let mut first_flush_discarded: Vec<String> = Vec::new();
        let (start_version, wal_high_water_mark) = if let Some(ref snapshot) = latest_snapshot {
            (
                snapshot.version_high_water_mark + 1,
                snapshot.wal_high_water_mark,
            )
        } else {
            // No latest snapshot — fresh DB or lost manifest? A listing that
            // fails answers neither, so it fails the open: taken for "fresh",
            // it started the store over at version 0 under its stored rows.
            let has_manifests = storage
                .snapshot_manager()
                .has_any_manifests()
                .await
                .map_err(UniError::Internal)?;

            // The same local root as the primary WAL below, so a `<db>/wal`
            // that is not a directory fails here instead of reading as an
            // empty log; and the error propagates, since taking "cannot tell"
            // for "no WAL" opened the store as if it had no unpublished
            // commits.
            let wal_check =
                WriteAheadLog::new(wal_store.clone(), object_store::path::Path::from("wal"))
                    .with_local_root(persistence_data_path.clone());
            let has_wal = wal_check.has_segments().await.map_err(UniError::Internal)?;

            if has_manifests {
                // Manifests exist but latest pointer is missing — try to recover from manifests
                let newest = storage
                    .snapshot_manager()
                    .newest_snapshot()
                    .await
                    .map_err(UniError::Internal)?;
                if let Some(manifest) = newest {
                    tracing::warn!(
                        "Latest snapshot pointer missing but found manifest '{}'. \
                         Recovering version {}.",
                        manifest.snapshot_id,
                        manifest.version_high_water_mark
                    );
                    let resume = (
                        manifest.version_high_water_mark + 1,
                        manifest.wal_high_water_mark,
                    );
                    recovered_manifest = Some(manifest);
                    resume
                } else {
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "Snapshot manifests directory exists but contains no valid manifests. \
                         Possible data corruption."
                    )));
                }
            } else if has_wal {
                // WAL and no manifests. Two very different situations share this
                // shape, and which one it is turns on whether any L1 data exists:
                //
                // * **Never flushed** (issue #275). The manifest is written only
                //   by a flush, so a crash inside the first-flush window — the
                //   `auto_flush_interval` default is 5s — leaves exactly this.
                //   There are no tables, so there are no versions on disk for a
                //   counter starting at 0 to collide with, and the WAL is the
                //   whole truth. Refusing here made every committed write in a
                //   brand-new store permanently unreachable, and the error's own
                //   advice ("delete WAL to start fresh") discarded it.
                //
                // * **Lost manifests** (issue #72). L1 holds rows whose versions
                //   came from a counter this open cannot reconstruct: the WAL is
                //   truncated at each flush, so its records do not bound what L1
                //   already used. `replay_mutations` assigns *fresh* versions
                //   rather than reusing the recorded ones, so replaying from 0
                //   over existing L1 data collides silently. That still fails.
                //
                // `table_names()` is the discriminator the old guard lacked: it
                // asked "manifests?" and "WAL?" but never "is there any L1 data?".
                let tables = storage
                    .backend()
                    .table_names()
                    .await
                    .map_err(UniError::Internal)?;
                if tables.is_empty() {
                    tracing::info!(
                        "No snapshot manifest and no tables: recovering a store that \
                         crashed before its first flush. Replaying WAL from version 0."
                    );
                    (0, 0)
                } else if !read_only && wal_holds_every_commit(&wal_check).await? {
                    // A crash inside the first flush, after it committed tables
                    // and before its manifest: the #275 window, one step later.
                    // Nothing was ever published (no manifest exists) and the
                    // WAL was never truncated (only a published flush truncates
                    // it, and it still starts at its first LSN), so the tables
                    // hold nothing the WAL does not. Discard them as unpublished
                    // commits are discarded, and replay from 0.
                    first_flush_discarded = storage
                        .discard_unpublished_first_flush()
                        .await
                        .map_err(UniError::Internal)?;
                    (0, 0)
                } else if read_only && wal_holds_every_commit(&wal_check).await? {
                    // The same crash, but a read-only handle writes nothing, so
                    // it cannot discard the unpublished tables it would read.
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "Database crashed during its first flush: {} table(s) hold \
                         commits no manifest names, and the WAL holds every commit. \
                         Open it writable once to recover; a read-only open cannot \
                         discard the unpublished tables.",
                        tables.len()
                    )));
                } else {
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "Database has WAL segments and {} table(s) but no snapshot \
                         manifest. Cannot safely determine version counter -- starting \
                         at 0 would reuse versions already present in those tables and \
                         corrupt data. Restore the snapshot manifest or delete WAL to \
                         start fresh.",
                        tables.len()
                    )));
                }
            } else {
                // Truly fresh database
                (0, 0)
            }
        };

        // Roll every table back to the versions the manifest the store
        // resumes from names, before the WAL replays: what is above them was
        // never published (a crashed flush's commits, which the replay writes
        // again, or a stale writer's). A reader reads at those versions.
        let mut stale_index_labels: Vec<String> = Vec::new();
        if read_only {
            if let Some(manifest) = recovered_manifest.as_ref() {
                storage
                    .read_at(manifest)
                    .await
                    .map_err(UniError::Internal)?;
            }
        } else {
            let undone = storage
                .reconcile_read_cut(recovered_manifest.as_ref())
                .await
                .map_err(UniError::Internal)?;
            // An index recorded built over a version the reconcile rolled
            // back is rebuilt.
            let mut undone = undone;
            undone.extend(first_flush_discarded);
            undone.sort_unstable();
            undone.dedup();
            stale_index_labels = storage
                .mark_indexes_stale(&undone)
                .await
                .map_err(UniError::Internal)?;
        }

        // Which WAL a hybrid store follows (`uni_store::runtime::wal_lineage`).
        // Its WAL is local while everything else is remote, so a WAL the store
        // does not follow, still holding commits, is an earlier writer's: a
        // host that crashed or was dropped with unflushed commits and whose
        // store another host has opened since. Replaying it would lay commits
        // made against an older state over newer data, with ids the newer
        // writer may have reused. A store whose WAL lives beside it shares the
        // WAL with every writer and is not checked.
        let mut skip_wal_replay = false;
        if let Some(hybrid_dir) = &hybrid_dir {
            let wal_dir = hybrid_dir.join("wal").display().to_string();
            let local_wal_id = if read_only {
                wal_lineage::load(&wal_store).await
            } else {
                wal_lineage::load_or_create(&wal_store).await.map(Some)
            }
            .map_err(UniError::Internal)?;
            let claimed = wal_lineage::load_claim(&data_store)
                .await
                .map_err(UniError::Internal)?;
            // The directory this WAL lives in: a copy of it (a VM image, an
            // rsync to a standby) carries the WAL's id but not its home.
            let home = wal_lineage::WalHome::of(hybrid_dir);
            let followed = match (&claimed, local_wal_id.as_deref()) {
                (Some(claim), Some(id)) => claim.names(id, Some(&home)),
                (Some(_), None) => false,
                (None, _) => true,
            };
            if !followed {
                let segments = wal_lineage::segments_with_commits(&wal_store)
                    .await
                    .map_err(UniError::Internal)?;
                let local = local_wal_id.as_deref().unwrap_or("unknown");
                if segments == 0 {
                    // Nothing in it to lose: no segments, or only the mark a
                    // clean close seals. A writer moves the marks out of the
                    // way, since replay would read them as its own WAL's once
                    // the store is claimed below.
                    if !read_only {
                        let moved = wal_lineage::set_aside(&wal_store, local)
                            .await
                            .map_err(UniError::Internal)?;
                        tracing::debug!(set_aside = %moved, "set aside an earlier writer's WAL marks");
                    }
                } else if read_only {
                    tracing::warn!(
                        wal = %wal_dir,
                        segments,
                        "this WAL belongs to an earlier writer of the store; a read-only open \
                         ignores it and reads the store as the object store has it"
                    );
                    skip_wal_replay = true;
                } else if set_aside_stale_wal {
                    let moved = wal_lineage::set_aside(&wal_store, local)
                        .await
                        .map_err(UniError::Internal)?;
                    tracing::warn!(
                        wal = %wal_dir,
                        segments,
                        set_aside = %moved,
                        "set aside a WAL from an earlier writer of the store; its unflushed \
                         commits are not in the store"
                    );
                } else {
                    return Err(UniError::StaleWal {
                        store: location.root_uri().to_string(),
                        wal: wal_dir,
                        segments,
                    });
                }
            }
            // A writable open claims the store for its WAL before anything is
            // committed, so an earlier writer's WAL is recognised as such even
            // if this one never flushes.
            if let Some(wal_id) = local_wal_id.as_deref().filter(|_| !read_only)
                && claimed
                    .as_ref()
                    .is_none_or(|c| c.wal_id != wal_id || c.home.as_ref() != Some(&home))
            {
                claim_store(
                    &storage,
                    &data_store,
                    wal_id,
                    &wal_dir,
                    Some(&home),
                    claimed.as_ref(),
                )
                .await?;
            }
        } else if !read_only {
            // The store's WAL is shared by every writer, so nothing here is
            // checked. But a hybrid writer may have claimed the store: it
            // must find, on return, that the store has moved on.
            let claimed = wal_lineage::load_claim(&data_store)
                .await
                .map_err(UniError::Internal)?;
            if let Some(claim) = claimed {
                let wal_id = wal_lineage::load_or_create(&wal_store)
                    .await
                    .map_err(UniError::Internal)?;
                if claim.wal_id != wal_id || claim.home.is_some() {
                    claim_store(&storage, &data_store, &wal_id, "wal", None, Some(&claim)).await?;
                }
            }
        }

        // The allocator never starts below an ID already in use, even when
        // its file is gone (a hybrid store's lost local directory): the
        // manifest records how far it had reserved, and a manifest from
        // before that was recorded falls back to the tables themselves.
        let marks = recovered_manifest
            .as_ref()
            .and_then(|m| Some((m.next_vid?, m.next_eid?)))
            .unwrap_or((0, 0));
        let allocator_file_missing = matches!(
            id_store
                .head(&object_store::path::Path::from("id_allocator.json"))
                .await,
            Err(object_store::Error::NotFound { .. })
        );
        // With the counter file, it and the marks bound every id in use.
        // Without it, the marks alone may not: a manifest from before they
        // were recorded has none, and one published by bulk-load recovery
        // above (before the allocator existed) carries the marks from before
        // the load. The tables are the ground truth then.
        // A read-only handle allocates nothing, so it skips the scan.
        let id_floor = if allocator_file_missing && recovered_manifest.is_some() && !read_only {
            let scanned = storage.scan_id_floor().await.map_err(UniError::Internal)?;
            let floor = (marks.0.max(scanned.0), marks.1.max(scanned.1));
            tracing::info!(
                vid = floor.0,
                eid = floor.1,
                "ID allocator file missing; allocation resumes above the ids in the tables"
            );
            floor
        } else {
            marks
        };
        let allocator = Arc::new(
            IdAllocator::open(
                id_store,
                object_store::path::Path::from("id_allocator.json"),
                1000,
                uni_store::runtime::id_allocator::AllocatorOptions {
                    floor: id_floor,
                    // Only a local directory has no other writer that a lost
                    // update could race.
                    // `Unenforced` is one writer by convention, on a store
                    // that may have no conditional writes at all.
                    allow_unconditional: wal_fs_root.is_some()
                        || matches!(write_lease, Some(multi_agent::WriteLease::Unenforced)),
                },
            )
            .await
            .map_err(UniError::Internal)?,
        );
        if !read_only && allocator.is_past_assigned_ids().await {
            // An earlier release resumed above an id no allocator had given.
            let scanned = storage.scan_id_floor().await.map_err(UniError::Internal)?;
            tracing::warn!(
                vid = scanned.0,
                eid = scanned.1,
                "the ID allocator's marks are past every id it assigns; allocation resumes \
                 above the ids in the tables"
            );
            allocator.restart_at(scanned.0, scanned.1).await;
        }
        storage
            .snapshot_manager()
            .set_id_allocator(allocator.clone());

        // When WAL is enabled the construction is identical for every
        // storage layout (remote-only, hybrid, or local): the only
        // difference is which `wal_store` was resolved above, and
        // `local_store` maps to the FS even behind the ObjectStore trait.
        // For local layouts the data directory is passed as the WAL's
        // local root, enabling fsync-on-flush (LocalFileSystem `put` does
        // not fsync; without it a power loss can drop acknowledged
        // commits). Remote layouts rely on the PUT ack.
        let wal = if config.wal_enabled {
            Some(Arc::new(
                WriteAheadLog::new(wal_store, object_store::path::Path::from("wal"))
                    .with_local_root(persistence_data_path.clone()),
            ))
        } else {
            None
        };

        let writer = Arc::new(
            Writer::new_with_config(
                storage.clone(),
                schema_manager.clone(),
                start_version,
                config.clone(),
                wal,
                Some(allocator),
                None,
            )
            .await
            .map_err(UniError::Internal)?,
        );

        // Per-alias embedding-head requirements across both Vector (dense/multi-vector)
        // and Sparse indexes that carry an auto-embed config.
        let schema_for_embed = schema_manager.schema();
        let required_embed_heads =
            uni_store::runtime::embed_caps::required_embed_heads(&schema_for_embed);

        // A prebuilt runtime (`.xervo_runtime(...)`) already carries its catalog, so it
        // satisfies the embedding-alias requirement just as a `.xervo_catalog(...)` does.
        if !required_embed_heads.is_empty()
            && xervo_catalog.is_none()
            && prebuilt_xervo_runtime.is_none()
        {
            return Err(UniError::Internal(anyhow::anyhow!(
                "Uni-Xervo catalog is required because schema has vector indexes with embedding aliases"
            )));
        }

        let xervo_runtime = if let Some(runtime) = prebuilt_xervo_runtime {
            // A prebuilt runtime carries its own catalog, so the alias set can be
            // verified but the per-alias capability check below cannot: that needs
            // `spec.task`, and uni-xervo keeps `lookup_spec` private. An alias bound
            // to the wrong task therefore still surfaces at first embed rather than
            // here. Presence is the half that is reachable, and it catches the likely
            // misuse — sharing a runtime into a database whose schema needs an alias
            // the runtime's catalog never had.
            for alias in required_embed_heads.keys() {
                if !runtime.contains_alias(alias).await {
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "Missing Uni-Xervo alias '{}' referenced by vector index embedding config",
                        alias
                    )));
                }
            }
            Some(runtime)
        } else if let Some(catalog) = xervo_catalog {
            // Capability check (#129/#130): each alias's task must produce — from a text
            // source — every embedding head its bound columns require. A hybrid alias
            // (e.g. BGE-M3) covers any subset; a single-task alias covers only its own
            // head. This replaces the old blanket `task != Embed` check, which wrongly
            // rejected hybrid / multi-vector / sparse aliases at reopen, and additionally
            // validates sparse aliases (previously unchecked).
            for (alias, required) in &required_embed_heads {
                let spec = catalog.iter().find(|s| &s.alias == alias).ok_or_else(|| {
                    UniError::Internal(anyhow::anyhow!(
                        "Missing Uni-Xervo alias '{}' referenced by vector index embedding config",
                        alias
                    ))
                })?;
                let supported = uni_store::runtime::embed_caps::text_embedding_heads(spec.task);
                if !supported.contains(required.heads) {
                    let offending: Vec<&str> = required
                        .columns
                        .iter()
                        .filter(|(_, head)| !supported.contains(*head))
                        .map(|(col, _)| col.as_str())
                        .collect();
                    return Err(UniError::Internal(anyhow::anyhow!(
                        "Uni-Xervo alias '{alias}' (task {:?}) cannot produce the embedding \
                         head(s) required by column(s) {:?}: alias supports {:?}, columns \
                         require {:?}",
                        spec.task,
                        offending,
                        supported,
                        required.heads
                    )));
                }
            }

            Some(crate::api::xervo::build_model_runtime(catalog).await?)
        } else {
            None
        };

        if let Some(ref runtime) = xervo_runtime {
            writer
                .set_xervo_runtime(runtime.clone())
                .map_err(UniError::Internal)?;
        }
        // The writer computes the columns of expression indexes on every write
        // route, with this database's functions.
        writer
            .set_generated_columns(Arc::new(
                uni_query::query::generated_columns::GeneratedColumnEvaluator::new(
                    Arc::clone(&plugin_registry),
                    Arc::clone(&custom_functions),
                ),
            ))
            .map_err(UniError::Internal)?;

        // Replay the WAL to restore *committed* mutations that had not yet been
        // flushed to L1. The WAL is appended at commit time, and only entries
        // with LSN > wal_high_water_mark (the snapshot manifest's mark) are
        // replayed, so this is exactly the committed-but-unflushed suffix and
        // cannot double-apply.
        //
        // Commits in it that the crashed process made durable but never
        // announced are announced at the end of the open, once the broadcaster
        // and the reactivated declared triggers exist; their places in the
        // announcement order are taken now (see `wal_recovery`). A read-only
        // open has nothing to announce with.
        let recovered_commits = if skip_wal_replay {
            Default::default()
        } else {
            let (replayed, recovered_commits) = wal_recovery::replay_wal(
                &writer,
                &storage,
                &prop_manager,
                &plugin_registry,
                &custom_functions,
                wal_high_water_mark,
                !read_only,
            )
            .await?;
            // Before anything is written to the log. A torn last segment with
            // another behind it is damage no open may skip.
            if !read_only {
                writer
                    .set_aside_torn_wal_tail()
                    .await
                    .map_err(UniError::Internal)?;
            }
            if replayed > 0 {
                info!("WAL recovery: replayed {} mutations", replayed);
                writer.raise_id_floor_from_l0().await;
            }
            storage.learn_names_of_catalog();
            // Replay re-resolves edge types by name and may intern a
            // schemaless one the catalog never saved (a crash between a
            // commit and its schema save). Save it before a flush moves the
            // edges into `deltas_{type}_*`, where only the name finds them.
            if !read_only {
                schema_manager
                    .save_if_dirty()
                    .await
                    .map_err(UniError::Internal)?;
                // Committed rows without a value for a property declared NOT
                // NULL (written before it was enforced) would fail every flush:
                // the declaration is relaxed, as over a populated entity.
                writer
                    .relax_replayed_not_null()
                    .await
                    .map_err(UniError::Internal)?;
            }
            recovered_commits
        };
        // A WAL segment or latest manifest written by a binary that does not
        // enforce declared edge endpoints voids the catalog's conformance
        // records; a read-only open downgrades its in-memory view only.
        writer
            .distrust_conformance_after_unmarked_writes(!read_only)
            .await
            .map_err(UniError::Internal)?;
        warn_unrecorded_not_null(&schema_manager, read_only).await?;
        // A bulk load completed by recovery above, before the WAL was
        // replayed, has its edges' declared endpoints checked now, when a
        // label removal still in the WAL is visible.
        uni_bulk::check_recovered_bulk_endpoints(&storage, &writer, !read_only)
            .await
            .map_err(UniError::Internal)?;
        // Which edge holds which key, before the first write asks: a compacted
        // edge cannot be found by a filter. Only edge types with a UNIQUE or
        // relationship-key constraint cost anything here.
        if !read_only {
            writer
                .prepare_edge_keys()
                .await
                .map_err(UniError::Internal)?;
        }
        // Rows this open copies into label tables, for the counts of the manifest.
        let mut backfilled_rows = Vec::new();
        // What earlier releases left wrong in the store is mended before it
        // serves (`uni-store/src/storage/repairs.rs`). First the tables they
        // deleted, which everything after this reads.
        #[cfg(feature = "lance-backend")]
        if !read_only {
            backfilled_rows.extend(
                storage
                    .refill_staging_labels()
                    .await
                    .map_err(UniError::Internal)?,
            );
            fail::fail_point!("storage::repair-after-staging");
        }
        // A label declaration whose backfill a crash cut short (#304): the
        // catalog may already declare the label while its flushed rows are
        // still only in the main table. Finished here, before any write can
        // race it. The labels' indexes were built over the label table as it
        // stood, so each recovered label with an index is rebuilt below, once
        // the index machinery is up.
        let recovered_backfills = if read_only {
            Vec::new()
        } else {
            storage
                .recover_label_backfills()
                .await
                .map_err(UniError::Internal)?
        };
        backfilled_rows.extend(recovered_backfills.iter().cloned());
        // A scalar index recorded before its property's type had a key (a
        // #356-era catalog, or a property typed after the index was declared)
        // is upgraded to a keyed one here, before the store serves: the key
        // is filled by a table rewrite, which a flush never runs and a fork
        // cannot. A read-only handle writes nothing.
        #[cfg(feature = "lance-backend")]
        if !read_only {
            let upgraded = storage
                .index_manager()
                .upgrade_keyed_indexes()
                .await
                .map_err(UniError::Internal)?;
            // An index the catalog records ONLINE or BUILDING with no
            // artifact behind it (a crash between a declaration's publish and
            // its build, or mid-rebuild) is marked STALE and rebuilt.
            let reconciled = storage
                .index_manager()
                .reconcile_index_artifacts()
                .await
                .map_err(UniError::Internal)?;
            // A vector index left without a usable artifact is built.
            let built = storage.index_manager().build_missing_vector_indexes().await;
            let built = built.map_err(UniError::Internal)?;
            if !upgraded.is_empty() || !reconciled.is_empty() || !built.is_empty() {
                storage.publish_cut().await.map_err(UniError::Internal)?;
            }
            storage
                .repair_stored_rows(fork_registry.is_stored().await)
                .await
                .map_err(UniError::Internal)?;
            // Vertices an older binary bulk-loaded without registering them
            // in their label's UID index are registered once, so fork promote
            // finds them. After the conformance check above, which reads the
            // latest manifest's writer features before this publishes one.
            storage
                .register_missing_uids()
                .await
                .map_err(UniError::Internal)?;
        }
        // Counted once the repairs are recorded: this takes the manifest the
        // next flush starts from, which must have their marks.
        for (label, rows) in &backfilled_rows {
            writer
                .record_backfilled_rows(label, *rows)
                .await
                .map_err(UniError::Internal)?;
        }

        // Wire up IndexRebuildManager for post-flush automatic rebuild scheduling
        let mut auto_rebuild_manager = None;
        if !read_only && config.index_rebuild.auto_rebuild_enabled {
            let rebuild_manager = Arc::new(
                uni_store::storage::IndexRebuildManager::new(
                    storage.clone(),
                    schema_manager.clone(),
                    config.index_rebuild.clone(),
                )
                .await
                .map_err(UniError::Internal)?,
            );

            let handle = rebuild_manager
                .clone()
                .start_background_worker(shutdown_handle.subscribe());
            track_task_with_scratch_claim(&shutdown_handle, scratch_dir.as_ref(), handle);

            if !stale_index_labels.is_empty() {
                rebuild_manager.enqueue(std::mem::take(&mut stale_index_labels));
            }
            writer
                .set_index_rebuild_manager(Arc::clone(&rebuild_manager))
                .map_err(UniError::Internal)?;
            auto_rebuild_manager = Some(rebuild_manager);
        }

        // Full-text indexes built before the built-in analysis changed (a
        // dependency upgrade revised the stop-word lists) hold terms a query
        // is no longer analyzed into: a word that stopped being a stop word
        // is searched for and is not in the index. Nothing errors, so say so.
        // With automatic rebuilds on they are queued now, not at the next
        // flush that happens to check; otherwise the rebuild is the user's.
        if !read_only {
            let schema = schema_manager.schema();
            let mut outdated: Vec<(&str, &str)> = schema
                .indexes
                .iter()
                .filter(|index| index.built_under_outdated_analysis())
                .map(|index| (index.name(), index.label()))
                .collect();
            outdated.sort_unstable();
            if !outdated.is_empty() {
                let names: Vec<&str> = outdated.iter().map(|(name, _)| *name).collect();
                let mut labels: Vec<String> = outdated
                    .iter()
                    .map(|(_, label)| (*label).to_string())
                    .collect();
                labels.dedup();
                match &auto_rebuild_manager {
                    Some(manager) => {
                        tracing::info!(
                            indexes = ?names,
                            "full-text indexes were built under an older analysis revision; \
                             queuing a rebuild"
                        );
                        manager.enqueue(labels);
                    }
                    None => tracing::warn!(
                        indexes = ?names,
                        labels = ?labels,
                        "full-text indexes were built under an older analysis revision and \
                         may miss matches for words that are no longer stop words; rebuild \
                         them (`db.indexes().rebuild(label)`) or enable \
                         `index_rebuild.auto_rebuild_enabled`"
                    ),
                }
            }
        }

        // Start background flush checker for time-based auto-flush
        // A read-only open must not write L1: the auto-flush task calls
        // `flush_to_l1` on tick and on shutdown.
        if !read_only && let Some(interval) = config.auto_flush_interval {
            let writer_clone = writer.clone();
            let mut shutdown_rx = shutdown_handle.subscribe();
            // Flush on the shutdown signal only when nothing else holds L0.
            //
            // With the WAL on, every commit is durable before it returns and a
            // reopen replays it, so a final flush buys only a shorter replay.
            // `shutdown()` flushes before it signals, which leaves this one
            // nothing to do. `Drop` signals without waiting, so this flush ran
            // unawaited: a runtime shutting down after the drop cut it off
            // midway (Lance panics on the cancelled task), and on a temporary
            // database it raced the directory's deletion (#167). Without the
            // WAL, L0 is the only copy, and a best-effort flush is still better
            // than none.
            let flush_on_shutdown = !config.wal_enabled;
            let handle = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(e) = writer_clone.check_flush_in_background().await {
                                tracing::warn!("Background flush check failed: {}", e);
                            }
                        }
                        _ = shutdown_rx.recv() => {
                            if flush_on_shutdown {
                                tracing::info!("Auto-flush shutting down, performing final flush");
                                // Nothing awaits this task's result; `shutdown`'s own flush
                                // reports a failure to its caller.
                                if let Err(e) = writer_clone.flush_to_l1(None).await {
                                    tracing::error!(
                                        error = %e,
                                        "auto-flush: the final flush at shutdown failed; the \
                                         unflushed commits are in the WAL"
                                    );
                                }
                            } else {
                                tracing::info!("Auto-flush shutting down; the WAL holds L0");
                            }
                            break;
                        }
                    }
                }
            });

            track_task_with_scratch_claim(&shutdown_handle, scratch_dir.as_ref(), handle);
        }

        // Track the FlushCoordinator's single-task finalizer (if async
        // flush is enabled) so Uni::shutdown_blocking awaits its exit.
        // Without this, a graceful shutdown may proceed before the
        // finalizer drains its in-heap submissions — losing some
        // recently-streamed flushes (data is still recoverable via
        // WAL replay on next start, but we'd rather not leak fragments
        // unnecessarily).
        if let Some(coord) = writer.flush_coordinator()
            && let Some(handle) = coord.take_finalizer_handle()
        {
            track_task_with_scratch_claim(&shutdown_handle, scratch_dir.as_ref(), handle);
        }
        // A restore or a change of a property whose caller has left writes on;
        // the shutdown waits for it. Weak: the writer must not keep the scratch
        // directory, which its task claims.
        writer.set_task_tracker({
            let shutdown = Arc::clone(&shutdown_handle);
            let scratch = scratch_dir.as_ref().map(Arc::downgrade);
            Arc::new(move |handle| {
                let scratch = scratch.as_ref().and_then(std::sync::Weak::upgrade);
                track_task_with_scratch_claim(&shutdown, scratch.as_ref(), handle);
            })
        });

        let (commit_tx, _) = tokio::sync::broadcast::channel(config.commit_channel_capacity);
        // Lift the L0 tier out BEFORE the writer is dropped on a read-only open.
        // The WAL replay above landed committed-but-unflushed mutations in it;
        // dropping the only handle would make every read on this database
        // silently miss them — a partially-flushed database would answer from
        // its flushed half alone, with no error.
        let l0_manager_field = Some(Arc::clone(&writer.l0_manager));
        if read_only {
            // Those mutations are part of the state read now. A restore, or
            // the rename or drop of a property, begins another, whose manifest
            // covers what was committed before it.
            let (l0, adjacency) = (Arc::clone(&writer.l0_manager), storage.adjacency_manager());
            let gate = Arc::clone(storage.bulk_gate());
            storage.store_states().on_leaving(move || {
                l0.rotate(0, None);
                gate.supersede(|| adjacency.reset());
            });
        }
        // Lift the id allocator out for the same reason as the L0 tier above.
        // A fork (created from a writable handle, opened from any) needs the parent's VID/EID
        // high-water marks to bootstrap the fork's allocator above them;
        // without them the fork started allocating at 0 and its first writes
        // were shadowed by the parent's pre-existing rows at the same VID
        // (issue #169, and exactly the collision `fork::id_alloc`'s rustdoc
        // warns about).
        let id_allocator_field = Some(Arc::clone(&writer.allocator));
        let writer_field = if read_only { None } else { Some(writer) };

        // Run fork recovery before any session is exposed. It resumes any
        // partial fork create or drop left behind by an earlier crash. The
        // registry was loaded above, before compaction started.
        // Phase 4a: apply the configured fork budget cap.
        fork_registry.set_max_forks(config.max_forks).await;
        // Let storage-side DDL reach the registry, so declaring a property
        // can widen live fork branches alongside primary (issue #249).
        storage.set_fork_registry(fork_registry.clone());
        let recovery_store = storage.store();
        let recovery_branching = storage.backend().branching();
        // L3: pass the schema-derived candidate dataset names so recovery can
        // reconstruct and reclaim zombie `fork_{id}_{dataset}` branches left
        // by a create that crashed before recording them in the registry.
        // An unfinished fork may have branched any table on disk, so these are
        // added when there is one.
        let mut recovery_candidates =
            crate::api::fork::fork_candidate_dataset_names(&schema_manager.schema());
        let unfinished = fork_registry
            .snapshot()
            .await
            .forks
            .values()
            .any(|fork| fork.status != uni_common::core::fork::ForkStatus::Active);
        if !read_only && unfinished {
            let on_disk = storage
                .head_backend()
                .table_names()
                .await
                .map_err(UniError::Internal)?;
            recovery_candidates.extend(on_disk);
            recovery_candidates.sort_unstable();
            recovery_candidates.dedup();
        }
        let recovered = if read_only {
            0
        } else {
            uni_store::fork::recovery::recover_forks(
                &fork_registry,
                &recovery_store,
                &recovery_candidates,
                recovery_branching.as_deref(),
            )
            .await
            .map_err(|e| match e {
                UniError::Internal(inner) => UniError::Internal(inner),
                other => UniError::Internal(anyhow::anyhow!(other.to_string())),
            })?
        };
        if recovered > 0 {
            tracing::info!(reconciled = recovered, "fork registry recovery completed");
        }

        // Phase 4a: capture sweeper config + a shutdown subscription
        // before the config is consumed into UniInner.
        let sweeper_interval = config.fork_sweeper_interval;
        let sweeper_disabled = config.disable_fork_sweeper || read_only;
        let sweeper_shutdown_rx = shutdown_handle.subscribe();
        // Phase 5a-impl Step 7: same for the fork index builder.
        let index_builder_interval = config.fork_index_builder_interval;
        let index_builder_threshold = config.fork_index_build_threshold;
        let index_builder_disabled = config.disable_fork_index_builder || read_only;
        let index_builder_shutdown_rx = shutdown_handle.subscribe();

        // Build the cached DataFusion SessionContext template once with all
        // Cypher UDFs pre-registered. Subsequent queries clone this Arc
        // instead of paying ~140 µs to construct a fresh SessionContext and
        // re-register the UDFs every call.
        let df_session_template = {
            // `max_query_memory` is enforced here, in DataFusion's own memory
            // pool, and not only after the fact on the finished result set.
            // The post-hoc check measures what a query *returned*; a query
            // that returns twenty rows can still build a forty-gigabyte hash
            // table on the way there, and nothing observed that.
            //
            // `GreedyMemoryPool` rather than `FairSpillPool`, and not for the
            // reason this comment used to give. It claimed no disk-spill path
            // was configured; `RuntimeEnvBuilder` defaults to
            // `DiskManagerMode::OsTmpDirectory`, so DataFusion's buffering
            // operators can spill, and #202 had already disproved the claim.
            // The full reasoning, and what would change it, is on
            // `Executor::query_runtime`, which makes the same choice.
            //
            // Two honest limits. The pool is on the shared template, so it is
            // a budget across concurrent queries rather than per query — which
            // is the behaviour that actually protects the process. And a pool
            // only accounts allocations that reserve through it: an operator
            // building an Arrow buffer directly (`MutableArrayData`, the
            // allocation behind #184) never asks, so it is still unbounded.
            // This makes the limit real where DataFusion cooperates; it is not
            // a fix for #184.
            let session_config =
                uni_query::query::executor::read::datafusion_session_config(&config);
            let ctx = if config.max_query_memory == 0 {
                datafusion::execution::context::SessionContext::new_with_config(session_config)
            } else {
                let runtime = datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                    .with_memory_pool(Arc::new(
                        datafusion::execution::memory_pool::GreedyMemoryPool::new(
                            config.max_query_memory,
                        ),
                    ))
                    .build_arc()
                    .map_err(|e| UniError::Internal(anyhow::anyhow!(e)))?;
                datafusion::execution::context::SessionContext::new_with_config_rt(
                    session_config,
                    runtime,
                )
            };
            uni_query_functions::df_udfs::register_cypher_udfs(&ctx)
                .map_err(|e| UniError::Internal(anyhow::anyhow!(e)))?;
            Arc::new(ctx)
        };

        // (The framework-wide plugin registry was built earlier in
        // this function so `PropertyManager` could share it for
        // registry-dispatched CRDT merges. `register_builtin_plugins`
        // already ran there.)
        let procedure_registry = Arc::new(uni_query::ProcedureRegistry::new());
        procedure_registry.set_plugin_registry(Arc::clone(&plugin_registry));

        let executor_template = build_executor_template(
            storage.clone(),
            config.clone(),
            writer_field.clone(),
            l0_manager_field.clone(),
            xervo_runtime.clone(),
            procedure_registry.clone(),
            prop_manager.clone(),
            df_session_template.clone(),
        );

        // M11 v1 + FU-5: spawn the deferral-queue tick task. When a
        // local `data_path` is available, use the JSON-sidecar
        // persistence backend (`<data_path>/_system/deferred_triggers.json`)
        // so the queue survives restarts; otherwise fall back to the
        // in-memory queue.
        let defer_queue = match persistence_data_path.as_deref() {
            Some(p) => crate::api::triggers::DeferralQueue::with_persistence(p.to_path_buf()),
            None => crate::api::triggers::DeferralQueue::new(),
        };
        // FU-5: replay any persisted items now that triggers have been
        // re-registered by `register_builtin_plugins` + user
        // `add_plugin`s above this point.
        let _restored = defer_queue.load_from_sidecar(&plugin_registry);

        // WS-E: per-`Uni` EventualConsistency coalescing queue. Wired to
        // the shared `defer_queue` (coalesced fires + back-pressure drains
        // push there) and configured from the flush knobs. Buckets survive
        // across per-commit router rebuilds because this `Arc` lives on
        // `UniInner`.
        let ec_queue = crate::api::triggers::EcQueue::new(
            Some(Arc::clone(&defer_queue)),
            config.ec_flush_interval,
            config.ec_flush_threshold,
        );

        // FU-4: spawn the CDC runtime. Snapshots registered CDC
        // providers, resumes each from its last persisted LSN, and
        // forwards every commit notification as a `CdcBatch`.
        let cdc_runtime = crate::cdc_runtime::CdcRuntime::spawn(
            &plugin_registry,
            commit_tx.subscribe(),
            persistence_data_path.clone(),
            &shutdown_handle,
        );
        {
            let queue = Arc::clone(&defer_queue);
            // WS-E: reuse the one 50ms deferral timer to also flush due
            // EventualConsistency coalescing buckets — no second task.
            let ec = Arc::clone(&ec_queue);
            let mut shutdown_rx = shutdown_handle.subscribe();
            let handle = tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_millis(50));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            // A tick fires deferred triggers (synchronous plugin
                            // calls) and rewrites the fsynced deferral sidecar,
                            // so it runs on the blocking pool: inline, a slow
                            // plugin or disk stalled the executor thread, which
                            // on a `current_thread` runtime is every task.
                            let (ec, queue) = (Arc::clone(&ec), Arc::clone(&queue));
                            let tick = tokio::task::spawn_blocking(move || {
                                uni_plugin::host::allow_blocking(|| {
                                    ec.flush_due(std::time::Instant::now());
                                    queue.tick();
                                });
                            });
                            if let Err(e) = tick.await {
                                tracing::error!(error = %e, "deferral tick did not complete");
                            }
                        }
                        _ = shutdown_rx.recv() => { break; }
                    }
                }
            });
            track_task_with_scratch_claim(&shutdown_handle, scratch_dir.as_ref(), handle);
        }

        // M11: spawn the background-job scheduler driver. The driver
        // polls `Scheduler::tick_at(now)` every
        // `crate::scheduler::DEFAULT_TICK_INTERVAL`, looks up each due
        // job's `BackgroundJobProvider` in the plugin registry, and
        // dispatches it on `spawn_blocking`. Persistence defaults to
        // `MemoryPersistence` until the durable
        // `SystemLabelPersistence` (writes through
        // `uni_system.background_jobs` via the write-enabled
        // `execute_inner_query`) lands in `uni-query`.
        //
        // M11 A.3: the `SchedulerJobHost` is constructed with the
        // storage manager now and the `UniInner` weak ref later
        // (after the inner is wrapped in an Arc) so built-in jobs can
        // reach host services via `JobContext::host`.
        let scheduler_job_host = Arc::new(crate::scheduler::SchedulerJobHost::new(Arc::clone(
            &storage,
        )));
        // M11 A.6: pick durable scheduler persistence when a
        // local data directory is available; fall back to
        // `MemoryPersistence` for remote / in-memory instances.
        let (scheduler_persistence, scheduler_persist_sink) =
            crate::scheduler_persistence::scheduler_persistence_for_data_path(
                persistence_data_path.as_deref(),
            );
        let scheduler_host = crate::scheduler::SchedulerHost::spawn_with_job_host(
            Arc::clone(&plugin_registry),
            scheduler_persistence,
            &shutdown_handle,
            crate::scheduler::DEFAULT_TICK_INTERVAL,
            Some(Arc::clone(&scheduler_job_host)),
        );

        // M11 B.5: register `uni.periodic.{schedule,cancel,list}`
        // procedures with a `SchedulerControl` trait object pointing
        // at the live scheduler. Registration happens after
        // `SchedulerHost::spawn` so the procedures hold a handle to
        // the actual scheduler the driver loop is polling.
        {
            use uni_plugin::{
                AbiRange, Capability, CapabilitySet, Determinism, PluginId, PluginManifest,
                PluginRegistrar, ProvidedSurfaces, Scope, SideEffects as PluginSideEffects,
            };

            // M11 A.2: hand the periodic procedures a control handle
            // pointing at the host (not the bare `Scheduler` primitive)
            // so `uni.periodic.submit` / `iterate` reach
            // `JobHost::execute_write_cypher` via the
            // `SchedulerHost::submit_cypher` override.
            let scheduler_ctrl: Arc<dyn uni_plugin::scheduler::SchedulerControl> =
                Arc::clone(&scheduler_host) as Arc<dyn uni_plugin::scheduler::SchedulerControl>;
            let plugin_id = PluginId::new("uni");
            let caps =
                CapabilitySet::from_iter_of([Capability::Procedure, Capability::ProcedureWrites]);
            let manifest = PluginManifest {
                id: plugin_id.clone(),
                version: env!("CARGO_PKG_VERSION")
                    .parse()
                    .unwrap_or_else(|_| "1.0.0".parse().expect("static version parses")),
                abi: AbiRange::parse("^1").expect("manifest ABI range is valid"),
                depends_on: vec![],
                capabilities: caps.clone(),
                determinism: Determinism::Pure,
                side_effects: PluginSideEffects::Writes,
                scope: Scope::Instance,
                hash: None,
                signature: None,
                provides: ProvidedSurfaces::default(),
                docs: "uni.periodic.* procedures (M11 B.5).".to_owned(),
                metadata: std::collections::BTreeMap::new(),
            };
            // Apply the host's signature policy before activation. The
            // built-in `uni` plugin ships unsigned today; the default
            // `Disabled` policy accepts it. Embedders that opt into
            // `RequireSigned` must also sign this manifest with a key
            // in their trust root.
            uni_plugin::verify::verify_manifest_with_policy(
                &manifest,
                &uni_plugin::verify::TrustRoot::new(),
                uni_plugin::verify::SignaturePolicy::default(),
            )
            .expect("builtin uni manifest must pass the default Disabled policy");
            let mut r = PluginRegistrar::new(plugin_id, &caps, &plugin_registry);
            uni_plugin_builtin::procedures::periodic::register_into(&mut r, &scheduler_ctrl)
                .and_then(|()| r.commit_to_registry())
                .map_err(|e| {
                    UniError::Internal(
                        anyhow::Error::new(e).context("could not register uni.periodic.*"),
                    )
                })?;
        }

        let db = Uni {
            inner: Arc::new(UniInner {
                storage,
                schema: schema_manager,
                properties: prop_manager,
                writer: writer_field,
                uri: uri.clone(),
                l0_manager: l0_manager_field,
                id_allocator: id_allocator_field,
                xervo_runtime,
                config,
                procedure_registry,
                plugin_registry,
                plugins: Arc::new(parking_lot::RwLock::new(HashMap::new())),
                plugin_admin: Arc::new(plugins::PluginAdmin::new(builtin_plugins)),
                owns_plugins: true,
                defer_queue,
                ec_queue,
                scheduler_host: Arc::clone(&scheduler_host),
                shutdown_handle,
                locy_rule_registry: Arc::new(std::sync::RwLock::new(loaded_locy_registry)),
                locy_rule_persister: Some(locy_rule_persister),
                start_time: Instant::now(),
                commit_tx,
                cdc_runtime: Some(cdc_runtime),
                write_lease,
                writer_hold,
                plugin_trust,
                active_session_count: AtomicUsize::new(0),
                total_queries: AtomicU64::new(0),
                total_commits: AtomicU64::new(0),
                custom_functions,
                recovery_trigger_skips: parking_lot::Mutex::new(Vec::new()),
                df_session_template,
                executor_template,
                fork_registry,
                fork_inners: Arc::new(DashMap::new()),
                inflight_tx_count: Arc::new(AtomicUsize::new(0)),
                cached_l0_mutation_count: AtomicUsize::new(0),
                cached_l0_estimated_size: AtomicUsize::new(0),
                cached_wal_lsn: AtomicU64::new(0),
                _temp_dir: scratch_dir.clone(),
                plan_cache: Arc::new(std::sync::Mutex::new(crate::api::session::PlanCache::new(
                    TX_PLAN_CACHE_CAPACITY,
                ))),
                index_rebuild: tokio::sync::OnceCell::new_with(auto_rebuild_manager),
            }),
        };

        // The rows a recovered label backfill copied in postdate its indexes'
        // last build; rebuild them in the background.
        for (label, _) in recovered_backfills {
            if db
                .inner
                .schema
                .schema()
                .indexes
                .iter()
                .any(|i| i.label() == label)
            {
                db.indexes().rebuild(&label, true).await?;
            }
        }

        // The single `HostCypherExecutor` impl the moved plugin-host engines
        // (scheduler job host + persistence sinks) call back through for
        // write-mode Cypher (replaces the per-engine `Weak<UniInner>` they used
        // to hold directly). The executor itself only weakly references
        // `UniInner`, so the host ↔ engine cycle stays leak-free even though the
        // engines hold a strong `Arc<dyn ...>`.
        let host_cypher_exec: Arc<dyn uni_plugin_host::host::HostCypherExecutor> = Arc::new(
            host_executor::UniInnerCypherExecutor::new(Arc::downgrade(&db.inner)),
        );

        // M11 A.3: wire the host Cypher executor into the scheduler's job host
        // so built-in background jobs can reach the host for write-mode Cypher
        // (ttl_sweep, etc.).
        scheduler_job_host.set_host_executor(Arc::clone(&host_cypher_exec));

        // M11 A.7: wire the executor into the meta-plugin persistence sink,
        // for `_DeclaredPlugin` records the declaring transaction cannot hold.
        if let Some(sink) = &custom_persistence_sink {
            sink.set_host_executor(Arc::clone(&host_cypher_exec));
        }
        // M11 A.6: same lazy-wire pattern for the durable scheduler
        // persistence sink (`_BackgroundJob` graph nodes).
        if let Some(sink) = &scheduler_persist_sink {
            sink.set_host_executor(Arc::clone(&host_cypher_exec));
        }

        // Phase 4a: spawn the TTL sweeper (no-op when disabled).
        //
        // The host holds a `Weak<UniInner>` so the task does not extend the
        // database's lifetime; the scheduling/shutdown loop lives in
        // `uni_fork::maintenance`.
        let sweeper_host = Arc::new(fork_maintenance::ForkMaintenanceHostImpl::new(
            Arc::downgrade(&db.inner),
        ));
        if let Some(handle) = uni_fork::maintenance::spawn_sweeper(
            sweeper_host,
            sweeper_interval,
            sweeper_disabled,
            sweeper_shutdown_rx,
        ) {
            track_task_with_scratch_claim(&db.inner.shutdown_handle, scratch_dir.as_ref(), handle);
        }

        // Phase 5a-impl Step 7: spawn the fork index builder (no-op
        // when disabled).
        let index_builder_host = Arc::new(fork_maintenance::ForkMaintenanceHostImpl::new(
            Arc::downgrade(&db.inner),
        ));
        if let Some(handle) = uni_fork::maintenance::spawn_index_builder(
            index_builder_host,
            index_builder_interval,
            index_builder_threshold,
            index_builder_disabled,
            index_builder_shutdown_rx,
        ) {
            track_task_with_scratch_claim(&db.inner.shutdown_handle, scratch_dir.as_ref(), handle);
        }

        // Announce the commits the WAL replay above recovered unannounced,
        // then deliver the events of the bulk loads recovery completed, now
        // that the commit broadcaster, the CDC runtime and the reactivated
        // declared triggers exist. Their announcements are ordered here, so
        // they precede every commit made through the returned handle.
        wal_recovery::deliver_recovered_commits(&db.inner, recovered_commits);
        bulk_events::deliver_recovered_loads(&db.inner, recovered_loads).await;

        // `.schema_file(path)`: declared through the same path as
        // `Uni::load_schema`, once the handle is complete.
        if let Some(schema) = schema_file {
            db.apply_loaded_schema(schema).await?;
        }

        Ok(db)
    }

    /// Open the database, blocking the current thread until it is ready.
    ///
    /// Opening spawns the database's background tasks — auto-flush,
    /// compaction, index rebuilds, the fork sweeper — onto the runtime that
    /// drives it. This drives it on a process-wide runtime that is never shut
    /// down, so those tasks keep running after this call returns. A runtime
    /// built for the call and dropped on return would silently cancel them all
    /// (#290).
    ///
    /// # Errors
    ///
    /// Returns an error if the process-wide runtime cannot be started or if
    /// opening the database fails.
    ///
    /// # Panics
    ///
    /// Panics if called from within an asynchronous execution context; use
    /// [`Self::build`] there.
    pub fn build_sync(self) -> Result<Uni> {
        let rt = uni_store::runtime::io_runtime::io_runtime().map_err(UniError::Io)?;
        rt.block_on(self.build())
    }
}

/// Warns once about `NOT NULL` declarations a catalog saved by an older
/// binary may have lost, and stamps the catalog so later opens are quiet.
///
/// Such a binary recorded a `NOT NULL` declared over existing rows as a
/// plain nullable property, with nothing else in the catalog, so the
/// affected properties cannot be identified: every nullable property is
/// listed as a candidate. Re-applying the schema records the declarations
/// again (`PropertyMeta::required_for_writes`). A read-only handle cannot
/// stamp the catalog, so it warns at every open until a writable one has.
async fn warn_unrecorded_not_null(
    schema_manager: &uni_common::core::schema::SchemaManager,
    read_only: bool,
) -> Result<()> {
    let candidates = schema_manager
        .unrecorded_not_null_candidates()
        .map_err(UniError::Internal)?;
    if candidates.is_empty() {
        return Ok(());
    }
    tracing::warn!(
        writer_feature = uni_common::core::schema::WRITER_FEATURE_NOT_NULL_DECLARATIONS_RECORDED,
        properties = %candidates.join(", "),
        "this catalog was saved by a release that recorded a NOT NULL declared over existing \
         rows as a nullable property and kept no record of the declaration, so which of these \
         nullable properties were declared NOT NULL cannot be told, and none of them is \
         enforced on writes; re-apply your schema (the schema builder's apply() or \
         load_schema) to restore enforcement of its NOT NULL declarations on new writes"
    );
    if !read_only {
        // Stamps the current writer features: the warning is not repeated.
        schema_manager.save().await.map_err(UniError::Internal)?;
    }
    Ok(())
}

#[cfg(test)]
mod fork_inner_tests {
    use super::*;
    use uni_common::core::fork::{ForkId, ForkInfo, SchemaDelta};
    use uni_store::fork::{ForkRegistryHandle, ForkScope};

    /// Smoke test for `UniInner::at_fork`: a fork-scoped inner reads
    /// through the fork's branches and writes through it are gated.
    /// Phase 1 wiring; Day 7's `Session::fork` will exercise it via
    /// the public API end-to-end.
    #[tokio::test]
    async fn at_fork_returns_inner_with_fork_scoped_storage() {
        let db = Uni::in_memory().build().await.unwrap();
        let primary_inner = db.inner.as_ref();

        // Build a registry on a fresh local store. We don't share the
        // primary's object store here — Phase 1's at_fork is a
        // structural test of UniInner construction; the registry only
        // needs to provide an Active ForkInfo to wrap into a ForkScope.
        let dir = tempfile::TempDir::new().unwrap();
        let store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap());
        let registry = Arc::new(ForkRegistryHandle::load(store).await.unwrap());

        let info = ForkInfo::new_pending(ForkId::new(), "smoke", "snap-1", 1);
        registry.begin_create(info).await.unwrap();
        let active = registry
            .finish_create("smoke", Default::default())
            .await
            .unwrap();

        let scope = Arc::new(ForkScope::new(
            Arc::new(active),
            SchemaDelta::empty(),
            registry,
        ));

        let (forked_inner, _, _) = primary_inner.at_fork(scope.clone(), None).await.unwrap();
        assert!(forked_inner.storage.fork_scope().is_some());
        // Phase 2 Day 4: a forked UniInner now carries its own Writer.
        // The Writer's storage is the fork-scoped clone; its allocator
        // is fork-local.
        let writer = forked_inner
            .writer
            .as_ref()
            .expect("Phase 2 fork must carry its own Writer");
        assert!(
            std::sync::Arc::ptr_eq(&writer.storage, &forked_inner.storage),
            "fork Writer's storage should be the fork-scoped storage"
        );
        // Schema is a *fresh* Arc (overlay-merged), not pointer-equal to primary's.
        assert!(!Arc::ptr_eq(&forked_inner.schema, &primary_inner.schema));

        db.shutdown().await.unwrap();
    }
}
