// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Transaction — the explicit write scope.
//!
//! Transactions provide ACID guarantees for multi-statement writes.
//! Changes are isolated until commit.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use metrics;
use tokio_util::sync::CancellationToken;
use tracing::{info, instrument, warn};
use uuid::Uuid;

use crate::api::UniInner;
use crate::api::hooks::QueryType;
use crate::api::impl_locy::LocyRuleRegistry;
use crate::api::impl_query::{CancelScope, ExecuteStartHooks, QueryOverrides};
use crate::api::session::Session;
use crate::api::statement::{CacheUse, StatementRun, TxView};
use crate::api::statement_hooks::{Observation, StatementObserver};
use crate::api::triggers::{MutationEvents, TriggerRouter, tx_id_to_u64};
use crate::api::tx_gate::TxGate;
use crate::shutdown::ShutdownHandle;
use uni_common::core::name_claims::FreeNames;
use uni_common::core::names::{self, NameKind};
use uni_common::{Result, UniError};
use uni_cypher::ast::{Clause, Expr, Query, ReturnClause, ReturnItem, Statement};
use uni_locy::DerivedFactSet;
use uni_plugin::traits::trigger::TriggerContext;

use crate::api::locy_result::LocyResult;
use uni_query::{ExecuteResult, ProfileOutput, QueryCursor, QueryResult, QueryWarning, Row, Value};

/// Snapshot of L0 mutation state, used for before/after comparison in execute operations.
struct L0Snapshot {
    mutation_count: usize,
    mutation_stats: uni_store::runtime::l0::MutationStats,
}

/// Await `fut`, bounded by `timeout`.
///
/// An elapsed deadline surfaces as [`UniError::Timeout`] rather than a `tokio`
/// `Elapsed`.
async fn within<T>(
    timeout: Duration,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let elapsed = || UniError::Timeout {
        timeout_ms: timeout.as_millis() as u64,
    };
    let started = Instant::now();
    let out = tokio::time::timeout(timeout, fut)
        .await
        .map_err(|_| elapsed())??;
    // `tokio::time::timeout` polls the inner future before arming its timer, so
    // a call that finishes inside a single poll returns `Ok` no matter how
    // small the budget. Comparing the elapsed time closes that hole.
    if started.elapsed() > timeout {
        return Err(elapsed());
    }
    Ok(out)
}

/// What hooks and policies see as the text of [`Transaction::apply`].
const APPLY: &str = "<locy-apply>";

/// Transaction isolation level.
///
/// Uses commit-time serialization: `tx()` allocates a private L0 buffer
/// without acquiring the writer lock; the writer lock is only acquired
/// at commit time for WAL + merge.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum IsolationLevel {
    /// Serialized isolation with begin-time writer lock.
    #[default]
    Serialized,
}

impl std::fmt::Display for IsolationLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IsolationLevel::Serialized => write!(f, "Serialized"),
        }
    }
}

// `CommitResult` / `RulePromotionError` are pure value types; they live in
// `uni-plugin-host` (shared with the hooks engine) and are re-exported here so
// `uni_db::api::transaction::CommitResult` and `uni_db::CommitResult` stay
// stable.
pub use uni_plugin_host::commit_result::{CommitResult, RulePromotionError};

/// A database transaction — the explicit write scope.
///
/// Transactions provide ACID guarantees for multiple operations.
/// Changes are isolated until [`commit()`](Self::commit).
///
/// # Concurrency
///
/// Uses commit-time serialization: each transaction owns a private L0 buffer.
/// `tx()` only takes a reader lock (to snapshot the version); the writer lock
/// is acquired briefly per-mutation and once at commit for WAL + merge.
/// Multiple transactions can coexist; isolation is provided by private L0 buffers.
///
/// # Session parameters
///
/// A statement of the transaction reads the parameters of its session as
/// `$session.<key>`, with the values set when the statement starts, not when
/// the transaction began ([`Session::params`]).
///
/// # Drop Behavior
///
/// If dropped without calling `commit()` or `rollback()`, the private L0 is
/// simply discarded (no writer lock needed) and a warning is logged if dirty.
pub struct Transaction {
    pub(crate) db: Arc<UniInner>,
    /// Private L0 buffer — mutations within this transaction are routed here.
    pub(crate) tx_l0: Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
    /// Per-transaction VID/EID reservoir. Bulk-reserves from the global
    /// `IdAllocator` and hands out IDs without re-locking — amortizes the
    /// allocator's `tokio::Mutex` across the tx's mutations.
    pub(crate) id_reservoir: Arc<uni_store::runtime::TxIdReservoir>,
    /// Session-level write guard (set false on complete)
    session_write_guard: Arc<std::sync::atomic::AtomicBool>,
    /// Session's rule registry (for rule promotion on commit)
    session_rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
    /// Transaction-scoped rule registry
    pub(crate) rule_registry: Arc<std::sync::RwLock<LocyRuleRegistry>>,
    /// Session's metrics counters (for commit/rollback tracking)
    session_metrics: Arc<crate::api::session::SessionMetricsInner>,
    /// The state this transaction shares with the handles prepared in it:
    /// whether it still takes statements, and its `FOR UPDATE` row locks.
    ///
    /// Every statement runs through [`TxGate::run`], so a failed one makes
    /// the transaction rollback-only: further statements and `commit()` are
    /// refused with [`UniError::TransactionRollbackOnly`], and only
    /// `rollback()`/drop succeed, discarding the half-applied private L0.
    pub(crate) gate: Arc<TxGate>,
    /// Whether the phased `on_abort` hooks already ran for this transaction.
    abort_fired: bool,
    id: String,
    /// Session ID (for commit notifications and hooks).
    session_id: String,
    start_time: Instant,
    started_at_version: u64,
    /// The session's default query timeout (a session template's), applied
    /// to every statement here that sets none of its own.
    pub(crate) query_timeout: Option<Duration>,
    /// Child cancellation token derived from the session's parent token.
    cancellation_token: CancellationToken,
    /// Hooks inherited from the session.
    hooks: Vec<Arc<dyn crate::api::hooks::SessionHook>>, // Flattened from session's HashMap
    /// The session's observer: this transaction's statements read the session's
    /// parameters, and report to its hooks and counters.
    pub(crate) observer: StatementObserver,
    /// The session's plugin context, captured at begin: its plugin registry
    /// (resolved first) and the instance registry, which every statement of
    /// this transaction resolves procedures, functions and aggregates in and
    /// every Locy program is compiled against, and its principal (if any),
    /// which drives the M6a.3 write/schema/dbms authz consultation in
    /// `Self::execute` and the authorization of the Locy programs this
    /// transaction runs.
    pub(crate) plugins: uni_query::PluginContext,
    /// What this transaction's procedures changed outside the graph (declared
    /// plugins), settled with it. Every statement reaches it through
    /// `plugins`.
    effects: Arc<uni_plugin::host::TransactionEffects>,
    /// Pinned L0 snapshot for snapshot-isolated reads (Component C1). Captured at
    /// begin (after `occ_read_seq`), threaded into reads via the executor.
    /// Released (`take`n) at the start of commit/rollback — **before** the
    /// commit-time freeze check — so a transaction's own pin never makes its own
    /// commit freeze; only a *concurrent* reader's pin does. `None` after release
    /// (or on an abandoned tx, dropped via `Arc`).
    ///
    /// Behind a `Mutex` for interior mutability: a `FOR UPDATE` acquisition on a
    /// still-fresh transaction RE-PINS this to lock-acquisition time so the
    /// locked read sees the latest committed value (see [`TxGate::lock_for_update`]).
    ///
    /// Always present; only set to `Some` when `UniConfig::ssi_enabled` is `true`.
    /// Shared so a `tx.prepare(...)` [`PreparedQuery`] can read the *live*
    /// snapshot at execute time (it is pinned lazily on first freeze, so a
    /// value captured at prepare time could be stale).
    snapshot: Arc<parking_lot::Mutex<Option<uni_store::runtime::SnapshotView>>>,
    /// Ephemeral ("scratch") transaction (G8/E2): writes go to a private L0 over
    /// a pinned read base with an in-memory id allocator, and `commit()` is
    /// refused — the writes are always discarded on drop. This is the cheap
    /// write-isolated per-rollout fork (no Lance branch / registry / WAL).
    ephemeral: bool,
}

/// Asks the `AuthzPolicy` chain for one `write` naming `labels` and
/// `rel_types`, for a write made by a typed method rather than a statement.
/// With `unlabelled`, it also touches a vertex that has no label or whose
/// labels are not known, which counts as every label, as an unlabelled pattern
/// does.
fn authorize_typed_write(
    judge: &uni_query::authz::Judge,
    method: &str,
    labels: &[&str],
    rel_types: &[&str],
    unlabelled: bool,
) -> Result<()> {
    let mut fields = uni_query::authz::AuthzFields::default();
    fields.add_operation("write");
    if unlabelled {
        fields.add_any_label();
    }
    for label in labels {
        fields.add_label(label);
    }
    for rel_type in rel_types {
        fields.add_rel_type(rel_type);
    }
    judge.request(uni_query::authz::AuthzVerb::Write, method, &fields)
}

/// Authorizes the bulk loads of a transaction as its other writes are.
struct LoadAuthorizer {
    schema: Arc<uni_common::core::schema::SchemaManager>,
    plugins: uni_query::PluginContext,
    tx_l0: Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
}

impl LoadAuthorizer {
    fn judge(&self) -> uni_query::authz::Judge {
        uni_query::authz::Judge::new(self.plugins.clone(), Some(self.schema.schema()))
    }
}

impl uni_bulk::AuthorizeLoad for LoadAuthorizer {
    fn is_active(&self) -> bool {
        self.judge().is_active()
    }

    fn may_show(&self) -> uni_common::core::names::MayShow {
        self.judge().may_show()
    }

    fn check(&self, target: uni_bulk::BulkTarget<'_>) -> Result<()> {
        let judge = self.judge();
        match target {
            uni_bulk::BulkTarget::Label(label) => {
                authorize_typed_write(&judge, "<bulk-load>", &[label], &[], false)
            }
            uni_bulk::BulkTarget::Edges {
                edge_type,
                endpoint_labels,
                unlabelled,
            } => {
                // A vertex the load does not know may be this transaction's
                // own, not committed yet.
                let mut own: Vec<String> = Vec::new();
                let mut unknown = false;
                {
                    let tx_l0 = self.tx_l0.read();
                    for vid in unlabelled {
                        let found = tx_l0.get_vertex_labels(*vid).unwrap_or_default();
                        unknown |= found.is_empty();
                        own.extend(found.iter().cloned());
                    }
                }
                let labels: Vec<&str> = endpoint_labels
                    .iter()
                    .chain(&own)
                    .map(String::as_str)
                    .collect();
                authorize_typed_write(&judge, "<bulk-load>", &labels, &[edge_type], unknown)
            }
        }
    }
}

/// Map a writer error into a `UniError`, keeping a typed error the writer
/// raised (e.g. a reserved property name) instead of wrapping it in
/// `Internal`.
fn writer_error(e: anyhow::Error) -> UniError {
    match e.downcast::<UniError>() {
        Ok(typed) => typed,
        Err(other) => UniError::Internal(other),
    }
}

impl Transaction {
    /// A writer call bounded by the statement timeout, like a Cypher write on
    /// this transaction: without it the write throttle's hard band stalls a
    /// bulk call indefinitely. Type-erased so the deep writer future does
    /// not nest inside every caller's future type (it overflowed the
    /// compiler's auto-trait recursion limit under `async_trait`).
    fn bounded_write<'a, T: Send + 'a>(
        &'a self,
        fut: impl std::future::Future<Output = Result<T>> + Send + 'a,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<T>> + Send + 'a>> {
        let timeout = self
            .statement_overrides(None, None)
            .timeout_or(&self.db.config);
        Box::pin(within(timeout, fut))
    }

    pub(crate) async fn new(session: &Session) -> Result<Self> {
        Self::new_with_options(session, None, IsolationLevel::default(), false).await
    }

    /// Begin an ephemeral ("scratch") transaction (G8/E2): write-isolated over a
    /// pinned read base with an in-memory id allocator, `commit()` refused, all
    /// writes discarded on drop.
    pub(crate) async fn new_scratch(session: &Session) -> Result<Self> {
        Self::new_with_options(session, None, IsolationLevel::default(), true).await
    }

    pub(crate) async fn new_with_options(
        session: &Session,
        timeout: Option<Duration>,
        _isolation: IsolationLevel,
        ephemeral: bool,
    ) -> Result<Self> {
        // Ensure no other write context is active on this session
        if session
            .active_write_guard()
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return Err(UniError::WriteContextAlreadyActive {
                session_id: session.id().to_string(),
                hint: "Only one Transaction, BulkWriter, or Appender can be active per Session at a time. Commit or rollback the active one first, or create a separate Session for concurrent writes.",
            });
        }

        // Panic safety: if anything between the compare_exchange above and the
        // Transaction construction below panics, this scopeguard ensures the
        // write guard is cleared so the Session isn't permanently locked.
        // Once the Transaction is successfully constructed, we forget the guard —
        // Transaction's Drop impl takes over cleanup responsibility.
        let write_guard_cleanup = scopeguard::guard(session.active_write_guard().clone(), |g| {
            g.store(false, Ordering::SeqCst);
        });

        let db = session.db().clone();
        let writer_lock = db.writer.clone().ok_or_else(|| {
            // No need to manually clear — scopeguard handles it on early return
            UniError::ReadOnly {
                operation: "start_transaction".to_string(),
            }
        })?;

        // Waits while a snapshot restore replaces what it would read; the
        // private buffer is stamped with the state, which its statements and
        // its commit compare.
        db.storage.store_states().settled().await?;

        // READ lock only — create a private L0 buffer without blocking other writers.
        // This is the key commit-time serialization change: no writer WRITE lock
        // is taken at transaction begin; it's deferred to commit().
        let (started_at_version, tx_l0, id_reservoir) = {
            let writer: &uni_store::Writer = writer_lock.as_ref();
            let l0 = writer.create_transaction_l0();
            let version = l0.read().current_version;
            let batch = db.config.tx_id_reservoir_batch;
            // A scratch tx draws ids from a throwaway in-memory allocator seeded
            // ABOVE the primary's live HWM, so its vids/eids can't collide with
            // pinned base rows and the global `id_allocator.json` is never
            // advanced or rewritten (G8/E2). A normal tx uses the global
            // allocator.
            let reservoir = if ephemeral {
                let (vid_hwm, eid_hwm) = writer.allocator.current_hwm().await;
                let scratch_alloc =
                    uni_store::runtime::id_allocator::IdAllocator::in_memory_seeded(
                        vid_hwm,
                        eid_hwm,
                        batch as u64,
                    )
                    .await
                    .map_err(UniError::Internal)?;
                Arc::new(uni_store::runtime::TxIdReservoir::new(
                    Arc::new(scratch_alloc),
                    batch,
                ))
            } else {
                Arc::new(uni_store::runtime::TxIdReservoir::new(
                    writer.allocator.clone(),
                    batch,
                ))
            };
            (version, l0, reservoir)
        };

        // Component C1: pin the L0 snapshot AFTER `create_transaction_l0` stamped
        // `occ_read_seq`, so the snapshot reflects state >= read_seq — any commit
        // newer than read_seq is then caught by OCC rather than silently read.
        // Only pinned when SSI is enabled; otherwise reads run against live L0.
        //
        // Component C2: pin the L1 tier as well — a StorageManager clone whose
        // scans filter to `_version <= started_at_version`, so a flush
        // completing mid-transaction cannot leak post-snapshot rows. One per
        // transaction (the pinned manager carries a fresh AdjacencyManager).
        // A scratch tx always pins (even with SSI off): its read base must be the
        // version-pinned `pinned_at_version` storage (which SHARES the adjacency
        // manager, so scratch edges written to tx_l0 are visible to traversal)
        // rather than live L0, giving stable read-your-writes isolation (G8/E2).
        let snapshot = if db.config.ssi_enabled || ephemeral {
            let writer: &uni_store::Writer = writer_lock.as_ref();
            let mut snap = writer.l0_manager.pin_snapshot();
            snap.pin_storage(&db.storage);
            Arc::new(parking_lot::Mutex::new(Some(snap)))
        } else {
            Arc::new(parking_lot::Mutex::new(None))
        };

        let id = Uuid::new_v4().to_string();
        info!(transaction_id = %id, "Transaction started");

        // Clone session's rule registry for transaction-scoped modifications
        let session_registry = session.rule_registry().read().unwrap().clone();

        // The session's default transaction timeout (a template's) applies
        // when the builder gave none: `tx()`, `tx_with()` and `scratch()`
        // alike. It used to be read by `tx_with()` only.
        let deadline = timeout
            .or(session.transaction_timeout)
            .map(|d| uni_common::deadline::deadline_after(Instant::now(), d));
        // Child token from session — cancelled when session.cancel() fires
        let cancellation_token = session.cancellation_token().child_token();
        let gate = TxGate::new(
            db.clone(),
            id.clone(),
            deadline,
            cancellation_token.clone(),
            tx_l0.clone(),
            id_reservoir.clone(),
            snapshot.clone(),
        );

        let effects = Arc::new(uni_plugin::host::TransactionEffects::default());
        let tx = Self {
            db,
            tx_l0,
            id_reservoir,
            session_write_guard: session.active_write_guard().clone(),
            session_rule_registry: session.rule_registry().clone(),
            rule_registry: Arc::new(std::sync::RwLock::new(session_registry)),
            session_metrics: session.metrics_inner.clone(),
            gate,
            abort_fired: false,
            id,
            session_id: session.id().to_string(),
            start_time: Instant::now(),
            started_at_version,
            query_timeout: session.query_timeout,
            cancellation_token,
            hooks: session.hooks.values().cloned().collect(),
            observer: session.observer(),
            plugins: session.plugin_context().with_effects(Arc::clone(&effects)),
            effects,
            snapshot,
            ephemeral,
        };

        // Transaction constructed successfully — its Drop impl will clear the
        // write guard, so we disarm the scopeguard.
        std::mem::forget(write_guard_cleanup);

        // Phase 2 Day 11: count this transaction as in-flight on its
        // UniInner so `Uni::drop_fork` can surface the
        // forgot-to-commit case as `ForkInflightTx` rather than
        // proceeding silently. Decrement happens in `Transaction::drop`.
        tx.db.inflight_tx_count.fetch_add(1, Ordering::SeqCst);

        Ok(tx)
    }

    // ── Cypher Reads (sees shared DB + uncommitted writes) ────────────

    /// The transaction's pinned read snapshot — frozen L0 generations
    /// (Component C1) plus the version-pinned L1 storage (Component C2) —
    /// threaded into the executor.
    ///
    /// Returns `Some` for a read-write transaction begun under
    /// `UniConfig::ssi_enabled` (until commit/rollback `take`s it); `None` when
    /// SSI is disabled (nothing was pinned ⇒ live reads) or after release. A
    /// `None` is a safe no-op downstream.
    pub(crate) fn read_snapshot(&self) -> Option<uni_store::runtime::SnapshotView> {
        self.snapshot.lock().clone()
    }

    /// Execute a Cypher query within the transaction.
    /// Reads see the private L0 buffer (uncommitted writes).
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub async fn query(&self, cypher: &str) -> Result<QueryResult> {
        self.gate.run(self.query_inner(cypher)).await
    }

    /// Inner body of [`Self::query`]; [`Self::query`] runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn query_inner(&self, cypher: &str) -> Result<QueryResult> {
        self.query_as(
            cypher,
            QueryType::Cypher,
            HashMap::new(),
            None,
            self.statement_overrides(None, None),
        )
        .await
    }

    /// Runs one statement of this transaction for its rows. The caller runs it
    /// through the gate.
    async fn query_as(
        &self,
        cypher: &str,
        kind: QueryType,
        params: HashMap<String, Value>,
        token: Option<CancellationToken>,
        overrides: QueryOverrides,
    ) -> Result<QueryResult> {
        let (observation, params) = self.start_statement(cypher, kind, params).await?;
        let run = self.statement_run(cypher, kind, params, token, overrides);
        let result = self.with_plugin_scope(self.db.run_text(run)).await;
        observation.finish(result)
    }

    /// [`Self::query_as`], with the profile of the operators.
    async fn profile_as(
        &self,
        cypher: &str,
        kind: QueryType,
        params: HashMap<String, Value>,
        token: Option<CancellationToken>,
        overrides: QueryOverrides,
    ) -> Result<(QueryResult, ProfileOutput)> {
        let (observation, params) = self.start_statement(cypher, kind, params).await?;
        let run = self.statement_run(cypher, kind, params, token, overrides);
        let result = self.with_plugin_scope(self.db.profile_text(run)).await;
        observation.finish(result)
    }

    /// What every statement of this transaction passes before it runs.
    ///
    /// In this order: the transaction still takes statements, the policies
    /// allow it, the before hooks let it through, and the row locks its `FOR
    /// UPDATE` asks for are held. The returned observation reports its end; the
    /// returned parameters are `params` with the session's, for the statement
    /// to run with.
    ///
    /// # Errors
    ///
    /// The refusal of any of them; [`UniError::LockTimeout`] for a row lock
    /// not acquired, and [`UniError::InvalidArgument`] for a `session` among
    /// `params` that hides the session's.
    async fn start_statement(
        &self,
        cypher: &str,
        kind: QueryType,
        params: HashMap<String, Value>,
    ) -> Result<(Observation, HashMap<String, Value>)> {
        self.check_completed()?;
        self.authorize(cypher)?;
        let params = self.observer.bind_params(params)?;
        let observation = self.observer.start(cypher, kind, &params)?;
        match self.gate.lock_for_update(cypher, &params).await {
            Ok(()) => Ok((observation, params)),
            Err(e) => Err(observation.fail(e)),
        }
    }

    /// `cypher` as this transaction runs it. Built after
    /// [`Self::start_statement`], whose row lock can re-pin the snapshot.
    fn statement_run<'s>(
        &'s self,
        cypher: &'s str,
        kind: QueryType,
        params: HashMap<String, Value>,
        token: Option<CancellationToken>,
        overrides: QueryOverrides,
    ) -> StatementRun<'s> {
        StatementRun {
            overrides,
            cancel: self.cancel_scope(token, kind),
            tx: Some(self.view()),
            plans: Some(CacheUse {
                plans: &self.db.plan_cache,
                metrics: None,
            }),
            ..StatementRun::new(cypher, params.into())
        }
    }

    /// `cypher`, a statement of the database's own rather than the caller's,
    /// run in this transaction: no hook sees it.
    fn internal_run<'s>(
        &'s self,
        cypher: &'s str,
        params: HashMap<String, Value>,
        overrides: QueryOverrides,
    ) -> StatementRun<'s> {
        StatementRun {
            cancel: CancelScope::new(Some(self.cancellation_token.clone()), None),
            ..self.statement_run(cypher, QueryType::Cypher, params, None, overrides)
        }
    }

    /// What a statement starting now reads and writes through.
    pub(crate) fn view(&self) -> TxView {
        TxView {
            l0: self.tx_l0.clone(),
            id_reservoir: Some(self.id_reservoir.clone()),
            snapshot: self.read_snapshot(),
        }
    }

    /// Holds what was written through `view` to the constraints, at the end of
    /// an operation of several writes.
    pub(crate) async fn check_writes(&self, view: &TxView) -> Result<()> {
        self.db.check_writes(Some(view)).await.map_err(writer_error)
    }

    /// Run `fut` under this transaction's plugin context: its session's
    /// registry and the instance registry, and its principal, installed as the
    /// task-locals every resolver reads.
    ///
    /// Every entry point that plans or executes a statement or a Locy program
    /// runs inside this scope. Procedure capability gates (e.g.
    /// `ProcedureWrites` for `declareProcedure WRITE`) read the principal from
    /// the task-local, and the planner and executor resolve plugins through
    /// the registries; a statement run outside it saw no principal and only
    /// the instance registry, so the session's plugins were unknown inside
    /// `session.tx()`.
    pub(crate) async fn with_plugin_scope<F: std::future::Future>(&self, fut: F) -> F::Output {
        self.plugins.scope(fut).await
    }

    /// Execute a Cypher query with parameters.
    pub fn query_with(&self, cypher: &str) -> TxQueryBuilder<'_> {
        TxQueryBuilder {
            tx: self,
            cypher: cypher.to_string(),
            params: HashMap::new(),
            cancellation_token: None,
            timeout: None,
            max_memory: None,
        }
    }

    // ── Cypher Writes ─────────────────────────────────────────────────

    /// Execute a Cypher mutation within the transaction.
    /// Mutation count is read from the private L0 (not the global writer).
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub async fn execute(&self, cypher: &str) -> Result<ExecuteResult> {
        self.gate.run(self.execute_inner(cypher)).await
    }

    /// Inner body of [`Self::execute`]; [`Self::execute`] runs it
    /// through the gate so any failure (authorization or statement execution)
    /// poisons the transaction (bug #15).
    async fn execute_inner(&self, cypher: &str) -> Result<ExecuteResult> {
        self.run_tx_mutation(
            cypher,
            HashMap::new(),
            None,
            self.statement_overrides(None, None),
        )
        .await
    }

    /// Consult the plugin registry's `AuthzPolicy` chain for a statement
    /// inside this transaction, under every verb it needs. Mirrors
    /// `Session::authorize` but reads the principal off the transaction
    /// (cloned from the session at `Transaction::new` time) so a long-lived
    /// transaction can't be retroactively escalated by a session re-auth.
    fn authorize(&self, cypher: &str) -> Result<()> {
        crate::api::session::authorize_query(&self.db.judge(self.plugins.clone()), cypher)
    }

    /// Consult the `AuthzPolicy` chain for a write made through a typed
    /// method rather than a statement: one `write` request naming the labels
    /// and relationship types written, whose path is `method`.
    fn authorize_typed_write(
        &self,
        method: &str,
        labels: &[&str],
        rel_types: &[&str],
    ) -> Result<()> {
        authorize_typed_write(
            &self.db.judge(self.plugins.clone()),
            method,
            labels,
            rel_types,
            false,
        )
    }

    /// [`Self::authorize_typed_write`] for a write to vertices given by id:
    /// the request also names the labels those vertices have, which the caller
    /// need not have said (`update_vertex_properties("Doc", vid, ..)` of a
    /// vertex that is a `Secret`), and every label for one without any and for
    /// one that is not found.
    async fn authorize_write_to(
        &self,
        method: &str,
        labels: &[&str],
        rel_types: &[&str],
        vids: &[uni_common::core::id::Vid],
    ) -> Result<()> {
        if !self.db.judge(self.plugins.clone()).is_active() {
            return Ok(());
        }
        self.check_completed()?;
        let mut ids: Vec<i64> = vids.iter().map(|v| v.as_u64() as i64).collect();
        ids.sort_unstable();
        ids.dedup();
        let given = ids.len() as i64;
        let stored = self.db.run_text(self.internal_run(
            "MATCH (n) WHERE id(n) IN $vids RETURN labels(n) AS labels, count(*) AS n",
            HashMap::from([(
                "vids".to_owned(),
                Value::List(ids.into_iter().map(Value::Int).collect()),
            )]),
            self.statement_overrides(None, None),
        ));
        let stored = self.with_plugin_scope(stored).await?;
        let mut named: Vec<String> = labels.iter().map(|l| (*l).to_owned()).collect();
        let mut labelled = 0;
        for row in stored.rows() {
            let found = row.get::<Vec<String>>("labels")?;
            if !found.is_empty() {
                labelled += row.get::<i64>("n")?;
            }
            named.extend(found);
        }
        let named: Vec<&str> = named.iter().map(String::as_str).collect();
        authorize_typed_write(
            &self.db.judge(self.plugins.clone()),
            method,
            &named,
            rel_types,
            labelled < given,
        )
    }

    /// Whether `cypher` neither writes nor calls a procedure that may.
    fn only_reads(&self, cypher: &str) -> bool {
        uni_query::deep_stack::run(crate::api::statement_stack::stack_for(cypher), || {
            uni_cypher::parse(cypher).is_ok_and(|ast| {
                uni_query::validate_read_only_with(&ast, &|name| {
                    crate::api::plugins::procedure_is_write(&self.plugins, name)
                })
                .is_ok()
            })
        })
    }

    /// Execute a mutation with parameters using a builder.
    ///
    /// Returns an [`ExecuteBuilder`] that provides `.param()` chaining
    /// and a `.run()` method that returns [`ExecuteResult`].
    pub fn execute_with(&self, cypher: &str) -> ExecuteBuilder<'_> {
        ExecuteBuilder {
            tx: self,
            cypher: cypher.to_string(),
            params: HashMap::new(),
            timeout: None,
            cancellation_token: None,
            max_memory: None,
        }
    }

    // ── DerivedFactSet Application ─────────────────────────────────────

    /// Apply a `DerivedFactSet` (from a session-level DERIVE) to this transaction.
    ///
    /// Replays the collected Cypher mutation ASTs against the transaction's
    /// private L0 buffer.
    ///
    /// **Freshness is required by default**: if any commit happened between
    /// DERIVE evaluation and this apply (version gap > 0), this returns
    /// [`UniError::StaleDerivedFacts`]. Session-level derivation reads are
    /// not part of this transaction's OCC read-set, so this version check is
    /// the only thing standing between a concurrent base-data change and a
    /// silently stale derivation. Opt out with
    /// [`Transaction::apply_with`] + [`ApplyBuilder::allow_stale`] or bound
    /// the gap with [`ApplyBuilder::max_version_gap`].
    #[instrument(skip(self, derived), fields(transaction_id = %self.id))]
    pub async fn apply(&self, derived: DerivedFactSet) -> Result<ApplyResult> {
        self.apply_internal(derived, false, None).await
    }

    /// Start building an apply operation with staleness controls.
    pub fn apply_with(&self, derived: DerivedFactSet) -> ApplyBuilder<'_> {
        ApplyBuilder {
            tx: self,
            derived,
            allow_stale: false,
            max_version_gap: None,
        }
    }

    async fn apply_internal(
        &self,
        derived: DerivedFactSet,
        allow_stale: bool,
        max_gap: Option<u64>,
    ) -> Result<ApplyResult> {
        self.check_completed()?;
        let current_version = self.tx_l0.read().current_version;
        let version_gap = current_version.saturating_sub(derived.evaluated_at_version);

        // Fresh-by-default: unless the caller explicitly opted into
        // staleness, any commit between DERIVE evaluation and apply rejects
        // the apply — the derivation may be based on data that no longer
        // exists (architecture review §2.4).
        //
        // This is a pre-flight precondition check that runs BEFORE any
        // mutation is replayed, so a `StaleDerivedFacts` rejection writes
        // nothing to `tx_l0`. It must NOT poison the transaction (it is not a
        // half-applied statement): the tx stays usable so a caller can re-apply
        // with a wider gap. Only the replay loop below — which can leave
        // half-applied rows — runs through the gate (bug #15).
        if !allow_stale {
            let max = max_gap.unwrap_or(0);
            if version_gap > max {
                return Err(UniError::StaleDerivedFacts { version_gap });
            }
        }
        // Authorize every statement the replay runs, before any runs, so a
        // refusal — like the staleness check above — writes nothing and does
        // not poison the transaction. The replay executes the statements
        // directly, past the Cypher entry points that authorize.
        crate::api::locy_authz::authorize_replay(
            &self.db,
            &self.plugins,
            &derived.mutation_queries,
        )?;
        if version_gap > 0 {
            info!(
                transaction_id = %self.id,
                version_gap,
                "Applying DerivedFactSet with version gap"
            );
        }

        // One statement to the hooks, whatever the number of facts. Started
        // before the gate, so a hook's refusal, which writes nothing, does not
        // poison the transaction either.
        let observation = self
            .observer
            .start(APPLY, QueryType::Locy, &derived.mutation_params)?;
        // From here on a failure can leave a partially-replayed `DerivedFactSet`
        // in `tx_l0`, so poison the transaction on any error (bug #15).
        let replay = self.with_plugin_scope(self.replay_facts(derived, version_gap));
        observation.finish(self.gate.run(replay).await)
    }

    /// Replays a `DerivedFactSet`'s mutation queries into the transaction.
    ///
    /// Factored out of [`Self::apply_internal`] so the caller can wrap exactly
    /// this — the only part that can leave half-applied rows — in the gate,
    /// while the pre-flight staleness guard remains a clean (non-poisoning)
    /// early return.
    async fn replay_facts(&self, derived: DerivedFactSet, version_gap: u64) -> Result<ApplyResult> {
        let mut applied = ApplyResult {
            facts_applied: 0,
            facts_unmatched: 0,
            version_gap,
            warnings: Vec::new(),
        };
        let cancel = self.cancel_scope(None, QueryType::Locy);
        // Each statement runs with the parameters the program was evaluated
        // with: a Cypher write command reading `$param` stored NULL when
        // replayed without them.
        let params = uni_common::Params::from(derived.mutation_params);
        let free_names = FreeNames::default();
        let run = || StatementRun {
            overrides: self.statement_overrides(None, None),
            cancel: cancel.clone(),
            tx: Some(self.view()),
            free_names: free_names.clone(),
            ..StatementRun::new(APPLY, params.clone())
        };
        for query in derived.mutation_queries {
            let counts = match_counts(&query);
            let before = self.tx_l0.read().mutation_count;
            let result = self.db.run_ast(query, run()).await?;
            for warning in result.warnings() {
                if !applied.warnings.contains(warning) {
                    applied.warnings.push(warning.clone());
                }
            }
            // Asked only of a statement that changed nothing, so of the state
            // it ran on: a `MERGE` that found its edge did match.
            let unchanged = self.tx_l0.read().mutation_count == before;
            let mut unmatched = unchanged && counts.is_some();
            for count in counts.into_iter().flatten().take_while(|_| unchanged) {
                let counted = self.db.run_ast(count, run()).await?;
                let rows = counted.rows().first().and_then(|row| row.values().first());
                unmatched &= rows == Some(&Value::Int(0));
            }
            if unmatched {
                applied.facts_unmatched += 1;
            } else {
                applied.facts_applied += 1;
            }
        }

        if applied.facts_unmatched > 0 {
            let total = applied.facts_applied + applied.facts_unmatched;
            let message = format!(
                "{} of {total} derived changes matched nothing in the transaction's snapshot and \
                 were not applied: what they match was changed or deleted after they were \
                 derived, or was committed after the transaction began",
                applied.facts_unmatched
            );
            warn!(transaction_id = %self.id, version_gap, "{message}");
            applied.warnings.push(QueryWarning::Other(message));
        }
        Ok(applied)
    }

    // ── Bulk Insert (admin convenience) ─────────────────────────────

    /// Bulk insert vertices for a given label within this transaction.
    ///
    /// Mutations are written to the transaction's private L0 and become
    /// visible on commit. Returns the allocated VIDs in input order.
    ///
    /// For vertices carrying more than one label, see
    /// [`Self::bulk_insert_vertices_labeled`].
    #[instrument(skip(self, properties_list), fields(transaction_id = %self.id))]
    pub async fn bulk_insert_vertices(
        &self,
        label: &str,
        properties_list: Vec<uni_common::Properties>,
    ) -> Result<Vec<uni_common::core::id::Vid>> {
        self.bulk_insert_vertices_labeled(&[label], properties_list)
            .await
    }

    /// Bulk insert vertices carrying **one or more** labels.
    ///
    /// The storage layer has always stored a vertex's labels as a set
    /// (`Writer::insert_vertices_batch` takes `Vec<String>`), but until this
    /// existed the only public bulk path hardcoded a single label — so
    /// multi-label vertices could be stored by the engine and not created by a
    /// caller. Data whose nodes are genuinely multi-labelled (an LDBC `Place`
    /// that is also a `City`) had to drop labels at load time, and a later
    /// `MATCH (p:Place)` would return nothing at all, with no error.
    ///
    /// Mutations are written to the transaction's private L0 and become visible
    /// on commit. Returns the allocated VIDs in input order.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::InvalidArgument`] if a catalog or replacement scan
    /// serves a label, [`UniError::LabelNotFound`] if any is undeclared, or
    /// [`UniError::Schema`] if `labels` is empty — a vertex with no label cannot
    /// be matched by any pattern, so it is rejected rather than stored.
    #[instrument(skip(self, properties_list), fields(transaction_id = %self.id))]
    pub async fn bulk_insert_vertices_labeled(
        &self,
        labels: &[&str],
        properties_list: Vec<uni_common::Properties>,
    ) -> Result<Vec<uni_common::core::id::Vid>> {
        self.authorize_typed_write("<bulk-insert-vertices>", labels, &[])?;
        self.with_plugin_scope(self.insert_vertices_batch_impl(labels, properties_list, false))
            .await
    }

    /// Shared body of the bulk vertex inserts. `allow_schemaless` admits
    /// undeclared labels, as a Cypher `CREATE` does; the public bulk API
    /// stays strict and only fork promote passes `true`, having refused the
    /// labels a plugin serves for all its patterns at once.
    async fn insert_vertices_batch_impl(
        &self,
        labels: &[&str],
        properties_list: Vec<uni_common::Properties>,
        allow_schemaless: bool,
    ) -> Result<Vec<uni_common::core::id::Vid>> {
        self.check_completed()?;
        if labels.is_empty() {
            return Err(UniError::Schema {
                message: "bulk_insert_vertices_labeled requires at least one label; a vertex                           with no label cannot be matched by any pattern"
                    .to_string(),
            });
        }
        if !allow_schemaless {
            let names = labels.iter().map(|label| (NameKind::Label, *label));
            self.db.schema.refuse_claimed(names, "bulk insert into")?;
            let schema = self.db.schema.schema();
            for label in labels {
                schema
                    .resolve_label(label)
                    .ok_or_else(|| schema.label_not_found(label))?;
            }
        }
        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "bulk_insert_vertices".to_string(),
        })?;
        let writer: &uni_store::Writer = writer_lock.as_ref();
        if properties_list.is_empty() {
            return Ok(Vec::new());
        }
        let vids = writer
            .allocate_vids(properties_list.len())
            .await
            .map_err(UniError::Internal)?;
        // Route mutations through the transaction's private L0, bounded by
        // the statement timeout like a Cypher write on this transaction: the
        // write throttle's hard band otherwise stalls a batch indefinitely.
        // One batch is one statement for the write throttle: it pays once.
        let _scope = uni_store::runtime::l0::StatementScope::begin_batch(self.tx_l0.clone());
        // A partially-applied batch leaves rows in `tx_l0`; the gate then refuses
        // the commit (bug #15).
        self.gate
            .run(self.bounded_write(async {
                writer
                    .insert_vertices_batch(
                        vids.clone(),
                        properties_list,
                        labels.iter().map(|l| (*l).to_string()).collect(),
                        Some(&self.tx_l0),
                    )
                    .await
                    .map_err(writer_error)
            }))
            .await?;
        Ok(vids)
    }

    /// Overwrite an existing vertex's properties in place, keeping its VID.
    ///
    /// Full-row replace via the writer, routed through this transaction's
    /// private L0. Used by fork promote's ext_id-keyed upsert path; the
    /// vertex must already exist on primary (the caller resolved its VID).
    pub async fn update_vertex_properties(
        &self,
        label: &str,
        vid: uni_common::core::id::Vid,
        props: uni_common::Properties,
    ) -> Result<()> {
        self.authorize_write_to("<update-vertex>", &[label], &[], &[vid])
            .await?;
        self.update_vertex_impl(label, vid, props).await
    }

    /// Body of [`Self::update_vertex_properties`], shared with fork promote.
    async fn update_vertex_impl(
        &self,
        label: &str,
        vid: uni_common::core::id::Vid,
        props: uni_common::Properties,
    ) -> Result<()> {
        self.check_completed()?;
        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "update_vertex_properties".to_string(),
        })?;
        let writer: &uni_store::Writer = writer_lock.as_ref();
        self.gate
            .run(self.bounded_write(async {
                writer
                    .replace_vertex_row(vid, props, &[label.to_string()], Some(&self.tx_l0))
                    .await
                    .map(|_| ())
                    .map_err(writer_error)
            }))
            .await
    }

    /// Soft-delete an existing vertex by VID within this transaction.
    ///
    /// Routed through the transaction's private L0 so it commits atomically
    /// with the upserts/inserts; used by fork promote's delete-promotion
    /// pass. The `label` scopes the tombstone's flush to the right table.
    pub async fn delete_vertex_by_vid(
        &self,
        label: &str,
        vid: uni_common::core::id::Vid,
    ) -> Result<()> {
        self.authorize_write_to("<delete-vertex>", &[label], &[], &[vid])
            .await?;
        self.delete_vertex_impl(label, vid).await
    }

    /// Body of [`Self::delete_vertex_by_vid`], shared with fork promote.
    async fn delete_vertex_impl(&self, label: &str, vid: uni_common::core::id::Vid) -> Result<()> {
        self.check_completed()?;
        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "delete_vertex_by_vid".to_string(),
        })?;
        let writer: &uni_store::Writer = writer_lock.as_ref();
        self.gate
            .run(self.bounded_write(async {
                writer
                    .delete_vertex(vid, Some(vec![label.to_string()]), Some(&self.tx_l0))
                    .await
                    .map_err(writer_error)
            }))
            .await
    }

    /// Bulk insert edges for a given edge type within this transaction.
    ///
    /// Mutations are written to the transaction's private L0 and become
    /// visible on commit.
    ///
    /// # Errors
    ///
    /// Returns [`UniError::InvalidArgument`] if a catalog serves the edge type,
    /// [`UniError::EdgeTypeNotFound`] if it is undeclared, or a write error.
    #[instrument(skip(self, edges), fields(transaction_id = %self.id))]
    pub async fn bulk_insert_edges(
        &self,
        edge_type: &str,
        edges: Vec<(
            uni_common::core::id::Vid,
            uni_common::core::id::Vid,
            uni_common::Properties,
        )>,
    ) -> Result<()> {
        let endpoints: Vec<_> = edges
            .iter()
            .flat_map(|(src, dst, _)| [*src, *dst])
            .collect();
        self.authorize_write_to("<bulk-insert-edges>", &[], &[edge_type], &endpoints)
            .await?;
        self.with_plugin_scope(self.insert_edges_batch_impl(edge_type, edges, false))
            .await
    }

    /// Shared body of the bulk edge insert. `allow_schemaless` resolves an
    /// undeclared edge type through the schemaless registry (interning it,
    /// as a Cypher `CREATE` does; the commit persists it); the public bulk
    /// API stays strict and only fork promote passes `true`.
    async fn insert_edges_batch_impl(
        &self,
        edge_type: &str,
        edges: Vec<(
            uni_common::core::id::Vid,
            uni_common::core::id::Vid,
            uni_common::Properties,
        )>,
        allow_schemaless: bool,
    ) -> Result<()> {
        self.check_completed()?;
        let declared = self
            .db
            .schema
            .schema()
            .resolve_edge_type(edge_type)
            .map(|meta| meta.id);
        let type_id = match declared {
            Some(id) => id,
            None if allow_schemaless => {
                self.db
                    .schema
                    .edge_type_id_for_write(edge_type)
                    .map_err(|e| UniError::Schema {
                        message: e.to_string(),
                    })?
            }
            None => {
                let name = [(NameKind::EdgeType, edge_type)];
                self.db.schema.refuse_claimed(name, "bulk insert into")?;
                return Err(self.db.schema.schema().edge_type_not_found(edge_type));
            }
        };
        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "bulk_insert_edges".to_string(),
        })?;
        let writer: &uni_store::Writer = writer_lock.as_ref();
        // Pre-allocate all EIDs in one IdAllocator mutex acquisition.
        let eids = writer
            .allocate_eids(edges.len())
            .await
            .map_err(UniError::Internal)?;
        // Route mutations through the transaction's private L0, bounded by
        // the statement timeout (see `bulk_insert_vertices_labeled`). One
        // batch is one statement for the write throttle: it pays once.
        let _scope = uni_store::runtime::l0::StatementScope::begin_batch(self.tx_l0.clone());
        // A partially-applied batch leaves rows in `tx_l0`; the gate then refuses
        // the commit (bug #15).
        self.gate
            .run(self.bounded_write(async {
                writer
                    .check_endpoints_exist(
                        edge_type,
                        edges.iter().map(|(src, dst, _)| (*src, *dst)),
                        Some(&self.tx_l0),
                    )
                    .await
                    .map_err(writer_error)?;
                for ((src_vid, dst_vid, props), eid) in edges.into_iter().zip(eids) {
                    writer
                        .insert_edge(
                            src_vid,
                            dst_vid,
                            type_id,
                            eid,
                            props,
                            Some(edge_type.to_string()),
                            Some(&self.tx_l0),
                        )
                        .await
                        .map_err(writer_error)?;
                }
                Ok(())
            }))
            .await
    }

    // ── Bulk Writer / Appender ────────────────────────────────────────

    /// The bulk backend of this transaction's loads: each label or
    /// relationship type a load writes is authorized as this transaction's
    /// other writes are.
    fn bulk_backend(&self) -> uni_bulk::BulkBackend {
        let mut backend = self.db.bulk_backend();
        backend.authorize = Some(Arc::new(LoadAuthorizer {
            schema: self.db.schema.clone(),
            plugins: self.plugins.clone(),
            tx_l0: self.tx_l0.clone(),
        }));
        backend
    }

    /// Create a bulk writer builder for efficient data loading, created from
    /// this transaction.
    ///
    /// The bulk writer writes directly to storage (bypassing the L0 buffer).
    /// The Transaction's write guard ensures mutual exclusion — the BulkWriter
    /// does not manage the guard itself.
    ///
    /// The load is not part of this transaction. `BulkWriter::commit` commits
    /// it on its own: every other session sees it from then on, before this
    /// transaction commits, and rolling this transaction back does not undo
    /// it. This transaction's own reads do not see the load at all, before or
    /// after `BulkWriter::commit`; they read the snapshot the transaction
    /// started from plus its own Cypher writes. Use `BulkWriter::abort` to
    /// discard a load.
    ///
    /// Once visible, the load is announced as one commit notification and its
    /// rows reach after-phase triggers and CDC as `NODE_CREATE` /
    /// `EDGE_CREATE` events, read back from storage in chunks of at most
    /// `uni_bulk::BULK_EVENT_CHUNK_ROWS`. A load that a synchronous
    /// before-trigger would see is refused with
    /// `UniError::BulkLoadBlockedByTrigger` unless the builder opts in with
    /// `skip_before_triggers(true)`: such a trigger cannot veto a load that is
    /// already visible.
    pub fn bulk_writer(&self) -> crate::api::bulk::BulkWriterBuilder {
        crate::api::bulk::BulkWriterBuilder::new_unguarded(self.bulk_backend())
    }

    /// Create a streaming appender for row-by-row data loading within this transaction.
    ///
    /// The appender writes directly to storage (bypassing the L0 buffer).
    /// The Transaction's write guard ensures mutual exclusion. Like
    /// [`Self::bulk_writer`], `finish()` commits the load on its own, outside
    /// this transaction, and emits the same trigger and CDC events.
    pub fn appender(&self, label: &str) -> crate::api::appender::AppenderBuilder {
        crate::api::appender::AppenderBuilder::new_from_tx(self.bulk_backend(), label)
    }

    // ── Locy Evaluation ───────────────────────────────────────────────

    /// Evaluate a Locy program within the transaction.
    ///
    /// DERIVE commands auto-apply to the transaction's write buffer. A program
    /// that fails after it wrote makes the transaction rollback-only; one that
    /// fails before leaves it as it was.
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub async fn locy(&self, program: &str) -> Result<LocyResult> {
        self.locy_with(program).run().await
    }

    /// Evaluate a Locy program with parameters using a builder.
    pub fn locy_with(&self, program: &str) -> crate::api::locy_builder::TxLocyBuilder<'_> {
        crate::api::locy_builder::TxLocyBuilder::new(self, program)
    }

    // ── Prepared Statements ──────────────────────────────────────────

    /// Prepare a Cypher query for repeated execution within this transaction.
    ///
    /// The query is parsed and planned once; subsequent executions skip those
    /// phases. If the schema changes, the prepared query auto-replans.
    ///
    /// Each execution is a statement of this transaction, as
    /// [`Self::query_with`] runs one: it takes the row locks a `FOR UPDATE`
    /// asks for, and a failed one makes the transaction rollback-only. The
    /// handle may outlive the transaction, but then every execution fails with
    /// [`UniError::TransactionAlreadyCompleted`].
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub async fn prepare(&self, cypher: &str) -> Result<crate::api::prepared::PreparedQuery> {
        self.check_completed()?;
        crate::api::prepared::PreparedQuery::new_tx_bound(
            self.db.clone(),
            cypher,
            // Every execution passes this transaction's gate: it reads and
            // writes through the private L0 while the transaction is open, and
            // is refused once it ended.
            self.gate.clone(),
            (self.plugins.clone(), self.observer.clone()),
            self.cancel_scope(None, QueryType::Cypher),
            self.query_timeout,
        )
        .await
    }

    /// Prepare a Locy program for repeated evaluation within this transaction.
    ///
    /// Each execution runs as [`Self::locy`] does: it reads the
    /// transaction's uncommitted writes and pinned snapshot, its DERIVE and
    /// Cypher writes land in the transaction (kept on commit, discarded on
    /// rollback), and it runs under the transaction's cancellation scope. A
    /// failed execution that had written makes the transaction rollback-only, and one after the
    /// transaction ended fails with [`UniError::TransactionAlreadyCompleted`].
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub async fn prepare_locy(&self, program: &str) -> Result<crate::api::prepared::PreparedLocy> {
        self.check_completed()?;
        crate::api::prepared::PreparedLocy::new_tx_bound(
            self.db.clone(),
            self.rule_registry.clone(),
            program,
            self.gate.clone(),
            (self.plugins.clone(), self.observer.clone()),
            self.cancel_scope(None, QueryType::Locy),
            self.query_timeout,
        )
    }

    // ── Rule Management ───────────────────────────────────────────────

    /// Access the transaction-scoped rule registry.
    /// On commit, new rules are promoted to the session (best-effort).
    pub fn rules(&self) -> super::rule_registry::RuleRegistry<'_> {
        super::rule_registry::RuleRegistry::new(&self.rule_registry)
            .with_plugin_context(self.plugins.clone())
    }

    // ── Lifecycle ─────────────────────────────────────────────────────

    /// Commit the transaction.
    ///
    /// Persists all changes made during the transaction. Returns a
    /// [`CommitResult`] with commit metadata.
    ///
    /// A statement prepared in this transaction that is still running on
    /// another task is waited for, up to `UniConfig::commit_timeout`; one
    /// started after this call is refused.
    #[instrument(skip(self), fields(transaction_id = %self.id, duration_ms), level = "info")]
    pub async fn commit(mut self) -> Result<CommitResult> {
        self.gate
            .begin_commit(self.db.config.commit_timeout)
            .await?;
        let result = self.commit_inner().await;
        if let Err(e) = &result {
            self.fire_abort(&format!("commit failed: {e}"));
        }
        result
    }

    /// Undo what procedures changed outside the graph and run the phased
    /// `on_abort` hooks, once per transaction, with panics contained.
    fn fire_abort(&mut self, reason: &str) {
        if std::mem::replace(&mut self.abort_fired, true) {
            return;
        }
        self.effects.rollback();
        let hooks = self.db.plugin_registry.hooks();
        if hooks.is_empty() {
            return;
        }
        let ctx = uni_plugin::traits::hook::AbortContext::new(&self.session_id, reason);
        for hook in hooks.iter() {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                hook.on_abort(&ctx);
            }));
            if let Err(e) = result {
                tracing::error!("registry on_abort hook panicked: {:?}", e);
            }
        }
    }

    /// Writes or deletes a record the database keeps about itself, in this
    /// transaction.
    ///
    /// The database's own write: it runs with no principal and no session
    /// plugins and is not judged by the policies, and the text a caller chose
    /// is a parameter, so nothing of the caller's steers it.
    pub(crate) async fn write_system_record(
        &self,
        record: uni_plugin::host::SystemRecord,
    ) -> Result<()> {
        let label = uni_common::cypher_text::quote_identifier(record.label);
        let mut params = HashMap::from([("key".to_owned(), Value::String(record.key))]);
        let cypher = match record.properties {
            Some(properties) => {
                params.insert("properties".to_owned(), Value::Map(properties));
                format!("MERGE (r:{label} {{qname: $key}}) SET r += $properties")
            }
            None => format!("MATCH (r:{label} {{qname: $key}}) DETACH DELETE r"),
        };
        let context = uni_query::PluginContext {
            instance: Some(Arc::clone(&self.db.plugin_registry)),
            ..Default::default()
        };
        let overrides = QueryOverrides {
            system_record: true,
            ..Default::default()
        };
        let run = self.internal_run(&cypher, params, overrides);
        context.scope(self.db.run_text(run)).await?;
        Ok(())
    }

    /// The body of [`Self::commit`]; an `Err` leaves the transaction
    /// uncommitted.
    async fn commit_inner(&mut self) -> Result<CommitResult> {
        // G8/E2: a scratch transaction can never be committed — refuse before any
        // writer lock or L0 merge, so its writes are always discarded on drop.
        if self.ephemeral {
            return Err(UniError::ReadOnly {
                operation: "commit a scratch transaction (its writes are discarded on drop; use session.tx() to persist)".to_string(),
            });
        }

        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "commit".to_string(),
        })?;

        // With the transaction's own rows, so the records commit with it and
        // hooks, triggers and change streams see them. A fork's graph is not
        // where the database keeps them: they are published after the commit.
        let on_fork = self.db.storage.fork_scope().is_some();
        if !on_fork {
            for record in self.effects.records() {
                self.write_system_record(record).await?;
            }
        }

        // Read mutation count from the private L0 (no lock needed)
        let mutations = self.tx_l0.read().mutation_count;

        // Run before-commit hooks BEFORE acquiring writer lock (rejection point)
        if !self.hooks.is_empty() {
            let ctx = crate::api::hooks::CommitHookContext {
                session_id: self.session_id.clone(),
                tx_id: self.id.clone(),
                mutation_count: mutations,
            };
            for hook in &self.hooks {
                hook.before_commit(&ctx)?;
            }
        }

        // M5e — registry phased hooks also see `before_commit` so a
        // `BuiltinHookPlugin`-installed legacy hook fires through the same
        // path as a directly-registered phased hook. Reject short-circuits
        // the same way the legacy chain above does.
        {
            let registry_hooks = self.db.plugin_registry.hooks();
            if !registry_hooks.is_empty() {
                let ctx = uni_plugin::traits::hook::CommitContext::new(&self.session_id);
                for hook in registry_hooks.iter() {
                    use uni_plugin::errors::HookOutcome;
                    match hook.before_commit(&ctx) {
                        HookOutcome::Continue => {}
                        HookOutcome::Reject { reason } => {
                            return Err(UniError::HookRejected { message: reason });
                        }
                        _ => {}
                    }
                }
            }
        }

        // Build trigger router once per commit. `is_empty()` lets us
        // short-circuit the per-row event extraction when no triggers
        // are registered (zero overhead on the hot path).
        let trigger_router = TriggerRouter::from_registry_with_queue(
            &self.db.plugin_registry,
            &*self.db.custom_functions.read().map_err(|_| {
                UniError::Internal(anyhow::anyhow!("custom function registry lock poisoned"))
            })?,
            Some(Arc::clone(&self.db.defer_queue)),
            Arc::clone(&self.db.ec_queue),
        )?
        .with_task_tracker(ShutdownHandle::clone(&self.db.shutdown_handle));

        // M11 FU-4: CDC subscribers also need per-row mutation events,
        // so the extraction must run if *either* triggers or CDC
        // outputs are registered. When neither is registered we skip
        // the L0 probe + scan entirely (zero-cost hot path).
        let cdc_active = !self.db.plugin_registry.cdc_outputs_is_empty();
        let need_events = !trigger_router.is_empty() || cdc_active;

        // For the trigger / CDC path, capture an `L0Manager` handle so
        // `PreExistingProbe` can scan committed L0 + pending-flush L0s for
        // the VIDs/EIDs about to be committed. The handle is cheap (Arc
        // clone).
        let l0_manager_for_probe = if need_events {
            self.db.writer.as_ref().map(|wl| Arc::clone(&wl.l0_manager))
        } else {
            None
        };

        // Snapshot labels and edge types from L0 (sync read, short lock
        // scope).
        let (labels_affected, edge_types_affected) =
            crate::api::commit_events::affected(&self.tx_l0.read());

        // Build trigger events — the tx is single-threaded, so its contents
        // are stable from here to the commit. Includes the CDC path: when
        // triggers aren't registered but CDC subscribers are, we still
        // extract events.
        let trigger_events = if need_events {
            Some(
                crate::api::commit_events::extract(
                    &self.db.storage,
                    &self.db.properties,
                    l0_manager_for_probe.as_ref(),
                    &self.tx_l0,
                    &trigger_router,
                    cdc_active,
                )
                .await?,
            )
        } else {
            None
        };

        // Trigger BeforeMutation / BeforeCommit dispatch — runs after
        // hook before_commit so legacy hooks see the rejection state
        // they already expect, and before the writer lock so a reject
        // is cheap (no lock acquired yet).
        if let Some(ref events) = trigger_events {
            let tx_id_u64 = tx_id_to_u64(&self.id);
            let ctx = TriggerContext::new(&self.session_id, tx_id_u64);
            trigger_router.dispatch_before(ctx, events)?;
        }

        // Durable just before the commit point: nothing can refuse the commit
        // from here on but the commit itself, which undoes this again.
        self.effects.prepare().map_err(|e| UniError::Query {
            message: e.to_string(),
            query: None,
        })?;

        // Component C1: release this transaction's OWN snapshot pin before the
        // commit runs, so the commit-time freeze (`is_current_pinned`) only fires
        // when ANOTHER live transaction pins this generation. Without this, the
        // tx's own pin would force a needless deep clone of the main L0 on every
        // commit. Read-your-writes is unaffected (it uses the live `tx_l0`).
        self.snapshot.lock().take();

        // Bound ONLY the `flush_lock` acquisition (contention with another
        // in-progress commit) by `commit_timeout` — passed INTO the writer rather
        // than wrapping the whole future in `tokio::time::timeout`. Wrapping the
        // whole future would cancel it past the durable point (WAL flush) — e.g.
        // during the inline post-commit L0→L1 flush — and return a retriable
        // `CommitTimeout` for a transaction that is already durable and visible,
        // which a retry would double-apply. (The post-commit flush now runs
        // after the announcement, below.) The writer surfaces `CommitTimeout`
        // with an empty `tx_id` on a lock-acquisition timeout; we fill it in.
        //
        // The commit's version and its place in the announcement order are
        // fixed under the writer's lock, as it becomes visible. Both used to be
        // decided after the lock was released: the version was re-read from
        // the live buffer (so a commit landing in between lent this one its
        // version) and the notification was sent directly (so it could
        // overtake an earlier commit's, regressing CDC's LSN sequence).
        //
        // From the moment the commit is visible, a ticket dropped without its
        // notification -- this future cancelled or panicking before the
        // publish below -- announces this stand-in instead: a notification
        // whose mutations are marked lost. CDC halts on it rather than
        // checkpointing past a commit it never saw (#233), and a watcher
        // still learns the commit happened. Dropping the slot silently would
        // be a hole in both.
        let on_abandon: uni_store::runtime::publish_sequencer::AbandonAnnouncement = {
            let commit_tx = self.db.commit_tx.clone();
            let tx_id = self.id.clone();
            let session_id = self.session_id.clone();
            let causal_version = self.started_at_version;
            let labels_affected = labels_affected.clone();
            let edge_types_affected = edge_types_affected.clone();
            Box::new(move |version| {
                tracing::error!(
                    tx_id = %tx_id,
                    version,
                    "a committed transaction's notification was abandoned (its commit was \
                     cancelled or failed after the commit point); announcing it with its \
                     mutations marked lost, so CDC streams halt rather than skip it",
                );
                let _ = commit_tx.send(Arc::new(crate::api::notifications::CommitNotification {
                    version,
                    mutation_count: mutations,
                    labels_affected,
                    edge_types_affected,
                    rules_promoted: 0,
                    timestamp: chrono::Utc::now(),
                    tx_id,
                    session_id,
                    causal_version,
                    mutations: None,
                    mutations_failed: true,
                    cdc_active,
                    mutation_stream: None,
                    dropped_before: 0,
                    redacted: false,
                }));
            })
        };
        let uni_store::runtime::writer::CommittedTx {
            wal_lsn,
            flush_pending: _,
            version,
            ticket: announce_ticket,
        } = names::scope(
            // The commit checks constraints declared since the statements ran.
            uni_query::authz::Judge::new(self.plugins.clone(), None).may_show(),
            writer_lock.commit_transaction_l0_sequenced(
                self.tx_l0.clone(),
                Some(self.db.config.commit_timeout),
                Some(on_abandon),
            ),
        )
        .await
        // Preserve typed commit errors (e.g. SSI `SerializationConflict` /
        // `ConstraintConflict`) so callers can detect and retry them, instead
        // of flattening every error into `Internal`.
        .map_err(|e| match e.downcast::<UniError>() {
            Ok(UniError::CommitTimeout { hint, .. }) => UniError::CommitTimeout {
                tx_id: self.id.clone(),
                hint,
            },
            Ok(typed) => typed,
            Err(other) => UniError::Internal(other),
        })?;
        if on_fork {
            // The records are statements on the primary, waited for on a thread
            // that may. The changes go with them: this commit is final, also
            // when its future is dropped here.
            let effects = self.effects.take();
            let published = uni_plugin::host::spawn_blocking(move || {
                effects.publish();
                effects.commit();
            });
            if let Err(e) = published.await {
                warn!(error = %e, "the records of a fork's declarations were not written");
            }
        } else {
            self.effects.commit();
        }
        // Test seam: the commit is durable and visible, the writer's
        // serialization lock is released, and its notification is not yet
        // published. Another commit can complete in this window, which is what
        // the commit-notification ordering tests pause here to provoke. No-op
        // unless built with `--features failpoints`.
        fail::fail_point!("commit::before-notify");
        let writer: &uni_store::Writer = writer_lock.as_ref();
        // Update cached metrics atomics while we still hold the writer lock
        {
            let l0 = writer.l0_manager.get_current();
            let l0_guard = l0.read();
            self.db
                .cached_l0_mutation_count
                .store(l0_guard.mutation_count, Ordering::Relaxed);
            self.db
                .cached_l0_estimated_size
                .store(l0_guard.estimated_size, Ordering::Relaxed);
        }
        self.db.cached_wal_lsn.store(wal_lsn, Ordering::Relaxed);

        self.gate.end();

        // Test seam: the commit is visible and the transaction completed, and
        // the commit future ends here without announcing -- as a caller that
        // drops `commit()` at the schema save below does. No-op unless built
        // with `--features failpoints`.
        fail::fail_point!("commit::abandon-after-commit-point", |_| Err(
            UniError::Internal(anyhow::anyhow!(
                "injected: commit abandoned after its commit point"
            ))
        ));

        // Persist a schemaless edge type minted while this transaction ran.
        // `get_or_assign_edge_type_id` interns the name → id mapping on a
        // synchronous per-row path and so cannot save; this is the first
        // asynchronous point after the write is durable. Without it the
        // registry dies with the process and every id-keyed read path answers
        // from an empty one after a reopen — an untyped `MATCH (a)-[e]-(b)`
        // finds nothing, a pattern comprehension yields `[]`, and an edge's
        // `edge_type` comes back blank (rustic-ai/uni-db#253).
        //
        // Skipped for a forked session: a fork's `SchemaManager` shares
        // primary's `path`, so saving it would overwrite primary's catalog
        // with the fork's merged view. Fork-local additions persist through
        // `ForkRegistryHandle::update_schema_overlay` instead.
        //
        // A failure here cannot fail the commit — the transaction is already
        // durable, and returning an error would invite a retry that
        // double-applies it. The manager stays dirty, so the next commit
        // retries the write rather than dropping it silently.
        if let Some(scope) = self.db.storage.fork_scope() {
            // The fork's counterpart: record the names in the fork's overlay.
            // Same failure policy — the overlay is unchanged on error, so the
            // next commit (or the next open of this fork) retries.
            if let Err(e) = crate::api::fork::record_fork_schemaless_edge_types(
                scope,
                self.db.storage.schema_manager(),
            )
            .await
            {
                tracing::error!(
                    error = %e,
                    "failed to persist the fork's schemaless edge types after commit; \
                     a newly interned edge type will be lost if the process exits \
                     before a later commit retries the write"
                );
            }
        } else if let Err(e) = self.db.storage.schema_manager().save_if_dirty().await {
            tracing::error!(
                error = %e,
                "failed to persist the schema after commit; \
                 a newly interned edge type will be lost if the process exits \
                 before a later commit retries the write"
            );
        }

        let duration = self.start_time.elapsed();
        tracing::Span::current().record("duration_ms", duration.as_millis());
        metrics::histogram!("uni_transaction_duration_seconds").record(duration.as_secs_f64());
        metrics::counter!("uni_transaction_commits_total").increment(1);

        // Best-effort rule promotion: promote new rules from tx → session
        let mut rule_promotion_errors = Vec::new();
        let rules_promoted = {
            match (
                self.rule_registry.read(),
                self.session_rule_registry.write(),
            ) {
                (Ok(tx_reg), Ok(mut session_reg)) => {
                    let new_names: Vec<String> = tx_reg
                        .rules
                        .keys()
                        .filter(|n| !session_reg.rules.contains_key(*n))
                        .cloned()
                        .collect();
                    let promoted = new_names.len();
                    if promoted > 0 {
                        // Promote the SOURCES that own the new rules and rebuild
                        // the session registry from the combined sources, so the
                        // promoted rules get their STRATA too. Copying only the
                        // rules map left them stratum-less, so they never
                        // evaluated (and a later rebuild dropped them). Fall back
                        // to a rules-only copy if any promoted rule lacks a
                        // tracked source (rebuild would otherwise drop it).
                        let mut combined = session_reg.sources.clone();
                        for src in &tx_reg.sources {
                            let owns_new = src.rule_names.iter().any(|r| new_names.contains(r));
                            let already = combined.iter().any(|s| s.source == src.source);
                            if owns_new && !already {
                                combined.push(src.clone());
                            }
                        }
                        let rebuilt = super::impl_locy::rebuild_registry_from_sources(
                            &combined,
                            &self.plugins,
                        );
                        let preserved_all = |r: &super::impl_locy::LocyRuleRegistry| {
                            new_names.iter().all(|n| r.rules.contains_key(n))
                                && session_reg.rules.keys().all(|n| r.rules.contains_key(n))
                        };
                        match rebuilt {
                            Ok(r) if preserved_all(&r) => *session_reg = r,
                            _ => {
                                let stack = tx_reg.stack();
                                for (name, rule) in &tx_reg.rules {
                                    session_reg.rules.entry(name.clone()).or_insert_with(|| {
                                        uni_query::deep_stack::run(stack, || rule.clone())
                                    });
                                }
                                for (module, rules) in &tx_reg.modules {
                                    session_reg
                                        .modules
                                        .entry(module.clone())
                                        .or_insert_with(|| rules.clone());
                                }
                                rule_promotion_errors.push(RulePromotionError {
                                    rule_text: "<promotion rebuild>".into(),
                                    error: "promoted rules lacked tracked sources; \
                                            strata not rebuilt"
                                        .into(),
                                });
                            }
                        }
                    }
                    promoted
                }
                (Err(e), _) => {
                    rule_promotion_errors.push(RulePromotionError {
                        rule_text: "<all>".into(),
                        error: format!("tx rule registry lock poisoned: {e}"),
                    });
                    0
                }
                (_, Err(e)) => {
                    rule_promotion_errors.push(RulePromotionError {
                        rule_text: "<all>".into(),
                        error: format!("session rule registry lock poisoned: {e}"),
                    });
                    0
                }
            }
        };

        // Release write guard
        self.session_write_guard.store(false, Ordering::SeqCst);

        // Increment session-level commit counter
        self.session_metrics
            .transactions_committed
            .fetch_add(1, Ordering::Relaxed);
        self.db.total_commits.fetch_add(1, Ordering::Relaxed);

        let commit_result = CommitResult {
            mutations_committed: mutations,
            rules_promoted,
            version,
            started_at_version: self.started_at_version,
            wal_lsn,
            duration,
            rule_promotion_errors,
        };

        // Broadcast commit notification (ignore send error — no receivers is fine).
        // M11 FU-4: when CDC providers are registered, materialize the
        // canonical mutation-event batch onto the notification so
        // `CdcRuntime` can hand subscribers actual rows (not an empty
        // batch). Triggers consumed `trigger_events` synchronously
        // above, so reusing it here is free.
        // #233 Tier 1: `materialize_all` used to answer `None` both for "zero
        // rows" and for "the batch could not be built". `CdcRuntime` cannot
        // tell those apart, so the failure was delivered as an empty batch
        // carrying this commit's real LSN range and checkpointed past. Carry
        // the failure explicitly instead so the runtime halts the stream.
        let mut mutations_failed = false;
        let mutations_batch = if cdc_active {
            match trigger_events.as_ref().map(MutationEvents::materialize_all) {
                Some(Ok(batch)) => batch.map(Arc::new),
                Some(Err(e)) => {
                    tracing::error!(
                        error = %e,
                        version,
                        "could not materialize this commit's CDC mutation batch; CDC streams \
                         will halt rather than checkpoint past the gap",
                    );
                    mutations_failed = true;
                    None
                }
                None => None,
            }
        } else {
            None
        };
        let notif = crate::api::notifications::CommitNotification {
            version,
            mutation_count: mutations,
            labels_affected,
            edge_types_affected,
            rules_promoted,
            timestamp: chrono::Utc::now(),
            tx_id: self.id.clone(),
            session_id: self.session_id.clone(),
            causal_version: self.started_at_version,
            mutations: mutations_batch,
            mutations_failed,
            cdc_active,
            // Only a bulk load streams its rows; a commit carries them above.
            mutation_stream: None,
            // Always 0 at the producer. Lag is a per-consumer property — one
            // `CommitStream` may fall behind while another keeps up — so the
            // count is attached by the stream on delivery, not broadcast.
            dropped_before: 0,
            redacted: false,
        };
        // Released in commit order: held, without blocking, until every
        // earlier commit's notification has gone out (see `PublishSequencer`).
        let commit_tx = self.db.commit_tx.clone();
        let notif = Arc::new(notif);
        announce_ticket.publish(move || {
            let _ = commit_tx.send(notif);
        });

        // Run after-commit hooks (infallible — panics caught and logged)
        if !self.hooks.is_empty() {
            let ctx = crate::api::hooks::CommitHookContext {
                session_id: self.session_id.clone(),
                tx_id: self.id.clone(),
                mutation_count: mutations,
            };
            for hook in &self.hooks {
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    hook.after_commit(&ctx, &commit_result);
                }));
                if let Err(e) = result {
                    tracing::error!("after_commit hook panicked: {:?}", e);
                }
            }
        }

        // M5e — registry phased hooks also see `after_commit`. A
        // `BuiltinHookPlugin`-installed legacy hook is dispatched through
        // the `LegacyHookAdapter` (which mirrors the slim
        // `PluginCommitResult` into the legacy `CommitResult` shape).
        {
            let registry_hooks = self.db.plugin_registry.hooks();
            if !registry_hooks.is_empty() {
                let plugin_commit_result = uni_plugin::traits::hook::PluginCommitResult {
                    mutations: commit_result.mutations_committed as u64,
                    version: commit_result.version,
                    wal_lsn: commit_result.wal_lsn,
                    duration: commit_result.duration,
                };
                let ctx = uni_plugin::traits::hook::CommitContext::new(&self.session_id)
                    .with_commit_result(&plugin_commit_result);
                for hook in registry_hooks.iter() {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        hook.after_commit(&ctx);
                    }));
                    if let Err(e) = result {
                        tracing::error!("registry after_commit hook panicked: {:?}", e);
                    }
                }
            }
        }

        // Trigger AfterMutation / AfterCommit dispatch. Synchronous
        // triggers run inline (panics caught); Async / Eventual fire
        // on the tokio runtime so the commit returns immediately.
        if let Some(events) = trigger_events {
            let tx_id_u64 = tx_id_to_u64(&self.id);
            let mut ctx = TriggerContext::new(&self.session_id, tx_id_u64);
            // WS-A — attach a write-enabled host so a declared
            // (synthesized) trigger's after-commit Cypher action can run
            // against the just-committed graph state. Built ONCE per
            // commit and only when triggers are registered. The L0
            // context uses the writer's post-commit `current` buffer so
            // the action sees the data this transaction just committed;
            // `execute_inner_query(Write)` commits what the action writes as one
            // statement, without the hooks and triggers of a transaction, so an
            // action never fires another.
            if !trigger_router.is_empty()
                && let Some(writer_arc) = self.db.writer.as_ref()
            {
                let l0_ctx = uni_query::query::df_graph::L0Context {
                    current_l0: Some(writer_arc.l0_manager.get_current()),
                    // Data is now in main L0; the tx's private buffer is
                    // excluded to avoid double-vision on read.
                    transaction_l0: None,
                    pending_flush_l0s: writer_arc.l0_manager.get_pending_flush(),
                };
                let host: Arc<dyn uni_plugin::traits::procedure::ProcedureHost> = Arc::new(
                    uni_query::query::executor::procedure_host::QueryProcedureHost::from_commit_parts(
                        Arc::clone(&self.db.storage),
                        Arc::clone(&self.db.properties),
                        Some(Arc::clone(&self.db.procedure_registry)),
                        self.db.xervo_runtime.clone(),
                        l0_ctx,
                        0,
                    )
                    .with_writer(Arc::clone(writer_arc))
                    .with_parent_executor(self.db.background_executor()),
                );
                ctx = ctx.with_host(host);
            }
            let runtime = tokio::runtime::Handle::current();
            trigger_router.dispatch_after(ctx, &events, &runtime);
        }

        // The post-commit auto-flush, now that this commit's announcement is
        // released: a flush waits for that (see `Writer::flush_after_commit`).
        // In async-flush mode it only submits; the spawned stream task drives
        // the pipeline to completion independently.
        writer_lock.flush_after_commit().await;

        info!("Transaction committed");

        Ok(commit_result)
    }

    /// Rollback the transaction, discarding all changes.
    ///
    /// No writer lock needed — the private L0 is simply dropped. This method
    /// is infallible and synchronous. If the transaction is already completed,
    /// this is a silent no-op (idempotent).
    pub fn rollback(mut self) {
        if !self.gate.end() {
            return;
        }
        self.fire_abort("rollback");

        // Component C1: release the snapshot pin promptly (symmetric with commit).
        self.snapshot.lock().take();

        // Release write guard
        self.session_write_guard.store(false, Ordering::SeqCst);

        let duration = self.start_time.elapsed();
        metrics::histogram!("uni_transaction_duration_seconds").record(duration.as_secs_f64());
        metrics::counter!("uni_transaction_rollbacks_total").increment(1);

        // Increment session-level rollback counter
        self.session_metrics
            .transactions_rolled_back
            .fetch_add(1, Ordering::Relaxed);

        info!("Transaction rolled back");
    }

    /// Check if the transaction has uncommitted changes.
    pub fn is_dirty(&self) -> bool {
        self.tx_l0.read().mutation_count > 0
    }

    /// Get the transaction ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Database version when this transaction was started.
    pub fn started_at_version(&self) -> u64 {
        self.started_at_version
    }

    /// Cancel all in-flight queries in this transaction.
    #[instrument(skip(self), fields(transaction_id = %self.id))]
    pub fn cancel(&self) {
        self.cancellation_token.cancel();
    }

    /// Get a clone of this transaction's cancellation token.
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation_token.clone()
    }

    /// The cancellation scope statements in this transaction run under.
    ///
    /// The transaction's token is a child of its session's, so cancelling the
    /// session cascades here. Every terminal passes one of these down, which is
    /// what makes [`Self::cancel`] mean anything — the child token created at
    /// construction was previously never handed to an executor, so "cancel all
    /// in-flight queries in this transaction" cancelled nothing.
    pub(crate) fn cancel_scope(
        &self,
        caller: Option<CancellationToken>,
        kind: QueryType,
    ) -> CancelScope {
        CancelScope::new(Some(self.cancellation_token.clone()), caller).with_execute_start(
            ExecuteStartHooks::new(Arc::clone(&self.db.plugin_registry), &self.session_id, kind),
        )
    }

    /// The limits a statement in this transaction runs under: the caller's
    /// explicit `timeout` / `max_memory`, else the session's default query
    /// timeout, else the database's. Every statement path reads it here.
    pub(crate) fn statement_overrides(
        &self,
        timeout: Option<Duration>,
        max_memory: Option<usize>,
    ) -> QueryOverrides {
        QueryOverrides::new(timeout.or(self.query_timeout), max_memory)
    }

    /// Run a parameterized mutation against this transaction's private L0 and
    /// report the affected-row counters derived from the before/after L0 diff.
    ///
    /// Shared by [`Self::execute`], `ExecuteBuilder::run` and
    /// `TxQueryBuilder::execute`. The
    /// caller runs it through the gate.
    pub(crate) async fn run_tx_mutation(
        &self,
        cypher: &str,
        params: HashMap<String, Value>,
        cancellation_token: Option<CancellationToken>,
        overrides: QueryOverrides,
    ) -> Result<ExecuteResult> {
        let before = self.snapshot_l0();
        let result = self
            .query_as(
                cypher,
                QueryType::Execute,
                params,
                cancellation_token,
                overrides,
            )
            .await?;
        let after = self.snapshot_l0();
        Ok(Self::compute_execute_result(&before, &after, &result))
    }

    /// Snapshot the current L0 mutation count and stats for before/after comparison.
    fn snapshot_l0(&self) -> L0Snapshot {
        let l0 = self.tx_l0.read();
        L0Snapshot {
            mutation_count: l0.mutation_count,
            mutation_stats: l0.mutation_stats.clone(),
        }
    }

    /// Compute an `ExecuteResult` by comparing L0 snapshots before and after a query.
    fn compute_execute_result(
        before: &L0Snapshot,
        after: &L0Snapshot,
        result: &QueryResult,
    ) -> ExecuteResult {
        let affected_rows = if result.is_empty() {
            after.mutation_count.saturating_sub(before.mutation_count)
        } else {
            result.len()
        };
        let diff = after.mutation_stats.diff(&before.mutation_stats);
        ExecuteResult::with_details(affected_rows, &diff, result.metrics().clone())
    }

    /// Refuse a statement this transaction can no longer take; see
    /// [`TxGate::check`].
    fn check_completed(&self) -> Result<()> {
        self.gate.check()
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.gate.end() {
            self.fire_abort("dropped without commit");
            if self.is_dirty() {
                warn!(
                    transaction_id = %self.id,
                    "Transaction dropped with uncommitted writes — discarding private L0"
                );
            }
            // No writer lock needed — the private L0 drops with the Transaction.
            // Release write guard
            self.session_write_guard.store(false, Ordering::SeqCst);
        }
        // Ended above (or by commit/rollback), so no statement adds a lock after
        // this releases them.
        self.gate.release_row_locks();
        // Phase 2 Day 11: pair with the increment in `new_with_options`.
        // Always runs, regardless of commit/rollback/silent-drop.
        self.db.inflight_tx_count.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Builder for parameterized mutations within a transaction.
///
/// Created by [`Transaction::execute_with()`]. Chain `.param()` calls to bind
/// parameters, then call `.run()` to execute and get an [`ExecuteResult`].
pub struct ExecuteBuilder<'a> {
    tx: &'a Transaction,
    cypher: String,
    params: HashMap<String, Value>,
    timeout: Option<Duration>,
    /// Mirrors [`TxQueryBuilder`]. Without it a caller could attach a token to
    /// a read on this transaction but not to a write, and the mutation
    /// terminal would silently ignore one.
    cancellation_token: Option<CancellationToken>,
    /// Mirrors [`TxQueryBuilder::max_memory`]: a mutation's `MATCH` side
    /// builds the same operators a read does.
    max_memory: Option<usize>,
}

impl<'a> ExecuteBuilder<'a> {
    /// Attach a cancellation token for cooperative cancellation.
    pub fn cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Bind a parameter to the mutation.
    pub fn param<K: Into<String>, V: Into<Value>>(mut self, key: K, value: V) -> Self {
        self.params.insert(key.into(), value.into());
        self
    }

    /// Bind multiple parameters from an iterator.
    pub fn params<'p>(mut self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self {
        for (k, v) in params {
            self.params.insert(k.to_string(), v);
        }
        self
    }

    /// Set maximum execution time for this mutation.
    ///
    /// Replaces `UniConfig::query_timeout` for this statement, in either
    /// direction: a value above the database setting allows a mutation the
    /// setting alone would stop.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }

    /// Cap the memory this mutation may reserve, overriding
    /// `UniConfig::max_query_memory` for this call alone.
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = Some(bytes);
        self
    }

    fn overrides(&self) -> QueryOverrides {
        self.tx.statement_overrides(self.timeout, self.max_memory)
    }

    /// Execute the mutation and return affected row count with detailed stats.
    pub async fn run(self) -> Result<ExecuteResult> {
        let tx = self.tx;
        tx.gate.run(self.run_inner()).await
    }

    /// Inner body of [`Self::run`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn run_inner(self) -> Result<ExecuteResult> {
        let overrides = self.overrides();
        self.tx
            .run_tx_mutation(
                &self.cypher,
                self.params,
                self.cancellation_token,
                overrides,
            )
            .await
    }

    /// Execute the mutation with profiling, returning the [`ExecuteResult`]
    /// (mutation counters from the tx's private L0) together with the
    /// [`ProfileOutput`] (per-operator timings and memory).
    ///
    /// Mirrors `Session::query(cypher).profile()` for the write path:
    /// the mutation is routed through the transaction's private L0
    /// (commit-time serialization), so writes are only visible after
    /// `tx.commit().await?`. The captured profile includes both the
    /// DataFusion runtime stats and the DDL/admin aggregate stat where
    /// applicable.
    pub async fn profile(self) -> Result<(ExecuteResult, ProfileOutput)> {
        let tx = self.tx;
        tx.gate.run(self.profile_inner()).await
    }

    /// Inner body of [`Self::profile`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn profile_inner(self) -> Result<(ExecuteResult, ProfileOutput)> {
        let before = self.tx.snapshot_l0();
        let overrides = self.overrides();
        let (result, profile) = self
            .tx
            .profile_as(
                &self.cypher,
                QueryType::Execute,
                self.params,
                self.cancellation_token,
                overrides,
            )
            .await?;
        let after = self.tx.snapshot_l0();
        Ok((
            Transaction::compute_execute_result(&before, &after, &result),
            profile,
        ))
    }
}

/// Builder for parameterized queries within a transaction.
pub struct TxQueryBuilder<'a> {
    tx: &'a Transaction,
    cypher: String,
    params: HashMap<String, Value>,
    cancellation_token: Option<CancellationToken>,
    timeout: Option<Duration>,
    max_memory: Option<usize>,
}

impl<'a> TxQueryBuilder<'a> {
    /// Bind a parameter to the mutation.
    pub fn param(mut self, name: &str, value: impl Into<Value>) -> Self {
        self.params.insert(name.to_string(), value.into());
        self
    }

    /// Attach a cancellation token for cooperative query cancellation.
    pub fn cancellation_token(mut self, token: CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Set maximum execution time for this query.
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.timeout = Some(duration);
        self
    }

    /// Cap the memory this query may use, overriding
    /// `UniConfig::max_query_memory` for this call alone.
    ///
    /// The session builder has had this since #284; the transaction one was the
    /// only combination of {session, tx} x {Cypher, Locy} without it, which
    /// left the shape that needs a ceiling most — a long-running read inside a
    /// write transaction — with no way to set one.
    pub fn max_memory(mut self, bytes: usize) -> Self {
        self.max_memory = Some(bytes);
        self
    }

    /// Execute the mutation and return affected row count with detailed stats.
    pub async fn execute(self) -> Result<ExecuteResult> {
        let tx = self.tx;
        tx.gate.run(self.execute_inner()).await
    }

    /// Inner body of [`Self::execute`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn execute_inner(self) -> Result<ExecuteResult> {
        let overrides = self.overrides();
        self.tx
            .run_tx_mutation(
                &self.cypher,
                self.params,
                self.cancellation_token,
                overrides,
            )
            .await
    }

    fn overrides(&self) -> QueryOverrides {
        self.tx.statement_overrides(self.timeout, self.max_memory)
    }

    /// Execute as a query and return rows.
    pub async fn fetch_all(self) -> Result<QueryResult> {
        let tx = self.tx;
        tx.gate.run(self.fetch_all_inner()).await
    }

    /// Run the query with profiling, returning the rows together with
    /// per-operator timings and memory.
    ///
    /// The read-path counterpart of [`ExecuteBuilder::profile`], and the
    /// transaction counterpart of `Session::query_with(..).profile()`. Until
    /// this existed the only transaction profiler was on `ExecuteBuilder`, so a
    /// *read* inside a transaction could not be profiled at all.
    ///
    /// Honours `timeout`, `max_memory` and the cancellation token set on this
    /// builder, and the transaction's own cancellation scope.
    pub async fn profile(self) -> Result<(QueryResult, ProfileOutput)> {
        let tx = self.tx;
        tx.gate.run(self.profile_inner()).await
    }

    /// Inner body of [`Self::profile`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn profile_inner(self) -> Result<(QueryResult, ProfileOutput)> {
        let overrides = self.overrides();
        self.tx
            .profile_as(
                &self.cypher,
                QueryType::Cypher,
                self.params,
                self.cancellation_token,
                overrides,
            )
            .await
    }

    /// Inner body of [`Self::fetch_all`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn fetch_all_inner(self) -> Result<QueryResult> {
        let overrides = self.overrides();
        self.tx
            .query_as(
                &self.cypher,
                QueryType::Cypher,
                self.params,
                self.cancellation_token,
                overrides,
            )
            .await
    }

    /// Execute the query and return the first row, or `None` if empty.
    pub async fn fetch_one(self) -> Result<Option<Row>> {
        let result = self.fetch_all().await?;
        Ok(result.into_rows().into_iter().next())
    }

    /// Execute the query and return a cursor for streaming results.
    pub async fn cursor(self) -> Result<QueryCursor> {
        let tx = self.tx;
        tx.gate.run(self.cursor_inner()).await
    }

    /// Inner body of [`Self::cursor`]; the public method runs it
    /// through the gate so any failure poisons the transaction (bug #15).
    async fn cursor_inner(self) -> Result<QueryCursor> {
        let overrides = self.overrides();
        let kind = QueryType::Cypher;
        let (observation, params) = self
            .tx
            .start_statement(&self.cypher, kind, self.params)
            .await?;
        // The limits and the token travel with the stream, which outlives this
        // call; so does the plugin scope the cursor is built in.
        let run = self.tx.statement_run(
            &self.cypher,
            kind,
            params,
            self.cancellation_token,
            overrides,
        );
        let opened = self.tx.with_plugin_scope(self.tx.db.cursor_text(run)).await;
        let cursor = match opened {
            Ok(cursor) => cursor,
            Err(e) => return Err(observation.fail(e)),
        };
        // A cursor runs as it is drained, past this call and possibly past the
        // transaction. A read then still answers from its snapshot; a write
        // must not land in a buffer nothing commits any more.
        let cursor = if self.tx.only_reads(&self.cypher) {
            cursor
        } else {
            self.tx.gate.gate_cursor(cursor)
        };
        Ok(observation.watch(cursor))
    }
}

/// The queries that count the rows `query` writes for: one for each branch of
/// a `UNION`, made of the clauses before the first write.
///
/// `None` for a statement that writes without reading first, or whose rows
/// cannot be counted without running a procedure or subquery again.
fn match_counts(query: &Query) -> Option<Vec<Query>> {
    match query {
        Query::Single(statement) => {
            let clauses = &statement.clauses;
            let first_write = clauses.iter().position(Clause::is_write)?;
            let reads = &clauses[..first_write];
            if reads.is_empty() || reads.iter().any(|c| matches!(c, Clause::Call(_))) {
                return None;
            }
            let mut clauses = reads.to_vec();
            clauses.push(Clause::Return(ReturnClause {
                distinct: false,
                items: vec![ReturnItem::Expr {
                    expr: Expr::FunctionCall {
                        name: "count".to_owned(),
                        args: vec![Expr::Wildcard],
                        distinct: false,
                        window_spec: None,
                    },
                    alias: Some("matched".to_owned()),
                    source_text: None,
                }],
                order_by: None,
                skip: None,
                limit: None,
            }));
            Some(vec![Query::Single(Statement { clauses })])
        }
        Query::Union { left, right, .. } => {
            let mut counts = match_counts(left)?;
            counts.extend(match_counts(right)?);
            Some(counts)
        }
        Query::Schema(_) | Query::Explain(_) | Query::TimeTravel { .. } => None,
    }
}

/// Result of applying a `DerivedFactSet` to a transaction.
#[derive(Debug)]
pub struct ApplyResult {
    /// Number of derived changes replayed, without [`Self::facts_unmatched`].
    ///
    /// A `MERGE` that found what it would have created counts.
    pub facts_applied: usize,
    /// Number of derived changes that did nothing, because what they match is
    /// not in the transaction's snapshot; [`Self::warnings`] then says so.
    ///
    /// A change that calls a procedure or a subquery before it writes is
    /// always counted as applied.
    pub facts_unmatched: usize,
    /// Number of versions that committed between DERIVE evaluation and apply.
    /// 0 means the data was fresh.
    pub version_gap: u64,
    /// What the replayed statements warned of, each once, and that some of them
    /// matched nothing.
    pub warnings: Vec<QueryWarning>,
}

/// Builder for applying a `DerivedFactSet` with staleness controls.
///
/// The default is **fresh-required** (version gap must be 0); see
/// [`Transaction::apply`] for the rationale.
pub struct ApplyBuilder<'a> {
    tx: &'a Transaction,
    derived: DerivedFactSet,
    allow_stale: bool,
    max_version_gap: Option<u64>,
}

impl<'a> ApplyBuilder<'a> {
    /// Require that no commits occurred between DERIVE evaluation and apply.
    /// Returns `StaleDerivedFacts` if the version gap is > 0.
    ///
    /// This is the default since 2.0.7; the method is kept so existing
    /// callers stay valid and intent stays explicit.
    pub fn require_fresh(mut self) -> Self {
        self.allow_stale = false;
        self.max_version_gap = None;
        self
    }

    /// Apply regardless of how many commits happened since the DERIVE was
    /// evaluated. The derivation may be based on data that has since
    /// changed; a gap > 0 is logged at info level.
    ///
    /// `require_fresh`, `allow_stale` and `max_version_gap` set one staleness
    /// policy: the last one called applies. (`max_version_gap` after
    /// `allow_stale` used to be ignored.)
    pub fn allow_stale(mut self) -> Self {
        self.allow_stale = true;
        self.max_version_gap = None;
        self
    }

    /// Allow up to `n` versions of gap between evaluation and apply.
    /// Returns `StaleDerivedFacts` if the gap exceeds `n`. Replaces an
    /// earlier `allow_stale` or `require_fresh`.
    pub fn max_version_gap(mut self, n: u64) -> Self {
        self.allow_stale = false;
        self.max_version_gap = Some(n);
        self
    }

    /// Execute the apply operation.
    pub async fn run(self) -> Result<ApplyResult> {
        self.tx
            .apply_internal(self.derived, self.allow_stale, self.max_version_gap)
            .await
    }
}

/// Write-side host for the `uni-fork` promote engine.
#[async_trait::async_trait]
impl uni_fork::ForkPromoteSink for Transaction {
    async fn bulk_insert_vertices(
        &self,
        label: &str,
        rows: Vec<uni_common::Properties>,
    ) -> Result<Vec<uni_common::core::id::Vid>> {
        // Promote's gate already refused a label the fork declared but
        // primary lacks; any other undeclared label is schemaless (#306).
        self.insert_vertices_batch_impl(&[label], rows, true).await
    }

    async fn bulk_insert_edges(
        &self,
        edge_type: &str,
        edges: Vec<(
            uni_common::core::id::Vid,
            uni_common::core::id::Vid,
            uni_common::Properties,
        )>,
    ) -> Result<()> {
        // As for vertices: an undeclared edge type here is schemaless.
        self.insert_edges_batch_impl(edge_type, edges, true).await
    }

    async fn update_vertex_properties(
        &self,
        label: &str,
        vid: uni_common::core::id::Vid,
        props: uni_common::Properties,
    ) -> Result<()> {
        self.update_vertex_impl(label, vid, props).await
    }

    async fn prepare_vertex_updates(&self, vids: &[uni_common::core::id::Vid]) -> Result<()> {
        self.check_completed()?;
        let writer_lock = self.db.writer.as_ref().ok_or_else(|| UniError::ReadOnly {
            operation: "update_vertex_properties".to_string(),
        })?;
        let writer: &uni_store::Writer = writer_lock.as_ref();
        writer
            .carry_stored_created_at(vids, Some(&self.tx_l0))
            .await
            .map_err(writer_error)
    }

    async fn delete_vertex(&self, label: &str, vid: uni_common::core::id::Vid) -> Result<()> {
        self.delete_vertex_impl(label, vid).await
    }
}
