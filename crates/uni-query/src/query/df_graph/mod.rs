// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Custom graph operators for DataFusion execution.
//!
//! This module provides DataFusion `ExecutionPlan` implementations for graph-specific
//! operations that cannot be expressed in standard relational algebra:
//!
//! - [`GraphScanExec`]: Scans vertices/edges with property materialization
//! - [`GraphExtIdLookupExec`]: Looks up a vertex by external ID
//! - [`GraphTraverseExec`]: Single-hop edge traversal using CSR adjacency
//! - `GraphVariableLengthTraverseExec`: Multi-hop BFS traversal
//! - [`GraphShortestPathExec`]: Shortest path computation
//!
//! # Architecture
//!
//! ```text
//! ┌─────────────────────────────────────────┐
//! │      DataFusion ExecutionPlan Tree      │
//! ├─────────────────────────────────────────┤
//! │  ProjectionExec (DataFusion)            │
//! │       │                                 │
//! │  FilterExec (DataFusion)                │
//! │       │                                 │
//! │  GraphTraverseExec (CUSTOM)             │
//! │       │                                 │
//! │  GraphScanExec (CUSTOM)                 │
//! │       │                                 │
//! │  UniTableProvider + UniMergeExec        │
//! └─────────────────────────────────────────┘
//! ```
//!
//! Graph operators use [`GraphExecutionContext`] to access:
//! - AdjacencyManager for O(1) neighbor lookups
//! - L0 buffers for uncommitted edge visibility
//! - Property manager for lazy property loading

pub mod apply;
pub mod bind_fixed_path;
pub mod bind_zero_length_path;
pub mod bitmap;
pub mod catalog_scan;
pub mod common;
pub mod comprehension;
pub mod deadline_guard;
pub(crate) mod deep_stack_exec;
pub mod edge_source_scan;
pub mod endpoint_hydrate;
mod exists_decorrelate;
pub mod expr_compiler;
pub mod ext_id_lookup;
pub(crate) mod fetch_pushdown;
pub mod iteration_driver;
pub mod locy_abduce;
pub mod locy_assume;
pub mod locy_ast_builder;
pub(crate) mod locy_bdd;
pub mod locy_best_by;
pub mod locy_calibrate;
pub mod locy_complement;
pub mod locy_delta;
pub mod locy_derive;
pub mod locy_errors;
pub mod locy_eval;
pub mod locy_explain;
pub mod locy_fixpoint;
pub mod locy_fold;
pub mod locy_generate;
pub(crate) mod locy_keys;
pub(crate) mod locy_lineage;
pub mod locy_model_invoke;
pub mod locy_priority;
pub mod locy_profile;
pub mod locy_program;
pub mod locy_query;
pub mod locy_row_hash;
pub mod locy_sequence;
pub mod locy_traits;
pub mod locy_validate;
pub mod mutation_common;
pub mod mutation_delete;
pub mod mutation_foreach;
pub mod mutation_remove;
pub mod mutation_set;
pub mod nfa;
pub mod optional_filter;
pub(crate) mod optional_source;
pub mod pattern_comprehension;
pub mod pattern_exists;
pub mod pred_dag;
pub mod procedure_call;
pub mod property_lookup_join;
pub mod quantifier;
pub mod raw_bytes_marker;
mod read_set_exec;
pub mod recursive_cte;
pub mod reduce;
pub mod scan;
pub mod shortest_path;
pub(crate) mod similar_to_expr;
pub mod subquery_join;
mod trail_reach;
pub mod traverse;
pub mod unwind;
pub mod vector_knn;
pub mod vid_lookup_join;

use crate::query::executor::procedure::ProcedureRegistry;
use parking_lot::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use uni_algo::algo::AlgorithmRegistry;
use uni_common::core::id::{Eid, Vid};
use uni_common::core::names::NameKind;
use uni_common::core::schema::Schema;
use uni_store::runtime::context::QueryContext;
use uni_store::runtime::l0::L0Buffer;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::storage::adjacency_budget::CsrLease;
use uni_store::storage::adjacency_manager::AdjacencyManager;
use uni_store::storage::direction::Direction;
use uni_store::storage::manager::StorageManager;

pub mod search_procedures;
use uni_xervo::runtime::ModelRuntime;

use crate::types::QueryWarning;
use uni_common::cypher_value_codec::handle::HandleScope;

pub use apply::GraphApplyExec;
pub use edge_source_scan::EdgeSourceScanExec;
pub use ext_id_lookup::GraphExtIdLookupExec;
// CREATE and MERGE both execute through `MutationExec`; these aliases and
// the `new_*_exec` builders are re-exported here so the planner can refer to
// them by their clause-specific names without a dedicated module each.
pub use mutation_common::{
    MutationContext, MutationExec, MutationExec as MutationCreateExec,
    MutationExec as MutationMergeExec, new_create_exec, new_merge_exec,
};
pub use mutation_delete::MutationDeleteExec;
pub use mutation_foreach::ForeachExec;
pub use mutation_remove::MutationRemoveExec;
pub use mutation_set::MutationSetExec;
pub use optional_filter::OptionalFilterExec;
pub use procedure_call::GraphProcedureCallExec;
pub use read_set_exec::ReadSetRecordingExec;
pub use scan::GraphScanExec;
pub use shortest_path::GraphShortestPathExec;
pub use traverse::{GraphTraverseExec, GraphTraverseMainExec, VirtualEdges};
pub use unwind::GraphUnwindExec;
pub use vector_knn::GraphVectorKnnExec;

pub use locy_best_by::BestByExec;
pub use locy_explain::{ProofTerm, ProvenanceAnnotation, ProvenanceStore};
pub use locy_fixpoint::{
    DerivedScanEntry, DerivedScanExec, DerivedScanRegistry, FixpointClausePlan, FixpointExec,
    FixpointRulePlan, FixpointState, IsRefBinding, MonotonicFoldBinding,
};
pub use locy_fold::FoldExec;
pub use locy_priority::PriorityExec;
pub use locy_program::{DerivedStore, LocyProgramExec, ReusedStrata};
pub use locy_traits::{DerivedFactSource, LocyExecutionContext, ReEvaluation, StrataBaseline};

/// A query deadline that excuses the time a cursor's consumer spent idle.
///
/// The configured deadline plus the idle credit the streaming drain loop
/// accumulates. The credit is shared, so every holder sees credit granted after
/// it took the clock — which a copied `Instant` cannot.
#[derive(Debug, Clone)]
pub(crate) struct DeadlineClock {
    deadline: Option<Instant>,
    credit: Arc<AtomicU64>,
}

impl DeadlineClock {
    /// A clock for `deadline` with no idle credit of its own.
    ///
    /// For a query that does not stream, so no consumer can idle while it
    /// runs.
    pub(crate) fn fixed(deadline: Option<Instant>) -> Self {
        Self {
            deadline,
            credit: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The deadline as of now, with all idle credit granted so far.
    pub(crate) fn effective(&self) -> Option<Instant> {
        effective_deadline(self.deadline, &self.credit)
    }

    /// Whether there is a deadline to enforce at all.
    pub(crate) fn is_set(&self) -> bool {
        self.deadline.is_some()
    }
}

/// What an operator checks as it runs: the query's live deadline and its
/// cancellation token.
///
/// For an operator that produces rows without pulling input for each of them,
/// such as UNWIND expanding a list, so no checkpoint below it fires.
#[derive(Debug, Clone)]
pub(crate) struct QueryBudget {
    deadline: DeadlineClock,
    token: Option<tokio_util::sync::CancellationToken>,
}

impl QueryBudget {
    /// Fail if the query has been cancelled or its deadline has passed.
    pub(crate) fn check(&self) -> anyhow::Result<()> {
        common::check_deadline(self.token.as_ref(), self.deadline.effective())
    }
}

/// `deadline` pushed back by `credit` nanoseconds of consumer idle time.
///
/// `None` when there is no deadline, or when the credit overflows the instant —
/// the consumer has idled longer than any representable budget, so there is
/// nothing left to enforce.
fn effective_deadline(deadline: Option<Instant>, credit: &AtomicU64) -> Option<Instant> {
    let credit = Duration::from_nanos(credit.load(Ordering::Relaxed));
    match deadline {
        Some(deadline) if credit.is_zero() => Some(deadline),
        Some(deadline) => deadline.checked_add(credit),
        None => None,
    }
}

/// The warnings of one statement, as everything that runs in it collects them.
pub(crate) type SharedWarnings = Arc<Mutex<Vec<QueryWarning>>>;

/// Adds `warning` to `warnings`, unless it is there already.
pub(crate) fn push_warning(warnings: &SharedWarnings, warning: QueryWarning) {
    if let Ok(mut warnings) = warnings.lock()
        && !warnings.contains(&warning)
    {
        warnings.push(warning);
    }
}

/// Shared context for graph operators.
///
/// Provides access to graph-specific resources needed during query execution:
/// - CSR adjacency cache for fast neighbor lookups
/// - L0 buffers for MVCC visibility of uncommitted changes
/// - Property manager for lazy-loading vertex/edge properties
/// - Storage manager for schema and dataset access
///
/// # Example
///
/// ```ignore
/// let ctx = GraphExecutionContext::new(
///     storage_manager,
///     l0_buffer,
///     property_manager,
/// );
///
/// // Get neighbors with L0 overlay
/// let neighbors = ctx.get_neighbors(vid, edge_type_id, Direction::Outgoing);
/// ```
/// `Clone` is load-bearing, not a convenience: the physical planner has to take
/// an owned context out of its `Arc` to run the consuming `with_*` builders, and
/// it used to do that by rebuilding from the base constructor and re-attaching
/// fields by hand. Every field not listed in that re-attachment was silently
/// dropped — which is how `deadline`, `cancellation_token`, `warnings` and
/// `handle_scope` came to be reset on every query. Cloning preserves the whole
/// struct by construction, so a field added later cannot reintroduce the bug.
#[derive(Clone)]
pub struct GraphExecutionContext {
    /// The plugin registries and principal of the statement, captured where it
    /// was planned. An operator can run on another task or thread, where the
    /// task-locals they came from are not set ([`Self::plugin_context`]).
    plugins: crate::PluginContext,

    /// See [`Self::statement_time`].
    statement_time: chrono::DateTime<chrono::Utc>,

    /// Storage manager for schema and dataset access.
    storage: Arc<StorageManager>,

    /// L0 visibility context for MVCC.
    l0_context: L0Context,

    /// Property manager for lazy property loading.
    property_manager: Arc<PropertyManager>,

    /// Query timeout deadline.
    deadline: Option<Instant>,

    /// Consumer idle time excused from `deadline`, in nanoseconds.
    ///
    /// A cursor is lazy: the executor yields a batch and then waits to be asked
    /// for the next one. That waiting is not the query running, and
    /// `query_timeout` bounds the query. Without this credit, a caller paging a
    /// large result with any work between batches would be failed for the time
    /// it spent thinking — 30 s by default (#240).
    ///
    /// Zero for every path that drains without pausing, which is every path
    /// other than a cursor, so their behavior is unchanged.
    ///
    /// Shared by `Arc` because the drain loop above the operators accumulates
    /// the credit while the operators read it through their own clone.
    deadline_credit: Arc<AtomicU64>,

    /// Algorithm registry for `uni.algo.*` procedure dispatch.
    algo_registry: Option<Arc<AlgorithmRegistry>>,

    /// External procedure registry for test/user-defined procedures.
    procedure_registry: Option<Arc<ProcedureRegistry>>,
    /// Plugin registry — used by the native-label scan dispatcher
    /// (M5h.2) to route a label's reads through plugin `Storage` when
    /// one is registered via `PluginRegistry::register_label_storage`.
    plugin_registry: Option<Arc<uni_plugin::PluginRegistry>>,
    /// Uni-Xervo runtime used by vector auto-embedding paths.
    xervo_runtime: Option<Arc<ModelRuntime>>,

    /// Runtime warnings collected during query execution.
    warnings: SharedWarnings,

    /// Leases on the adjacency CSRs this query warmed, one per
    /// `(edge_type, direction)`.
    ///
    /// Shared by every clone of the context, so they live until the query's
    /// last operator drops it: no CSR the query reads can be evicted under it
    /// (see `uni_store::storage::adjacency_budget`).
    csr_leases: Arc<parking_lot::Mutex<std::collections::HashMap<(u32, Direction), CsrLease>>>,

    /// Per-query execution counters, shared with the executor.
    ///
    /// Unlike `warnings`, this needs no harvest step: it is an `Arc` of atomics
    /// shared with the `Executor` that seeded it, so the executor reads its own
    /// handle once execution finishes.
    counters: Option<Arc<uni_store::QueryCounters>>,

    /// The statement's DataFusion memory pool, shared with every executor the
    /// statement builds — a procedure's inner query included — so the whole
    /// statement draws on one `max_query_memory` budget. `None` outside an
    /// executor-built plan.
    memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,

    /// See [`Self::statement_limits`].
    limits: Option<Arc<uni_common::statement_limits::StatementLimits>>,

    /// Cooperative cancellation token, threaded from `QueryContext`.
    cancellation_token: Option<tokio_util::sync::CancellationToken>,

    /// Outer transaction's writer handle (FU-1 / M11 #6). Threaded
    /// from the [`crate::Executor`] when the query is running inside a
    /// write-mode transaction; consumed by
    /// `QueryProcedureHost::with_writer` at procedure invocation time
    /// so a declared `WRITE`-mode procedure's Cypher body can mutate
    /// the outer transaction's L0. `Arc<Writer>` (interior-mutable,
    /// no outer lock) matches the executor's writer handle type.
    writer: Option<Arc<uni_store::Writer>>,

    /// Owns the values interned during this query.
    ///
    /// A `collect()` large enough to be worth interning registers its list here
    /// and travels as a 9-byte handle, so the operators above copy the handle
    /// per row instead of the whole list. The scope is dropped with the
    /// context, which is what releases the ids — see
    /// `uni_common::cypher_value_codec::handle`.
    handle_scope: Arc<HandleScope>,
    /// The query's transient-id stream (`uni.create.vNode` / `vEdge`).
    ///
    /// One per query, shared with every sub-plan: an in-query `CALL` runs as a
    /// sub-plan per row, and a stream per procedure host restarted at 0 for
    /// each, so every virtual node in the query was the same node.
    transient_ids: Arc<AtomicU64>,

    /// `K` for a `~=` vector search no `LIMIT` sized
    /// (`UniConfig::vector_knn_default_k`).
    vector_knn_default_k: usize,

    /// The statement's planning environment. A subquery, sub-plan or
    /// procedure body planned during execution plans under it.
    planner_env: Arc<crate::query::planner::PlannerEnv>,

    /// The executor running the statement, when it was built by one: a
    /// procedure host derives the executor for its inner query from it
    /// ([`crate::Executor::child`]), so the inner query inherits the
    /// database's configuration and functions.
    parent_executor: Option<Arc<crate::Executor>>,
}

impl std::fmt::Debug for GraphExecutionContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphExecutionContext")
            .field("l0_context", &self.l0_context)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

/// L0 buffer visibility context for MVCC reads.
///
/// Defined in `uni-store` beside the rest of the L0 visibility machinery — it
/// is made entirely of `uni-store` types and the storage layer needs it too.
/// Re-exported here so the ~30 references across the workspace, including the
/// struct-literal constructions in `crates/uni/src/api/`, are unaffected.
pub use uni_store::runtime::l0_visibility::L0Context;

/// An edge's stored orientation, plus the type the probe identified on the way.
///
/// See [`GraphExecutionContext::resolve_stored_edge`] for when `type_id` is
/// populated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedEdge {
    /// Stored start vertex.
    pub src: u64,
    /// Stored end vertex.
    pub dst: u64,
    /// The edge's type, when the adjacency probe identified it.
    pub type_id: Option<u32>,
}

impl GraphExecutionContext {
    /// Shared constructor for the public entry points. The three public
    /// constructors differ only in the L0 visibility context, deadline,
    /// and cancellation token; every other field starts at its default.
    fn with_parts(
        storage: Arc<StorageManager>,
        l0_context: L0Context,
        property_manager: Arc<PropertyManager>,
        deadline: Option<Instant>,
        cancellation_token: Option<tokio_util::sync::CancellationToken>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
    ) -> Self {
        Self {
            planner_env,
            parent_executor: None,
            plugins: crate::PluginContext::current(),
            statement_time: uni_common::statement_limits::statement_time(),
            storage,
            l0_context,
            property_manager,
            deadline,
            deadline_credit: Arc::new(AtomicU64::new(0)),
            algo_registry: None,
            procedure_registry: None,
            plugin_registry: None,
            xervo_runtime: None,
            warnings: Arc::new(Mutex::new(Vec::new())),
            csr_leases: Arc::default(),
            counters: None,
            memory_pool: None,
            limits: None,
            cancellation_token,
            writer: None,
            handle_scope: Arc::new(HandleScope::new()),
            vector_knn_default_k: uni_common::config::DEFAULT_VECTOR_KNN_K,
            transient_ids: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The plugin registries and principal the statement runs with.
    ///
    /// An operator that calls a procedure or runs a sub-plan does so under
    /// this ([`crate::PluginContext::sync_scope`]): a repartitioned input is
    /// polled by a task of its own and a subquery expression runs on a thread
    /// of its own, and there the statement would be judged as the anonymous
    /// principal's.
    pub(crate) fn plugin_context(&self) -> &crate::PluginContext {
        &self.plugins
    }

    /// The context of a plan nested in this statement: a subquery's, a
    /// correlated body's, a Locy rule's or command's.
    ///
    /// It reads `storage` and `l0_context`, plans under `planner_env`, and has
    /// everything else of the statement: its principal and plugins, clock,
    /// deadline, cancellation token, counters, memory pool, warnings, writer
    /// and registries. This is the only handover from a statement to a plan
    /// inside it. Every field is named, so one added later does not compile
    /// until it is decided here whether a nested plan has it.
    #[must_use]
    pub fn nested(
        &self,
        storage: Arc<StorageManager>,
        l0_context: L0Context,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
    ) -> Self {
        let Self {
            plugins,
            statement_time,
            storage: _,
            l0_context: _,
            property_manager,
            deadline,
            deadline_credit,
            algo_registry,
            procedure_registry,
            plugin_registry,
            xervo_runtime,
            warnings,
            // Keyed by edge type for the adjacency of one storage view, which
            // is not the nested plan's.
            csr_leases: _,
            counters,
            memory_pool,
            limits,
            cancellation_token,
            writer,
            // A plan owns the values it interns: they are released when it
            // ends, once per outer row, rather than with the statement.
            handle_scope: _,
            transient_ids,
            vector_knn_default_k,
            planner_env: _,
            parent_executor,
        } = self;
        Self {
            plugins: plugins.clone(),
            statement_time: *statement_time,
            storage,
            l0_context,
            property_manager: Arc::clone(property_manager),
            deadline: *deadline,
            deadline_credit: Arc::clone(deadline_credit),
            algo_registry: algo_registry.clone(),
            procedure_registry: procedure_registry.clone(),
            plugin_registry: plugin_registry.clone(),
            xervo_runtime: xervo_runtime.clone(),
            warnings: Arc::clone(warnings),
            csr_leases: Arc::default(),
            counters: counters.clone(),
            memory_pool: memory_pool.clone(),
            limits: limits.clone(),
            cancellation_token: cancellation_token.clone(),
            writer: writer.clone(),
            handle_scope: Arc::new(HandleScope::new()),
            transient_ids: Arc::clone(transient_ids),
            vector_knn_default_k: *vector_knn_default_k,
            planner_env,
            parent_executor: parent_executor.clone(),
        }
    }

    /// The statement clock: the instant every no-argument temporal constructor
    /// (`datetime()`, `date()`, ...) in the statement folds to.
    ///
    /// One value for the statement, its subqueries included, so that the
    /// filters a planner translates and the index-key bounds it folds (see
    /// `KeyedPredicate::lance_bound`) read the same clock.
    pub(crate) fn statement_time(&self) -> chrono::DateTime<chrono::Utc> {
        self.statement_time
    }

    /// The interning scope owning values registered during this query.
    pub fn handle_scope(&self) -> &Arc<HandleScope> {
        &self.handle_scope
    }

    /// Create a new graph execution context.
    ///
    /// # Arguments
    ///
    /// * `storage` - Storage manager for schema and dataset access
    /// * `l0` - Current L0 buffer for MVCC visibility
    /// * `property_manager` - Manager for lazy property loading
    /// * `planner_env` - The statement's planning environment
    pub fn new(
        storage: Arc<StorageManager>,
        l0: Arc<RwLock<L0Buffer>>,
        property_manager: Arc<PropertyManager>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
    ) -> Self {
        Self::with_parts(
            storage,
            L0Context::with_current(l0),
            property_manager,
            None,
            None,
            planner_env,
        )
    }

    /// Create context with full L0 visibility.
    ///
    /// # Arguments
    ///
    /// * `storage` - Storage manager for schema and dataset access
    /// * `l0_context` - L0 visibility context with all buffers
    /// * `property_manager` - Manager for lazy property loading
    /// * `planner_env` - The statement's planning environment
    pub fn with_l0_context(
        storage: Arc<StorageManager>,
        l0_context: L0Context,
        property_manager: Arc<PropertyManager>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
    ) -> Self {
        Self::with_parts(
            storage,
            l0_context,
            property_manager,
            None,
            None,
            planner_env,
        )
    }

    /// Create context from a query context.
    pub fn from_query_context(
        storage: Arc<StorageManager>,
        query_ctx: &QueryContext,
        property_manager: Arc<PropertyManager>,
        planner_env: Arc<crate::query::planner::PlannerEnv>,
    ) -> Self {
        let mut ctx = Self::with_parts(
            storage,
            L0Context::from_query_context(query_ctx),
            property_manager,
            query_ctx.deadline,
            query_ctx.cancellation_token.clone(),
            planner_env,
        );
        ctx.counters = query_ctx.counters.clone();
        ctx
    }

    /// Attach the per-query counter set.
    #[must_use]
    pub fn with_counters(mut self, counters: Option<Arc<uni_store::QueryCounters>>) -> Self {
        self.counters = counters;
        self
    }

    /// Attach the statement's memory pool.
    #[must_use]
    pub fn with_memory_pool(
        mut self,
        pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Self {
        self.memory_pool = pool;
        self
    }

    /// The statement's memory pool, if this context belongs to an
    /// executor-built plan.
    pub fn memory_pool(&self) -> Option<&Arc<dyn datafusion::execution::memory_pool::MemoryPool>> {
        self.memory_pool.as_ref()
    }

    /// Hold the expression evaluators to this context's deadline, token and
    /// memory pool, set before. `config` holds the numbers a refusal reports.
    ///
    /// When the statement runs under limits already, the deadline has passed
    /// only if it has for those too: a Locy program's evaluators outlast its
    /// own check of the time, which reports what was derived so far.
    #[must_use]
    pub fn with_statement_limits(mut self, config: &uni_common::UniConfig) -> Self {
        use uni_common::statement_limits::{Interrupt, StatementLimits};
        let budget = self.budget();
        let pool = self.memory_pool.clone();
        let outer = uni_common::statement_limits::current();
        self.limits = Some(Arc::new(
            StatementLimits::new(config.max_query_memory, config.query_timeout)
                .with_interrupt(move || {
                    let cancelled = budget.token.as_ref().is_some_and(|t| t.is_cancelled());
                    match budget.check() {
                        Ok(()) => None,
                        Err(_) if cancelled => Some(Interrupt::Cancelled),
                        Err(_) => match &outer {
                            Some(outer) => outer.interrupted(),
                            None => Some(Interrupt::TimedOut),
                        },
                    }
                })
                .with_used(move || pool.as_ref().map_or(0, |p| p.reserved()))
                .with_statement_time(self.statement_time),
        ));
        self
    }

    /// What this statement's expression evaluators ask before a large
    /// allocation or in a long loop: see [`uni_common::statement_limits`].
    ///
    /// Without limits of its own, those the calling thread runs under.
    pub(crate) fn statement_limits(
        &self,
    ) -> Option<Arc<uni_common::statement_limits::StatementLimits>> {
        self.limits
            .clone()
            .or_else(uni_common::statement_limits::current)
    }

    /// Runs `f` with [`Self::statement_limits`] installed on this thread.
    pub(crate) fn under_limits<R>(&self, f: impl FnOnce() -> R) -> R {
        match &self.limits {
            Some(limits) => limits.enter(f),
            None => f(),
        }
    }

    /// The per-query counter set, if this context belongs to a counted query.
    pub fn counters(&self) -> Option<&Arc<uni_store::QueryCounters>> {
        self.counters.as_ref()
    }

    /// Set `K` for a `~=` vector search that no `LIMIT` sized.
    #[must_use]
    pub fn with_vector_knn_default_k(mut self, k: usize) -> Self {
        self.vector_knn_default_k = k;
        self
    }

    /// `K` for a `~=` vector search that no `LIMIT` sized.
    pub fn vector_knn_default_k(&self) -> usize {
        self.vector_knn_default_k
    }

    /// The query's transient-id stream, for a procedure host to share. See the
    /// field.
    pub(crate) fn transient_ids(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.transient_ids)
    }

    /// Records `n` rows served from an L0 buffer, if counting is active.
    pub fn count_l0_rows(&self, n: usize) {
        if let Some(c) = &self.counters {
            c.add_l0_rows(n);
        }
    }

    /// Records `n` rows served from L1 / Lance storage, if counting is active.
    pub fn count_storage_rows(&self, n: usize) {
        if let Some(c) = &self.counters {
            c.add_storage_rows(n);
        }
    }

    /// Records `n` rows examined by a scan, if counting is active.
    pub fn count_rows_scanned(&self, n: usize) {
        if let Some(c) = &self.counters {
            c.add_rows_scanned(n);
        }
    }

    /// Set query timeout deadline.
    #[must_use]
    pub fn with_deadline(mut self, deadline: Instant) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Attach the cooperative cancellation token for the surrounding query.
    ///
    /// Paired with [`Self::with_deadline`]: `check_timeout` consults both, and a
    /// context carrying neither cannot abort anything it is asked to guard.
    #[must_use]
    pub fn with_cancellation_token(mut self, token: tokio_util::sync::CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Attach the outer transaction's writer handle so declared
    /// `WRITE`-mode procedures invoked through this context can run
    /// their Cypher bodies via the write-enabled inner-query host.
    #[must_use]
    pub fn with_writer(mut self, writer: Arc<uni_store::Writer>) -> Self {
        self.writer = Some(writer);
        self
    }

    /// Borrow the outer transaction's writer handle, if any.
    #[must_use]
    pub fn writer(&self) -> Option<&Arc<uni_store::Writer>> {
        self.writer.as_ref()
    }

    /// Set the algorithm registry for `uni.algo.*` procedure dispatch.
    pub fn with_algo_registry(mut self, registry: Arc<AlgorithmRegistry>) -> Self {
        self.algo_registry = Some(registry);
        self
    }

    /// Get a reference to the algorithm registry, if set.
    pub fn algo_registry(&self) -> Option<&Arc<AlgorithmRegistry>> {
        self.algo_registry.as_ref()
    }

    /// Set the external procedure registry for test/user-defined procedures.
    pub fn with_procedure_registry(mut self, registry: Arc<ProcedureRegistry>) -> Self {
        self.procedure_registry = Some(registry);
        self
    }

    /// Set Uni-Xervo runtime for query-time auto-embedding.
    pub fn with_xervo_runtime(mut self, runtime: Arc<ModelRuntime>) -> Self {
        self.xervo_runtime = Some(runtime);
        self
    }

    /// Get a reference to the procedure registry, if set.
    pub fn procedure_registry(&self) -> Option<&Arc<ProcedureRegistry>> {
        self.procedure_registry.as_ref()
    }

    /// Attach the plugin registry. Required by the M5h.2 native-label
    /// plugin-storage routing in `columnar_scan_vertex_batch_static`.
    pub fn with_plugin_registry(mut self, registry: Arc<uni_plugin::PluginRegistry>) -> Self {
        self.plugin_registry = Some(registry);
        self
    }

    /// Reference to the plugin registry (if set).
    pub fn plugin_registry(&self) -> Option<&Arc<uni_plugin::PluginRegistry>> {
        self.plugin_registry.as_ref()
    }

    /// The statement's planning environment.
    pub fn planner_env(&self) -> &Arc<crate::query::planner::PlannerEnv> {
        &self.planner_env
    }

    /// A planner for a plan nested in the statement (a subquery body planned
    /// during execution), over `schema` and inheriting every other setting
    /// of the statement's environment.
    pub(crate) fn subquery_planner(
        &self,
        schema: &Arc<uni_common::core::schema::Schema>,
    ) -> crate::query::planner::QueryPlanner {
        self.planner_env.with_schema(Arc::clone(schema)).planner()
    }

    /// Record the executor running the statement; see
    /// [`Self::parent_executor`].
    #[must_use]
    pub fn with_parent_executor(mut self, parent: Option<Arc<crate::Executor>>) -> Self {
        self.parent_executor = parent;
        self
    }

    /// The executor running the statement, from which a procedure host
    /// derives its inner query's executor.
    pub fn parent_executor(&self) -> Option<&Arc<crate::Executor>> {
        self.parent_executor.as_ref()
    }

    pub fn xervo_runtime(&self) -> Option<&Arc<ModelRuntime>> {
        self.xervo_runtime.as_ref()
    }

    /// Record a runtime warning.
    ///
    /// A warning already recorded is not recorded again: a sub-plan runs
    /// once per outer row and shares this collector, and the same truncation
    /// reported a thousand times says nothing the first report did not.
    pub fn push_warning(&self, warning: QueryWarning) {
        push_warning(&self.warnings, warning);
    }

    /// The collector behind [`Self::push_warning`], for what outlives this
    /// context.
    pub(crate) fn warnings(&self) -> &SharedWarnings {
        &self.warnings
    }

    /// Warns when `schema` has the label `name` only in another case.
    pub(crate) fn warn_of_unknown_label(&self, schema: &Schema, name: &str) {
        self.warn_of_other_case(NameKind::Label, name, schema.label_in_other_case(name));
    }

    /// Warns when `schema` has the edge type `name` only in another case.
    pub(crate) fn warn_of_unknown_edge_type(&self, schema: &Schema, name: &str) {
        let similar = schema.edge_type_in_other_case(name);
        self.warn_of_other_case(NameKind::EdgeType, name, similar);
    }

    fn warn_of_other_case(&self, kind: NameKind, name: &str, similar: Option<&str>) {
        if let Some(similar) = similar {
            self.push_warning(QueryWarning::NameInOtherCase {
                kind,
                name: name.to_owned(),
                similar: similar.to_owned(),
            });
        }
    }

    /// Take all collected warnings, leaving the collector empty.
    pub fn take_warnings(&self) -> Vec<QueryWarning> {
        self.warnings
            .lock()
            .map(|mut w| std::mem::take(&mut *w))
            .unwrap_or_default()
    }

    /// Check if the query has timed out.
    ///
    /// # Errors
    ///
    /// Returns an error if the deadline has passed.
    pub fn check_timeout(&self) -> anyhow::Result<()> {
        common::check_deadline(self.cancellation_token.as_ref(), self.effective_deadline())
    }

    /// The deadline with credited consumer idle time added back.
    ///
    /// Returns `None` — no deadline — when the credit is large enough to
    /// overflow the instant, which means the consumer has idled longer than any
    /// representable budget and there is nothing left to enforce.
    fn effective_deadline(&self) -> Option<Instant> {
        effective_deadline(self.deadline, &self.deadline_credit)
    }

    /// This query's deadline as a live clock rather than a snapshot.
    ///
    /// For a check that runs later than this call — a deadline guard inside the
    /// plan, a sub-plan's own context. An `Instant` taken now misses every idle
    /// credit granted after it, so a slow cursor consumer is charged its
    /// think-time by whatever holds the snapshot.
    pub(crate) fn deadline_clock(&self) -> DeadlineClock {
        DeadlineClock {
            deadline: self.deadline,
            credit: Arc::clone(&self.deadline_credit),
        }
    }

    /// This query's deadline and cancellation token, for an operator to check.
    pub(crate) fn budget(&self) -> QueryBudget {
        QueryBudget {
            deadline: self.deadline_clock(),
            token: self.cancellation_token.clone(),
        }
    }

    /// Adopt `clock` as this context's deadline, sharing its idle credit.
    #[must_use]
    pub(crate) fn with_deadline_clock(mut self, clock: &DeadlineClock) -> Self {
        self.deadline = clock.deadline;
        self.deadline_credit = Arc::clone(&clock.credit);
        self
    }

    /// Excuse `idle` from this query's deadline.
    ///
    /// Called by the streaming drain loop with the time that elapsed between
    /// handing a batch to the consumer and the consumer asking for the next
    /// one. Accumulates into the private `deadline_credit` counter, which
    /// `effective_deadline` adds back to the configured deadline.
    pub fn credit_idle_time(&self, idle: Duration) {
        let nanos = u64::try_from(idle.as_nanos()).unwrap_or(u64::MAX);
        self.deadline_credit.fetch_add(nanos, Ordering::Relaxed);
    }

    /// Get a reference to the storage manager.
    pub fn storage(&self) -> &Arc<StorageManager> {
        &self.storage
    }

    /// Get a reference to the adjacency manager.
    pub fn adjacency_manager(&self) -> Arc<AdjacencyManager> {
        self.storage.adjacency_manager()
    }

    /// Get a reference to the property manager.
    pub fn property_manager(&self) -> &Arc<PropertyManager> {
        &self.property_manager
    }

    /// Get a reference to the L0 context.
    pub fn l0_context(&self) -> &L0Context {
        &self.l0_context
    }

    /// Resolve a vertex's labels for a traversal-time label predicate.
    ///
    /// A vertex deleted in a live (unflushed) L0 layer resolves to an empty
    /// label set: its tombstone is recorded but its persisted `VidLabelsIndex`
    /// entry survives until the next flush, so consulting the index directly
    /// would resurrect stale labels for a deleted vertex (#140). Returning
    /// `Some(empty)` — rather than `None` — makes every label predicate reject
    /// the deleted vertex instead of admitting it through a fail-open path.
    ///
    /// Otherwise checks the L0 chain first (which also records the read for
    /// SSI), then the persisted `VidLabelsIndex`. The L0 chain covers fork-local
    /// and committed-but-unflushed writes; the index covers vertices that live
    /// only in Lance storage — notably every vertex on a fork, whose data is
    /// flushed to Lance before branching. Returns `None` only when the vertex
    /// is absent from both, in which case callers fall back to the label that
    /// scoped the traversal.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// if let Some(labels) = ctx.resolve_vertex_labels(target_vid, &query_ctx) {
    ///     keep = labels.iter().any(|l| l == "B");
    /// }
    /// ```
    pub fn resolve_vertex_labels(&self, vid: Vid, query_ctx: &QueryContext) -> Option<Vec<String>> {
        if uni_store::runtime::l0_visibility::is_vertex_deleted(vid, Some(query_ctx)) {
            return Some(Vec::new());
        }
        uni_store::runtime::l0_visibility::get_vertex_labels_optional(vid, query_ctx)
            .or_else(|| self.storage.get_labels_from_index(vid))
    }

    /// Wall-clock deadline for the surrounding query, if any, as of now.
    ///
    /// A snapshot: it includes the idle credit granted so far and none granted
    /// later. Only for a caller that checks it before a cursor's consumer can
    /// idle again, such as a Locy evaluation, which does not stream; anything
    /// checked from inside a cursor's plan holds the context's live deadline clock.
    #[must_use]
    pub fn deadline_for_host(&self) -> Option<Instant> {
        self.effective_deadline()
    }

    /// Cancellation token clone for the surrounding query, if any.
    ///
    /// Internal accessor for [`crate::query::executor::procedure_host::QueryProcedureHost`].
    #[must_use]
    pub fn cancellation_token_for_host(&self) -> Option<tokio_util::sync::CancellationToken> {
        self.cancellation_token.clone()
    }

    /// Create a query context for property manager calls.
    ///
    /// If there is no current L0 buffer (e.g., for snapshot queries), creates an empty one.
    pub fn query_context(&self) -> QueryContext {
        let l0 = self
            .l0_context
            .current_l0
            .clone()
            .unwrap_or_else(|| Arc::new(RwLock::new(L0Buffer::new(0, None))));

        let mut ctx = QueryContext::new_with_pending(
            l0,
            self.l0_context.transaction_l0.clone(),
            self.l0_context.pending_flush_l0s.clone(),
        );
        if let Some(deadline) = self.effective_deadline() {
            ctx.set_deadline(deadline);
        }
        // Carry the counters through. The scan path does not need this — it
        // builds a `ScanRequest` and puts them there directly — but vector and
        // FTS search have no `ScanRequest`, so this `QueryContext` is the only
        // channel by which their index-consultation counts can be attributed to
        // the query that caused them.
        if let Some(counters) = self.counters.clone() {
            ctx.set_counters(counters);
        }
        // Property reads go through the shared, live property manager; a
        // pinned view's L1 visibility travels with the context.
        ctx.set_l1_visibility(self.storage.pinned_row_visibility());
        ctx
    }

    /// Ensure adjacency CSRs are warmed for the given edge types and direction.
    ///
    /// This loads any missing CSR data from storage into the adjacency manager
    /// so that subsequent `get_neighbors` calls return complete results, and
    /// takes a lease on each CSR that this context holds until the query ends,
    /// so the cache budget cannot evict a CSR the query reads. Call it before
    /// any neighbor read of the types; debug builds assert the lease.
    pub async fn ensure_adjacency_warmed(
        &self,
        edge_type_ids: &[u32],
        direction: Direction,
    ) -> anyhow::Result<()> {
        let am = self.adjacency_manager();
        // Manifest pin only: a transaction's pin must NOT filter the warm of
        // the shared CSR; its reads are filtered instead (see
        // StorageManager::snapshot_version_hwm).
        let version = self.storage.snapshot_version_hwm();
        for &etype_id in edge_type_ids {
            for &dir in direction.expand() {
                // Warm each (edge_type, direction) CSR exactly once, gated on the
                // CSR itself — NOT on the dual-write overlay. The previous
                // `is_active_for` gate skipped warming whenever the overlay held
                // ANY edge for the direction; on a fork a single relationship
                // `SET` dual-writes one edge into that direction's overlay, which
                // then suppressed loading the inherited L1/L2 edges — silently
                // dropping every inherited edge from reads of that direction
                // (reverse traversal in #110). `get_neighbors` always merges the
                // CSR with the overlay and dedups by `eid`, so warming when the
                // overlay also holds edges never double-counts; committed-
                // unflushed edges remain in the overlay until flush re-warms the
                // CSR (executor `apply_compaction` → `AdjacencyManager::warm`).
                // `warm_adjacency_coalesced` fast-paths on `has_csr`, keeping
                // this idempotent (warm-once) and stampede-safe (Issue #13).
                // Revalidate before trusting the cache. Presence alone was the
                // gate, and the CSR is never invalidated by a flush — sound for
                // the handle that owns the writer, whose commits go straight
                // into the overlay, but a second handle (a read-only reader
                // beside a writer) gets no such updates and was pinned to the
                // edge set it first traversed, permanently. Issue #168.
                if self.storage.requires_adjacency_revalidation()
                    && !self.storage.adjacency_csr_is_fresh(etype_id, dir).await
                {
                    self.storage.invalidate_adjacency_csr(etype_id, dir);
                }
                // The query keeps a lease on every CSR it reads, so the cache
                // budget cannot evict one between this warm and the reads.
                let key = (etype_id, dir);
                if self.csr_leases.lock().contains_key(&key) && am.has_csr(etype_id, dir) {
                    continue;
                }
                let lease = match am.lease(etype_id, dir) {
                    Some(lease) => lease,
                    None => {
                        self.storage
                            .warm_adjacency_coalesced(etype_id, dir, version)
                            .await?
                    }
                };
                self.csr_leases.lock().insert(key, lease);
            }
        }
        Ok(())
    }

    /// Create a boxed warming future for use in DataFusion stream state machines.
    ///
    /// Wraps `ensure_adjacency_warmed` into a `Pin<Box<dyn Future<Output = DFResult<()>> + Send>>`
    /// suitable for polling in stream `poll_next` implementations.
    pub fn warming_future(
        self: &Arc<Self>,
        edge_type_ids: Vec<u32>,
        direction: Direction,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = datafusion::common::Result<()>> + Send>>
    {
        let ctx = self.clone();
        Box::pin(async move {
            ctx.ensure_adjacency_warmed(&edge_type_ids, direction)
                .await
                .map_err(common::exec_err)
        })
    }

    /// Every vertex [`Self::get_neighbors`] can return a neighbor for, for any
    /// of `edge_type_ids` along `direction` — a superset of it.
    ///
    /// Reads the layers `get_neighbors` reads and no others: the adjacency
    /// manager (with the shadow CSR when this is a versioned read), the buffers
    /// a transaction was pinned with and the transaction L0's edges. A vertex whose edges are all
    /// tombstoned may be reported; a vertex with a visible edge is never
    /// missed. Warm the types first ([`Self::ensure_adjacency_warmed`]), as
    /// a traversal does, or the Main CSR is not there to enumerate.
    pub fn edge_source_candidates(
        &self,
        edge_type_ids: &[u32],
        direction: Direction,
    ) -> std::collections::HashSet<Vid> {
        // A pinned read resurrects shadow entries, so their vertices count.
        let pinned = self.storage.edge_visibility().is_some();
        let am = self.adjacency_manager();
        let mut out = std::collections::HashSet::new();
        for &edge_type in edge_type_ids {
            am.collect_source_vids(edge_type, direction, pinned, &mut out, &*self.csr_leases);
        }
        self.storage
            .collect_pinned_edge_sources(edge_type_ids, direction, &mut out);
        // `neighbors_for_vid` overlays the transaction L0 on top.
        if let Some(tx_l0) = &self.l0_context.transaction_l0 {
            uni_store::runtime::l0_visibility::collect_l0_edge_sources(
                &tx_l0.read(),
                edge_type_ids,
                direction,
                &mut out,
            );
        }
        out
    }

    /// Whether this query records what it reads into a transaction read set.
    ///
    /// True only inside a read-write transaction with SSI on. An operator that
    /// would skip rows the pattern logically depends on — a vertex with no
    /// edge of a type yet is still a read a concurrent insert must conflict
    /// with — has to read them all when this holds.
    pub fn records_read_set(&self) -> bool {
        self.l0_context
            .transaction_l0
            .as_ref()
            .is_some_and(|l0| l0.read().occ_read_set.is_some())
    }

    /// Get neighbors for a vertex, merging CSR and all L0 buffers.
    ///
    /// This implements the MVCC visibility rules:
    /// 1. Load from CSR (L2 + L1 merged, auto-warms on cache miss)
    /// 2. Overlay pending flush L0s (oldest to newest)
    /// 3. Overlay current L0
    /// 4. Overlay transaction L0 (if present)
    /// 5. Filter tombstones (handled by overlay)
    ///
    /// # Arguments
    ///
    /// * `vid` - Source vertex ID
    /// * `edge_type` - Edge type ID to traverse
    /// * `direction` - Traversal direction (Outgoing, Incoming, or Both)
    ///
    /// # Returns
    ///
    /// Vector of (neighbor VID, edge ID) pairs.
    pub fn get_neighbors(&self, vid: Vid, edge_type: u32, direction: Direction) -> Vec<(Vid, Eid)> {
        // Single-vid case: acquire the transaction-L0 guard once for this
        // vertex (the batch path amortizes it across many vertices).
        let tx_guard = self.l0_context.transaction_l0.as_ref().map(|l0| l0.read());
        self.neighbors_for_vid(vid, edge_type, direction, tx_guard.as_deref(), true)
    }

    /// Get neighbors for multiple vertices in batch.
    ///
    /// More efficient than calling `get_neighbors` repeatedly as it amortizes
    /// lock acquisition for L0 buffers.
    ///
    /// # Arguments
    ///
    /// * `vids` - Source vertex IDs
    /// * `edge_type` - Edge type ID to traverse
    /// * `direction` - Traversal direction
    ///
    /// # Returns
    ///
    /// Vector of (source VID, neighbor VID, edge ID) triples.
    pub fn get_neighbors_batch(
        &self,
        vids: &[Vid],
        edge_type: u32,
        direction: Direction,
    ) -> Vec<(Vid, Vid, Eid)> {
        let tx_guard = self.l0_context.transaction_l0.as_ref().map(|l0| l0.read());

        let mut results = Vec::new();
        for &vid in vids {
            // record_reads=false: the whole batch is recorded in one read-set
            // lock below instead of two lock acquisitions per source vertex.
            let neighbors =
                self.neighbors_for_vid(vid, edge_type, direction, tx_guard.as_deref(), false);
            results.extend(
                neighbors
                    .into_iter()
                    .map(|(neighbor, eid)| (vid, neighbor, eid)),
            );
        }
        drop(tx_guard);
        self.record_neighbor_reads_batch(vids, &results);
        results
    }

    /// Resolve an edge's STORED `(src, dst)` orientation given a traversed hop.
    ///
    /// A relationship in a path must report its stored (start -> end) direction
    /// even when the path traversed it backward (undirected `-[r]-` or incoming
    /// `<-[r]-`). This first consults the L0 visibility chain (exact for
    /// in-memory edges); if the edge has been flushed to durable storage and is
    /// no longer L0-resident, it recovers the orientation with a bounded
    /// directed-outgoing adjacency probe: the edge is stored
    /// `(traversal_src -> traversal_dst)` iff `eid` appears among
    /// `traversal_src`'s outgoing neighbours for one of `edge_type_ids`,
    /// otherwise it is the reverse. Falls back to the traversal order only when
    /// the probe is inconclusive (e.g. the type carries no CSR adjacency).
    ///
    /// The probe costs at most the out-degree of one vertex per candidate edge
    /// type — never a full edge scan — and reads the adjacency manager directly,
    /// so it does not perturb the SSI read-set.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// let (src, dst) =
    ///     ctx.resolve_stored_edge_endpoints(eid, node_path[i], node_path[i + 1], &edge_type_ids);
    /// ```
    #[must_use]
    pub fn resolve_stored_edge_endpoints(
        &self,
        eid: Eid,
        traversal_src: Vid,
        traversal_dst: Vid,
        edge_type_ids: &[u32],
    ) -> (u64, u64) {
        let resolved = self.resolve_stored_edge(eid, traversal_src, traversal_dst, edge_type_ids);
        (resolved.src, resolved.dst)
    }

    /// [`Self::resolve_stored_edge_endpoints`], additionally reporting the edge
    /// type the probe identified.
    ///
    /// `type_id` is `Some` only when the adjacency probe ran and succeeded —
    /// that is, for a flushed edge. An L0-resident edge resolves from the
    /// visibility chain without ever asking which type it is, and an
    /// inconclusive probe identifies nothing. Callers that need a type name
    /// should therefore consult the L0 chain *and* this, in either order:
    /// exactly one of the two has the answer for any given edge.
    ///
    /// This exists because the probe already determines the type in order to
    /// find the edge, and discarding it left flushed relationships reporting a
    /// placeholder type name.
    #[must_use]
    pub fn resolve_stored_edge(
        &self,
        eid: Eid,
        traversal_src: Vid,
        traversal_dst: Vid,
        edge_type_ids: &[u32],
    ) -> ResolvedEdge {
        // 1. L0 visibility chain — exact stored endpoints for in-memory edges.
        let query_ctx = self.query_context();
        if let Some((src, dst)) =
            uni_store::runtime::l0_visibility::get_edge_endpoints(eid, &query_ctx)
        {
            return ResolvedEdge {
                src: src.as_u64(),
                dst: dst.as_u64(),
                type_id: None,
            };
        }

        // 2. Flushed (L1-resident) edge: recover orientation via a directed
        //    outgoing adjacency probe. Read the adjacency manager / versioned
        //    snapshot directly so the probe stays out of the SSI read-set.
        //
        //    When the caller could not supply the edge's type ids (e.g. an
        //    anonymous `-[]-` relationship reaching BindFixedPath without a
        //    `_type` column), fall back to the adjacency manager's warmed types
        //    — exactly the set traversed by this query, so still a bounded probe.
        let adjacency_manager = self.adjacency_manager();
        let warmed_fallback: Vec<u32>;
        let probe_types: &[u32] = if edge_type_ids.is_empty() {
            warmed_fallback = adjacency_manager.known_edge_type_ids();
            &warmed_fallback
        } else {
            edge_type_ids
        };
        // Returns the edge type that places `eid` on `vid`'s outgoing side.
        // The type is a by-product of the search, not extra work.
        // Best effort: a type this query did not warm is probed through
        // whatever is cached plus the overlay, and a miss falls through to the
        // inconclusive branch below.
        let outgoing_type = |vid: Vid| -> Option<u32> {
            probe_types.iter().copied().find(|&etype| {
                self.storage
                    .neighbors_best_effort(vid, etype, Direction::Outgoing)
                    .iter()
                    .any(|&(_, e)| e == eid)
            })
        };

        if let Some(type_id) = outgoing_type(traversal_src) {
            ResolvedEdge {
                src: traversal_src.as_u64(),
                dst: traversal_dst.as_u64(),
                type_id: Some(type_id),
            }
        } else if let Some(type_id) = outgoing_type(traversal_dst) {
            ResolvedEdge {
                src: traversal_dst.as_u64(),
                dst: traversal_src.as_u64(),
                type_id: Some(type_id),
            }
        } else {
            // 3. Inconclusive (no CSR adjacency for this type): preserve the
            //    long-standing traversal-order behaviour.
            ResolvedEdge {
                src: traversal_src.as_u64(),
                dst: traversal_dst.as_u64(),
                type_id: None,
            }
        }
    }

    /// Resolve a single vertex's neighbours, overlaying the transaction L0
    /// (if visible) and recording the traversal into the SSI read-set.
    ///
    /// `tx_guard` is the already-acquired read guard over the transaction
    /// L0 buffer (if any), so batch callers acquire the lock once and pass
    /// the borrow in for every vertex.
    /// When `record_reads` is false the caller takes responsibility for
    /// recording the traversal into the SSI read-set (the batch path records
    /// once per batch via [`record_neighbor_reads_batch`]).
    ///
    /// [`record_neighbor_reads_batch`]: Self::record_neighbor_reads_batch
    fn neighbors_for_vid(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        tx_guard: Option<&L0Buffer>,
        record_reads: bool,
    ) -> Vec<(Vid, Eid)> {
        // Main CSR + overlay (dual-write), filtered to what this view sees
        // when it is pinned — a time-travel snapshot or a transaction.
        // The query's own leases go with the read: debug builds check that
        // one of them covers the CSR read.
        let mut neighbors = self
            .storage
            .neighbors(vid, edge_type, direction, &*self.csr_leases);

        // Overlay the transaction's own writes (they bypass Writer/AM), which
        // it always sees whatever its pin.
        if let Some(tx_guard) = tx_guard {
            uni_store::runtime::l0_visibility::overlay_l0_neighbors(
                vid,
                edge_type,
                direction,
                tx_guard,
                &mut neighbors,
                None,
            );
        }

        if record_reads && let Some(tx_guard) = tx_guard {
            Self::record_neighbor_reads(tx_guard, vid, &neighbors);
        }

        neighbors
    }

    /// Records traversed edges and discovered neighbours into the SSI read-set.
    ///
    /// No-op unless this is a read-write transaction (`occ_read_set` is `Some`
    /// only then), so read-only and analytical traversals pay nothing. Recording
    /// the source plus each neighbour vid and edge id gives item-level
    /// antidependency coverage for traversals, matching the keyed read paths.
    ///
    /// Takes the transaction's buffer already locked. Locking it here again
    /// deadlocked with a writer queued between the two reads: the lock is
    /// fair, so the second read waited for the writer and the writer for the
    /// first.
    fn record_neighbor_reads(tx_l0: &L0Buffer, src: Vid, neighbors: &[(Vid, Eid)]) {
        let Some(read_set) = &tx_l0.occ_read_set else {
            return;
        };
        let mut rs = read_set.lock();
        rs.vertices.insert(src);
        for (nbr, eid) in neighbors {
            rs.vertices.insert(*nbr);
            rs.edges.insert(*eid);
        }
    }

    /// Batch variant of [`record_neighbor_reads`](Self::record_neighbor_reads):
    /// records an entire expansion batch under ONE read-set lock instead of
    /// two lock acquisitions per source vertex.
    ///
    /// `srcs` is recorded in full — a source with zero neighbours is still a
    /// read ("no edges here") that a concurrent edge insert must conflict
    /// with, exactly as the per-vertex recorder behaves.
    fn record_neighbor_reads_batch(&self, srcs: &[Vid], triples: &[(Vid, Vid, Eid)]) {
        if srcs.is_empty() && triples.is_empty() {
            return;
        }
        let Some(tx_l0) = &self.l0_context.transaction_l0 else {
            return;
        };
        let guard = tx_l0.read();
        let Some(read_set) = &guard.occ_read_set else {
            return;
        };
        let mut rs = read_set.lock();
        for src in srcs {
            rs.vertices.insert(*src);
        }
        for (_, nbr, eid) in triples {
            rs.vertices.insert(*nbr);
            rs.edges.insert(*eid);
        }
    }

    /// Records the vertex/edge ids in the given batch columns into the read-set.
    ///
    /// Used by [`ReadSetRecordingExec`] to capture the identities of rows that
    /// survived a scan's filters. No-op when there is no transaction read-set
    /// (read-only / analytical contexts).
    ///
    /// [`ReadSetRecordingExec`]: crate::query::df_graph::ReadSetRecordingExec
    pub(crate) fn record_batch_ids(
        &self,
        batch: &arrow_array::RecordBatch,
        vertex_cols: &[usize],
        edge_cols: &[usize],
    ) {
        use arrow_array::{Array, UInt64Array};

        if vertex_cols.is_empty() && edge_cols.is_empty() {
            return;
        }
        let Some(tx_l0) = &self.l0_context.transaction_l0 else {
            return;
        };
        let guard = tx_l0.read();
        let Some(read_set) = &guard.occ_read_set else {
            return;
        };
        let mut rs = read_set.lock();
        for &col in vertex_cols {
            if let Some(arr) = batch.column(col).as_any().downcast_ref::<UInt64Array>() {
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        rs.vertices.insert(Vid::from(arr.value(i)));
                    }
                }
            }
        }
        for &col in edge_cols {
            if let Some(arr) = batch.column(col).as_any().downcast_ref::<UInt64Array>() {
                for i in 0..arr.len() {
                    if !arr.is_null(i) {
                        rs.edges.insert(Eid::from(arr.value(i)));
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One traversal takes the transaction buffer's read lock once.
    ///
    /// Taken twice, a writer that queues between the two deadlocks it: the
    /// lock lets no new reader past a waiting writer. Runs on threads of its
    /// own, so a hang fails the test instead of stalling it.
    #[tokio::test]
    async fn neighbors_are_read_under_one_lock_while_writers_queue() {
        use uni_common::core::schema::SchemaManager;
        use uni_store::runtime::l0::OccReadSet;

        const TRAVERSALS: usize = 50_000;
        let dir = tempfile::tempdir().unwrap();
        let schema = Arc::new(
            SchemaManager::load(dir.path().join("schema.json"))
                .await
                .unwrap(),
        );
        let edge_type = schema.add_edge_type("R", vec![], vec![]).unwrap();
        let storage = Arc::new(
            StorageManager::new(
                dir.path().join("storage").to_str().unwrap(),
                Arc::clone(&schema),
            )
            .await
            .unwrap(),
        );
        let properties = Arc::new(PropertyManager::new(
            Arc::clone(&storage),
            schema,
            uni_store::runtime::property_manager::PRIVATE_CACHE_BYTES,
        ));
        let read_set = Arc::new(parking_lot::Mutex::new(OccReadSet::default()));
        let mut buffer = L0Buffer::new(0, None);
        buffer.occ_read_set = Some(Arc::clone(&read_set));
        let tx_l0 = Arc::new(RwLock::new(buffer));
        let mut l0 = L0Context::with_current(Arc::new(RwLock::new(L0Buffer::new(0, None))));
        l0.transaction_l0 = Some(Arc::clone(&tx_l0));
        let env = Arc::new(crate::query::planner::PlannerEnv::detached(
            storage.schema_manager().schema(),
        ));
        let ctx = GraphExecutionContext::with_l0_context(storage, l0, properties, env);
        ctx.ensure_adjacency_warmed(&[edge_type], Direction::Outgoing)
            .await
            .unwrap();

        let (done, finished) = std::sync::mpsc::channel();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let writer_stop = Arc::clone(&stop);
        std::thread::spawn(move || {
            while !writer_stop.load(Ordering::Relaxed) {
                drop(tx_l0.write());
            }
        });
        std::thread::spawn(move || {
            for _ in 0..TRAVERSALS {
                ctx.get_neighbors(Vid::from(7), edge_type, Direction::Outgoing);
            }
            let _ = done.send(());
        });
        let outcome = finished.recv_timeout(std::time::Duration::from_secs(60));
        stop.store(true, Ordering::Relaxed);
        // `Timeout` is the deadlock; `Disconnected` a panic in the traversal.
        assert_eq!(outcome, Ok(()), "the traversal did not finish");
        // The source is recorded as read even with no neighbours.
        assert!(read_set.lock().vertices.contains(&Vid::from(7)));
    }

    #[test]
    fn test_l0_context_empty() {
        let ctx = L0Context::empty();
        assert!(ctx.current_l0.is_none());
        assert!(ctx.transaction_l0.is_none());
        assert!(ctx.pending_flush_l0s.is_empty());
    }
}
