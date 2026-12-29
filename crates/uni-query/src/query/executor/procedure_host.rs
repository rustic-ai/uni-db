// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Concrete [`ProcedureHost`] implementation backed by a snapshot of
//! [`GraphExecutionContext`].
//!
//! `ProcedurePlugin` impls living in `crates/uni-query/src/procedures_plugin/`
//! (host-coupled plugins for `uni.schema.*`, `uni.vector.*`, `uni.fts.*`,
//! `uni.search`, `uni.algo.*`) downcast a `&dyn ProcedureHost` to
//! [`QueryProcedureHost`] to reach the storage, schema, algorithm
//! registry, L0 visibility, query context, deadline, and other host
//! facilities that the `uni-plugin` ABI cannot expose without a cyclic
//! dependency. This is the interim bridge while the proposal-spec
//! `session` / `tx` plumbing waits on the M6 ABI freeze.

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use uni_common::core::names::as_written;

use arrow_schema::SchemaRef;
use tokio_util::sync::CancellationToken;
use uni_algo::algo::AlgorithmRegistry;
use uni_plugin::traits::procedure::{ProcedureHost, ProcedureMode};
use uni_store::runtime::context::QueryContext;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::runtime::writer::Writer;
use uni_store::storage::manager::StorageManager;
use uni_xervo::runtime::ModelRuntime;

use crate::query::deep_stack::{self, OnStack};
use crate::query::df_graph::{DeadlineClock, GraphExecutionContext, L0Context, SharedWarnings};
use crate::query::executor::procedure::ProcedureRegistry;

// Rust guideline compliant

/// Host facade exposing a snapshot of [`GraphExecutionContext`] to
/// in-tree procedure plugins.
///
/// Built-in host-coupled procedures invoked via `CALL uni.X` receive a
/// `ProcedureContext` whose `host` field points at a `QueryProcedureHost`
/// constructed by the dispatch sites
/// (`procedure_call::execute_plugin_procedure` and
/// `executor::procedure`). Plugins downcast to recover the concrete
/// type, then call the typed accessors below.
///
/// All fields are owned (Arc-shared) rather than borrowed, so the host
/// is `'static`-friendly — which is the constraint
/// [`std::any::Any`] imposes for downcasting. Construction is a small
/// number of Arc-clones; the per-call cost is negligible.
#[derive(Clone)]
pub struct QueryProcedureHost {
    storage: Arc<StorageManager>,
    algo_registry: Option<Arc<AlgorithmRegistry>>,
    procedure_registry: Option<Arc<ProcedureRegistry>>,
    xervo_runtime: Option<Arc<ModelRuntime>>,
    property_manager: Option<Arc<PropertyManager>>,
    l0_context: L0Context,
    /// The surrounding query's deadline, read live at each use.
    ///
    /// A clock rather than an `Instant` so a check made after the host was
    /// built still sees idle credit a cursor's consumer earned since.
    deadline: Option<DeadlineClock>,
    /// Per-query counters, inherited from the `GraphExecutionContext`.
    ///
    /// Procedures reach storage through [`Self::query_context`] rather than a
    /// `ScanRequest`, so without this a `CALL uni.vector.query(...)` executes
    /// with no way to attribute what it consulted back to the query (#175).
    counters: Option<Arc<uni_store::QueryCounters>>,
    /// The outer statement's memory pool, handed to every inner query so a
    /// procedure called once per row draws on the statement's budget rather
    /// than on a fresh full-size pool per call.
    memory_pool: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    cancellation_token: Option<CancellationToken>,
    /// Per-request projection map: output variable name → requested
    /// property names. Populated from the surrounding query's plan in
    /// `procedure_call.rs::execute_plugin_procedure`. Empty if the
    /// procedure is invoked without surrounding projection context
    /// (simple-executor path).
    target_properties: HashMap<String, Vec<String>>,
    /// Per-request YIELD list: `(yield_name, alias)`. Search procedures
    /// (`uni.vector.query` / `.fts.query` / `.search`) need this to
    /// expand `node` yields into the planner-expected
    /// `{alias}._vid` / `{alias}` / `{alias}._labels` / `{alias}.X`
    /// column shape; other plugins ignore it.
    yield_items: Vec<(String, Option<String>)>,
    /// Per-request planner-expected output schema. When the plugin
    /// produces a batch whose schema matches this, the dispatcher
    /// passes it through without reprojection.
    expected_schema: Option<SchemaRef>,
    /// Monotonic per-query counter feeding `allocate_transient_id`
    /// (M5g). Shared across `Clone`s of the host so all dispatches
    /// within the same procedure invocation draw from one stream.
    /// Bottom 63 bits become a `Vid`/`Eid` after OR-ing with
    /// `Vid::EPHEMERAL_BIT`.
    transient_counter: Arc<AtomicU64>,
    /// Outer transaction's writer handle, threaded through when the
    /// host is constructed inside a write transaction. Required for
    /// `Write`/`Schema`/`Dbms`-mode invocations of
    /// [`Self::execute_inner_query`]; when `None`, write-mode inner
    /// queries fail with a clear "no writer available" error.
    writer: Option<Arc<Writer>>,
    /// Re-entrancy depth for declared-trigger action bodies (WS-A R1).
    ///
    /// A host built for a normal query / procedure invocation carries
    /// `0`. When a declared trigger fires, the host it runs its action
    /// body against carries `1`; if that action writes rows that
    /// re-fire a declared trigger, the next host carries `2`, and so on.
    /// The synthetic-trigger plugin refuses to fire once this exceeds
    /// [`Self::MAX_TRIGGER_DEPTH`], collapsing an otherwise-unbounded
    /// self-referential write storm to a bounded chain. Propagated
    /// through [`Self::execute_inner_query`] so the commit the action
    /// produces stamps the incremented depth onto the host it builds for
    /// its own triggers.
    trigger_depth: u32,
    /// The executor of the statement this host runs inside, when there is
    /// one. [`Self::execute_inner_query`] derives the inner query's executor
    /// from it ([`Executor::child`]), so the inner query inherits the
    /// database's configuration (`strict_schema`, the file sandbox, limits),
    /// custom functions and planning environment instead of starting from
    /// built-in defaults.
    parent_executor: Option<Arc<crate::query::executor::Executor>>,
    /// The surrounding statement's warnings; a list nobody reads where there
    /// is no statement.
    warnings: SharedWarnings,
}

/// `row` with its columns called as in the statement.
fn columns_as_written(
    row: HashMap<String, uni_common::Value>,
) -> HashMap<String, uni_common::Value> {
    if row
        .keys()
        .all(|key| matches!(as_written(key), Cow::Borrowed(_)))
    {
        return row;
    }
    row.into_iter()
        .map(|(key, value)| (as_written(&key).into_owned(), value))
        .collect()
}

impl QueryProcedureHost {
    /// Maximum declared-trigger action re-entrancy depth (WS-A R1).
    ///
    /// A depth of `1` is the trigger's own action body; deeper values
    /// mean the action re-fired another declared trigger. Firing is
    /// refused past this cap so a self-referential trigger terminates
    /// instead of driving an unbounded async write storm.
    pub const MAX_TRIGGER_DEPTH: u32 = 4;
    /// Snapshot the host-shaped components of `graph_ctx`. The
    /// per-request fields start empty; use
    /// [`Self::from_graph_ctx_with_request`] when the surrounding query
    /// has projection / yield context.
    #[must_use]
    pub fn from_graph_ctx(graph_ctx: &GraphExecutionContext) -> Self {
        Self::from_graph_ctx_with_request(graph_ctx, HashMap::new(), Vec::new(), None)
    }

    /// Snapshot the host-shaped components of `graph_ctx` along with
    /// the per-request projection map, YIELD list, and planner-expected
    /// output schema. Used by the DataFusion procedure dispatcher
    /// (`procedure_call.rs::execute_plugin_procedure`) to feed search
    /// procedures (`uni.vector.query` etc.) everything they need to
    /// expand `node` yields into the planner-expected column shape.
    #[must_use]
    pub fn from_graph_ctx_with_request(
        graph_ctx: &GraphExecutionContext,
        target_properties: HashMap<String, Vec<String>>,
        yield_items: Vec<(String, Option<String>)>,
        expected_schema: Option<SchemaRef>,
    ) -> Self {
        Self {
            storage: Arc::clone(graph_ctx.storage()),
            algo_registry: graph_ctx.algo_registry().cloned(),
            procedure_registry: graph_ctx.procedure_registry().cloned(),
            xervo_runtime: graph_ctx.xervo_runtime().cloned(),
            property_manager: Some(Arc::clone(graph_ctx.property_manager())),
            l0_context: graph_ctx.l0_context().clone(),
            counters: graph_ctx.counters().cloned(),
            memory_pool: graph_ctx.memory_pool().cloned(),
            deadline: Some(graph_ctx.deadline_clock()),
            cancellation_token: graph_ctx.cancellation_token_for_host(),
            target_properties,
            yield_items,
            expected_schema,
            // The query's stream, not one per host: hosts are built per
            // procedure invocation, and each restarting at 0 gave every
            // virtual node of a query the same id.
            transient_counter: graph_ctx.transient_ids(),
            writer: None,
            trigger_depth: 0,
            parent_executor: graph_ctx.parent_executor().cloned(),
            warnings: Arc::clone(graph_ctx.warnings()),
        }
    }

    /// Construct a host from raw components (used by the simple
    /// executor, which holds these directly rather than via a
    /// `GraphExecutionContext`).
    #[must_use]
    pub fn from_components(
        storage: Arc<StorageManager>,
        algo_registry: Option<Arc<AlgorithmRegistry>>,
        procedure_registry: Option<Arc<ProcedureRegistry>>,
    ) -> Self {
        Self {
            storage,
            algo_registry,
            procedure_registry,
            xervo_runtime: None,
            property_manager: None,
            l0_context: L0Context::empty(),
            deadline: None,
            counters: None,
            memory_pool: None,
            cancellation_token: None,
            target_properties: HashMap::new(),
            yield_items: Vec::new(),
            expected_schema: None,
            transient_counter: Arc::new(AtomicU64::new(0)),
            writer: None,
            trigger_depth: 0,
            parent_executor: None,
            warnings: SharedWarnings::default(),
        }
    }

    /// The host of a procedure `executor` calls itself, without a
    /// [`GraphExecutionContext`]: the counterpart of [`Self::from_graph_ctx`].
    ///
    /// `ctx` is what the calling statement reads through. The host has all of
    /// the statement's state: its storage view (version-pinned in a
    /// transaction), L0 view, configuration, functions, writer, counters,
    /// memory pool, deadline and cancellation token.
    ///
    /// # Errors
    ///
    /// An error building the statement's memory pool.
    pub(crate) fn from_executor(
        executor: &crate::query::executor::Executor,
        ctx: Option<&QueryContext>,
    ) -> anyhow::Result<Self> {
        let (deadline, cancellation_token) = executor.procedure_budget(ctx);
        Ok(Self {
            storage: executor.effective_storage(),
            algo_registry: Some(Arc::clone(&executor.algo_registry)),
            procedure_registry: executor.procedure_registry.clone(),
            xervo_runtime: executor.xervo_runtime.clone(),
            property_manager: Some(executor.live_property_manager()),
            l0_context: ctx.map_or_else(L0Context::empty, L0Context::from_query_context),
            deadline: Some(deadline),
            counters: Some(Arc::clone(&executor.counters)),
            memory_pool: Some(Arc::clone(&executor.query_runtime()?.memory_pool)),
            cancellation_token,
            target_properties: HashMap::new(),
            yield_items: Vec::new(),
            expected_schema: None,
            transient_counter: Arc::new(AtomicU64::new(0)),
            writer: executor.writer.clone(),
            trigger_depth: 0,
            parent_executor: Some(Arc::new(executor.child())),
            warnings: Arc::clone(&executor.warnings),
        })
    }

    /// Construct a write-enabled host from the transaction commit path
    /// (WS-A), so a declared trigger's after-commit Cypher action can run
    /// against the same storage / property-manager / L0 snapshot the
    /// commit just produced.
    ///
    /// `l0_context` should carry `current_l0 =
    /// writer.l0_manager.get_current()` (the just-committed main L0),
    /// the pending-flush L0s, and — for read-your-writes fidelity — the
    /// committing transaction's private `tx_l0` as `transaction_l0`.
    /// Attach the writer via [`Self::with_writer`] to enable write-mode
    /// action bodies. `trigger_depth` is the re-entrancy depth this host
    /// runs at (see [`Self::MAX_TRIGGER_DEPTH`]); the commit path passes
    /// the depth carried by the host that produced this commit, or `0`
    /// for a top-level commit.
    #[must_use]
    pub fn from_commit_parts(
        storage: Arc<StorageManager>,
        property_manager: Arc<PropertyManager>,
        procedure_registry: Option<Arc<ProcedureRegistry>>,
        xervo_runtime: Option<Arc<ModelRuntime>>,
        l0_context: L0Context,
        trigger_depth: u32,
    ) -> Self {
        Self {
            storage,
            algo_registry: None,
            procedure_registry,
            xervo_runtime,
            property_manager: Some(property_manager),
            l0_context,
            deadline: None,
            counters: None,
            memory_pool: None,
            cancellation_token: None,
            target_properties: HashMap::new(),
            yield_items: Vec::new(),
            expected_schema: None,
            transient_counter: Arc::new(AtomicU64::new(0)),
            writer: None,
            trigger_depth,
            parent_executor: None,
            warnings: SharedWarnings::default(),
        }
    }

    /// Re-entrancy depth this host runs its action body at (WS-A R1).
    /// `0` for a normal query / procedure host; `>= 1` inside a declared
    /// trigger's action.
    #[must_use]
    pub fn trigger_depth(&self) -> u32 {
        self.trigger_depth
    }

    /// Derive inner queries' executors from `parent`; see
    /// [`Self::execute_inner_query`].
    ///
    /// A host built from a graph context takes the statement's executor from
    /// it. A host built from components (the commit path's trigger host)
    /// should be given the database's executor template here, or its inner
    /// queries run without the database's configuration.
    #[must_use]
    pub fn with_parent_executor(mut self, parent: Arc<crate::query::executor::Executor>) -> Self {
        self.parent_executor = Some(parent);
        self
    }

    /// Attach the outer transaction's writer handle to this host.
    ///
    /// Required for `Write`/`Schema`/`Dbms`-mode invocations of
    /// [`Self::execute_inner_query`]. Call sites that construct a host
    /// inside a write transaction should thread the writer through; the
    /// inner-query path otherwise has no path to mutate the graph.
    #[must_use]
    pub fn with_writer(mut self, writer: Arc<Writer>) -> Self {
        self.writer = Some(writer);
        self
    }

    /// Allocate a fresh transient id, unique within this host's
    /// lifetime. Wraps the bottom 63 bits and OR-s in the ephemeral
    /// bit before returning. Use `Vid::ephemeral` / `Eid::ephemeral`
    /// when you want the typed `Vid` / `Eid` form.
    ///
    /// Always available — no capability is required. Per proposal
    /// §4.13.1, IDs are stable only within a single query execution.
    #[must_use]
    pub fn allocate_transient_id(&self) -> u64 {
        // Bottom 63 bits only (mask in case of wraparound on a long
        // run); the high bit is OR'd by `Vid::ephemeral` / `Eid::ephemeral`.
        self.transient_counter.fetch_add(1, Ordering::Relaxed) & !(1u64 << 63)
    }

    /// Storage manager — schema, datasets, vector / fts search.
    #[must_use]
    pub fn storage(&self) -> &Arc<StorageManager> {
        &self.storage
    }

    /// Algorithm registry, if the host wired one in.
    #[must_use]
    pub fn algo_registry(&self) -> Option<&Arc<AlgorithmRegistry>> {
        self.algo_registry.as_ref()
    }

    /// Procedure registry, if the host wired one in.
    #[must_use]
    pub fn procedure_registry(&self) -> Option<&Arc<ProcedureRegistry>> {
        self.procedure_registry.as_ref()
    }

    /// Uni-Xervo runtime for query-time auto-embedding, if wired.
    #[must_use]
    pub fn xervo_runtime(&self) -> Option<&Arc<ModelRuntime>> {
        self.xervo_runtime.as_ref()
    }

    /// Property manager for lazy property loading, if the host wired
    /// one in. Returns `None` on the simple-executor path
    /// (`from_components` does not have access to it).
    #[must_use]
    pub fn property_manager(&self) -> Option<&Arc<PropertyManager>> {
        self.property_manager.as_ref()
    }

    /// Per-request projection map (output variable name → requested
    /// property names). Empty unless the host was constructed via
    /// [`Self::from_graph_ctx_with_request`] with non-empty data.
    #[must_use]
    pub fn target_properties(&self) -> &HashMap<String, Vec<String>> {
        &self.target_properties
    }

    /// Per-request YIELD list as `(yield_name, alias)` pairs.
    #[must_use]
    pub fn yield_items(&self) -> &[(String, Option<String>)] {
        &self.yield_items
    }

    /// Planner-expected output schema. Used by search procedures to
    /// emit columns matching the schema the surrounding query plan
    /// expects, avoiding a name-mismatch reprojection step in the
    /// dispatcher.
    #[must_use]
    pub fn expected_schema(&self) -> Option<&SchemaRef> {
        self.expected_schema.as_ref()
    }

    /// L0 visibility context (current / pending / transaction buffers).
    #[must_use]
    pub fn l0_context(&self) -> &L0Context {
        &self.l0_context
    }

    /// Build a `QueryContext` for property-manager calls. Mirrors
    /// [`GraphExecutionContext::query_context`].
    #[must_use]
    pub fn query_context(&self) -> QueryContext {
        use parking_lot::RwLock;
        use uni_store::runtime::l0::L0Buffer;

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
        if let Some(token) = self.cancellation_token.clone() {
            ctx.set_cancellation_token(token);
        }
        if let Some(counters) = self.counters.clone() {
            ctx.set_counters(counters);
        }
        ctx.set_l1_visibility(self.storage.pinned_row_visibility());
        ctx
    }

    /// Run an inner Cypher query against the same storage / L0
    /// snapshot the outer procedure sees, returning the materialised
    /// row vector.
    ///
    /// Used by:
    ///
    /// - the V2 algorithm adapter (M5c.3) to materialise
    ///   `ProjectionInput::Cypher { node_query, edge_query, ... }`;
    /// - the meta-plugin persistence backend (M9 cutover) to issue
    ///   `MERGE (:_DeclaredPlugin {...})` through Cypher;
    /// - the synthetic-procedure plugin (M9 cutover) to evaluate the
    ///   stored body of a `CALL uni.plugin.declareProcedure(...)`.
    ///
    /// `mode` controls which Cypher operations are accepted:
    ///
    /// - [`ProcedureMode::Read`] constructs the inner executor without
    ///   a writer; mutation clauses (`CREATE`, `SET`, `MERGE`,
    ///   `DELETE`, `REMOVE`) fail with "Database is in read-only mode".
    /// - [`ProcedureMode::Write`] / [`ProcedureMode::Schema`] /
    ///   [`ProcedureMode::Dbms`] construct the inner executor with the
    ///   outer transaction's writer handle (set via
    ///   [`Self::with_writer`]). When the L0 context carries a
    ///   transaction buffer, mutations land in it, so they commit or
    ///   roll back with the outer transaction; without one (a
    ///   declared trigger's after-commit action) they are a statement of their
    ///   own, committed when it ends (`Writer::run_unattended_statement`).
    ///   If no writer was threaded through,
    ///   write-mode invocations error with `"inner write requires a
    ///   writer-enabled procedure host"`.
    ///
    /// L0 visibility mirrors the outer query's snapshot
    /// (`l0_context.current_l0` / `transaction_l0` /
    /// `pending_flush_l0s`) so recently-written rows are visible. The
    /// `PropertyManager` is reused from the outer host when present;
    /// otherwise a fresh per-call one is constructed.
    ///
    /// `params` are bound into the inner executor by name, exactly as
    /// `session.query(cypher, params)` would for a top-level Cypher
    /// query.
    ///
    /// The statement may do no more than `mode` covers
    /// ([`crate::authz::check_body_within_mode`]): the call that led here was
    /// authorized under that mode. The writer alone did not bound it, since
    /// DDL, `COPY … TO` and `VACUUM` need none.
    ///
    /// # Errors
    ///
    /// Returns any parse / plan / execution error from the inner
    /// query, and [`uni_common::UniError::ReadOnly`] or `InvalidArgument` for
    /// a statement `mode` does not cover. Write-mode
    /// invocations without a writer attached return a clear error
    /// rather than silently downgrading to read-only.
    pub async fn execute_inner_query(
        &self,
        cypher: &str,
        params: &uni_common::Params,
        mode: ProcedureMode,
    ) -> anyhow::Result<Vec<HashMap<String, uni_common::Value>>> {
        // The text of the outer statement says nothing of how deep this one is.
        let stack = deep_stack::bytes_for_statement(cypher);
        OnStack::new(self.run_inner_query(cypher, params, mode), stack).await
    }

    /// [`Self::execute_inner_query`], on the stack it is polled with.
    async fn run_inner_query(
        &self,
        cypher: &str,
        params: &uni_common::Params,
        mode: ProcedureMode,
    ) -> anyhow::Result<Vec<HashMap<String, uni_common::Value>>> {
        use uni_store::runtime::property_manager::PropertyManager as PM;

        let ast = uni_cypher::parse(cypher)?;
        let judge = self.judge();
        crate::authz::check_body_within_mode(&ast, mode, &|name| judge.procedure_mode(name))?;

        let needs_writer = !matches!(mode, ProcedureMode::Read);
        let writer = if needs_writer {
            Some(Arc::clone(self.writer.as_ref().ok_or_else(|| {
                anyhow::anyhow!(
                    "inner write requires a writer-enabled procedure host \
                     (mode = {mode:?}); call QueryProcedureHost::with_writer \
                     at construction time"
                )
            })?))
        } else {
            None
        };
        let mut executor = self.inner_executor(writer);
        let schema_manager_arc = self.storage.schema_manager_arc();
        // The statement's environment over the current schema, with the inner
        // query's own parameters bound: its `LIMIT $k` folds as a top-level
        // query's does.
        let env = executor
            .planner_env()
            .with_schema(self.storage.schema_manager().schema())
            .with_params(crate::query::planner::ParamBinding::bound(params.clone()));
        let plan = env.finish(env.planner().plan_statement(ast)?);
        executor.set_planner_env(Arc::new(env));

        let prop_manager = if let Some(pm) = &self.property_manager {
            Arc::clone(pm)
        } else {
            Arc::new(PM::new(Arc::clone(&self.storage), schema_manager_arc, 100))
        };

        let rows = match &executor.writer {
            // Outside a transaction it is a statement of its own.
            Some(writer) if self.l0_context.transaction_l0.is_none() && plan.may_write() => {
                let writer = Arc::clone(writer);
                writer
                    .run_unattended_statement(|l0| async {
                        executor.set_transaction_l0(l0);
                        executor.execute(plan, &prop_manager, params).await
                    })
                    .await?
            }
            _ => executor.execute(plan, &prop_manager, params).await?,
        };
        Ok(rows.into_iter().map(columns_as_written).collect())
    }

    /// The executor of a query this host's procedure or trigger runs, which
    /// may write through `writer`.
    ///
    /// The only handover from a host to its inner queries. Every field is
    /// named, so one added later does not compile until it is decided here
    /// whether an inner query has it.
    fn inner_executor(&self, writer: Option<Arc<Writer>>) -> crate::query::executor::Executor {
        use uni_store::runtime::l0_manager::L0Manager;

        use crate::query::executor::Executor;
        use crate::query::executor::core::StatementMemory;

        let Self {
            storage,
            algo_registry,
            procedure_registry,
            xervo_runtime,
            // Handed to the execution itself.
            property_manager: _,
            l0_context,
            deadline,
            counters,
            memory_pool,
            cancellation_token,
            // What the call asked of the procedure, not of its queries.
            target_properties: _,
            yield_items: _,
            expected_schema: _,
            transient_counter: _,
            // Only what the caller let through.
            writer: _,
            // Travels with the commit the query leads to, if any.
            trigger_depth: _,
            parent_executor,
            // Those of the statement, not of one it runs in turn.
            warnings: _,
        } = self;
        // A child of the statement's executor has the database's configuration
        // (`strict_schema`, the file sandbox, every limit), its custom functions
        // and its planning environment.
        let mut executor = match parent_executor {
            Some(parent) => parent.child(),
            None => Executor::root(Arc::clone(storage)),
        };
        // The host's view decides what the inner query reads and may write:
        // the storage the outer plan reads, this host's writer (none for a
        // read-only procedure), and below, the outer query's L0 view.
        executor.storage = Arc::clone(storage);
        executor.writer = writer;
        executor.transaction_l0_override = None;
        executor.read_snapshot = None;

        if let Some(registry) = algo_registry {
            executor.algo_registry = Arc::clone(registry);
        }
        // A nested declared CALL must resolve against the caller's registry,
        // not the new executor's built-in-only default.
        if let Some(registry) = procedure_registry {
            executor.set_procedure_registry(Arc::clone(registry));
        }
        // Model-backed procedures in the inner query (`uni.nlp.*`, query-text
        // embedding in `uni.vector.query`) resolve through the caller's
        // runtime. Without it a trigger action or declared procedure body saw
        // "Uni-Xervo runtime not configured" on a database that has one.
        if let Some(runtime) = xervo_runtime {
            executor.set_xervo_runtime(Some(Arc::clone(runtime)));
        }
        // These are parts of one statement, including nested/per-row calls.
        // Share the atomics rather than merging snapshots after execution.
        if let Some(counters) = counters {
            executor.set_counters(Arc::clone(counters));
        }
        // The inner query runs inside the outer one's poll, so the outer
        // `tokio::time::timeout` and cancellation race cannot interrupt it
        // between two of its waits.
        // Only its own checks can, and they must spend the caller's budget.
        if let Some(clock) = deadline {
            executor.inherit_deadline(clock.clone());
        }
        if let Some(token) = cancellation_token {
            executor.set_cancellation_token(token.clone());
        }
        // The inner query is part of the outer statement, so it spends the
        // outer statement's memory budget. It used to build a pool of its own
        // from `UniConfig::default()` -- 1 GiB whatever the statement's
        // `max_memory` -- once per call, so a procedure called per row held a
        // second budget beside the outer plan's reservations.
        if let Some(pool) = memory_pool {
            executor.set_statement_memory(StatementMemory::with_pool(Arc::clone(pool)));
        }

        // Inside a transaction the inner query is part of it: its writes go to
        // the transaction's private L0 (discarded by rollback, published only
        // by commit, conflict-checked like the transaction's own writes) and
        // its reads see that buffer. Without this a WRITE procedure mutated
        // the shared main L0 directly, bypassing the transaction.
        if let Some(tx_l0) = &l0_context.transaction_l0 {
            executor.set_transaction_l0(Arc::clone(tx_l0));
        }
        // Read the outer query's L0 view, not the live tier. The transaction
        // buffer is not added here: it is already read as the transaction L0.
        // A writer-less executor reads `l0_manager`; one with a writer reads
        // its writer's live L0 unless a read snapshot is set, so it gets the
        // same view as one. Without that a WRITE procedure's body inside a
        // transaction saw rows other sessions committed after it began.
        if let Some(current) = l0_context.current_l0.as_ref() {
            let pending = l0_context.pending_flush_l0s.clone();
            let view = Arc::new(L0Manager::from_snapshot(current.clone(), pending));
            executor.set_read_snapshot(Some(view.pin_snapshot()));
            executor.l0_manager = Some(view);
        }
        executor
    }

    /// The policies, procedure declarations and principal the running
    /// statement acts under.
    ///
    /// Judges for them, over the catalog of the storage this host reads.
    #[must_use]
    pub fn judge(&self) -> crate::authz::Judge {
        judge_for(self.procedure_registry.as_ref(), &self.storage)
    }

    /// Run read-only Cypher the caller passed as an argument, such as a
    /// projection's `nodeQuery`.
    ///
    /// Unlike a declared body, whose author was authorized when it was
    /// declared, this text is the caller's own: it is authorized as a
    /// statement of the caller's before it runs, so an argument reads nothing
    /// the caller could not read directly.
    ///
    /// # Errors
    ///
    /// [`uni_common::UniError::AuthorizationDenied`] when a policy refuses it,
    /// and as [`Self::execute_inner_query`] in `Read` mode.
    pub async fn execute_caller_query(
        &self,
        cypher: &str,
        params: &uni_common::Params,
    ) -> anyhow::Result<Vec<HashMap<String, uni_common::Value>>> {
        let judge = self.judge();
        if judge.is_active() {
            deep_stack::run(deep_stack::bytes_for_statement(cypher), || {
                judge.statement(cypher, &uni_cypher::parse(cypher)?)?;
                anyhow::Ok(())
            })?;
        }
        self.execute_inner_query(cypher, params, ProcedureMode::Read)
            .await
    }

    /// The stored projection `name`, for the procedure `user` to use, once the
    /// caller may read what it was built from.
    ///
    /// The call was judged by the projection of that name when it began; this
    /// judges the one taken, which may have replaced it.
    ///
    /// # Errors
    ///
    /// [`uni_common::UniError::AuthorizationDenied`] when a policy refuses it.
    pub(crate) fn stored_projection(
        &self,
        user: &str,
        name: &str,
    ) -> Result<Option<crate::projection_store::ProjectionEntry>, uni_common::UniError> {
        let entry = crate::projection_store::for_storage(&self.storage).get(name);
        if let Some(entry) = &entry {
            let mut fields = entry.built_from.clone();
            fields.add_operation("call");
            self.judge().request(
                crate::authz::AuthzVerb::Read,
                &format!("CALL {user}"),
                &fields,
            )?;
        }
        Ok(entry)
    }

    /// Records a warning of the surrounding statement, once.
    pub(crate) fn push_warning(&self, warning: crate::types::QueryWarning) {
        crate::query::df_graph::push_warning(&self.warnings, warning);
    }

    /// Check whether the query has timed out or been cancelled.
    ///
    /// # Errors
    ///
    /// Returns an error if the deadline has passed or the cancellation
    /// token has been triggered.
    pub fn check_timeout(&self) -> anyhow::Result<()> {
        crate::query::df_graph::common::check_deadline(
            self.cancellation_token.as_ref(),
            self.effective_deadline(),
        )
    }

    /// The deadline as of now, with all idle credit granted so far.
    fn effective_deadline(&self) -> Option<Instant> {
        self.deadline.as_ref().and_then(DeadlineClock::effective)
    }
}

/// The judge of the running statement: the registries and principal in scope,
/// with `registry`'s as the instance fallback, over `storage`'s catalog.
pub(crate) fn judge_for(
    registry: Option<&Arc<ProcedureRegistry>>,
    storage: &Arc<StorageManager>,
) -> crate::authz::Judge {
    crate::authz::Judge::new(
        crate::PluginContext::current_or(registry.and_then(|r| r.plugin_registry())),
        Some(storage.schema_manager().schema()),
    )
}

/// Judges a procedure call as it runs ([`crate::authz::Judge::call`]), before
/// the procedure is invoked. Every engine that dispatches a `CALL` calls this
/// first.
///
/// # Errors
///
/// [`uni_common::UniError::AuthorizationDenied`] when a policy refuses it.
pub(crate) fn judge_call(
    registry: Option<&Arc<ProcedureRegistry>>,
    storage: &Arc<StorageManager>,
    name: &str,
    judged: &crate::authz::CallJudged,
    values: &[uni_common::Value],
) -> Result<(), uni_common::UniError> {
    judge_for(registry, storage).call(name, judged, values, &|projection| {
        crate::projection_store::for_storage(storage)
            .get(projection)
            .map(|entry| entry.built_from)
    })
}

impl ProcedureHost for QueryProcedureHost {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use uni_common::core::schema::SchemaManager;
    use uni_store::runtime::l0::L0Buffer;

    use super::*;

    /// A context whose deadline has already passed.
    async fn expired_graph_ctx(dir: &std::path::Path) -> GraphExecutionContext {
        let schema_manager = Arc::new(SchemaManager::load(dir.join("schema.json")).await.unwrap());
        let storage = Arc::new(
            StorageManager::new(
                dir.join("storage").to_str().unwrap(),
                Arc::clone(&schema_manager),
            )
            .await
            .unwrap(),
        );
        let property_manager = Arc::new(PropertyManager::new(
            Arc::clone(&storage),
            schema_manager,
            uni_store::runtime::property_manager::PRIVATE_CACHE_BYTES,
        ));
        let l0 = Arc::new(parking_lot::RwLock::new(L0Buffer::new(0, None)));
        let past = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("the clock is more than a second past its origin");
        let env = Arc::new(crate::query::planner::PlannerEnv::detached(
            storage.schema_manager().schema(),
        ));
        GraphExecutionContext::new(storage, l0, property_manager, env).with_deadline(past)
    }

    /// Idle credit granted after the host was built still reaches its checks.
    ///
    /// A procedure host built inside a cursor's plan outlives the moment it
    /// was built; holding a copied `Instant` would charge the consumer's idle
    /// time to the query, as `DeadlineGuardExec` once did.
    #[tokio::test]
    async fn a_host_sees_idle_credit_granted_after_it_was_built() {
        let dir = tempfile::tempdir().unwrap();
        let graph_ctx = expired_graph_ctx(dir.path()).await;
        let host = QueryProcedureHost::from_graph_ctx(&graph_ctx);
        assert!(
            host.check_timeout().is_err(),
            "the deadline has passed and nothing has been credited"
        );

        graph_ctx.credit_idle_time(Duration::from_secs(3600));

        assert!(host.check_timeout().is_ok());
        let store_deadline = host.query_context().deadline.expect("a deadline is set");
        assert!(store_deadline > Instant::now());
    }

    /// The store context a procedure passes to a search carries the query's
    /// token, so the L0 merges stop on cancellation, not only on the deadline.
    #[tokio::test]
    async fn a_hosts_store_context_carries_the_cancellation_token() {
        let dir = tempfile::tempdir().unwrap();
        let token = CancellationToken::new();
        let graph_ctx = expired_graph_ctx(dir.path())
            .await
            .with_cancellation_token(token.clone());
        let host = QueryProcedureHost::from_graph_ctx(&graph_ctx);
        token.cancel();
        let err = host
            .query_context()
            .check_timeout()
            .expect_err("the query was cancelled");
        assert!(err.to_string().contains("cancelled"), "{err}");
    }
}
