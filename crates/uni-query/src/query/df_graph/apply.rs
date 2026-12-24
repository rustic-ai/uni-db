// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Apply (correlated subquery) execution plan for DataFusion.
//!
//! Implements `CALL { ... }` subqueries and in-query procedure calls by
//! executing the subquery once per input row and cross-joining the results.
//!
//! # Semantics
//!
//! For each row from the input plan:
//! 1. Bind the subquery to the row: a `CALL { }` body's node and relationship
//!    imports read the row's own columns (`LogicalPlan::OuterRow`); a
//!    procedure reads its arguments from the row's values
//! 2. Re-plan and execute the subquery for that row
//! 3. Cross-join: merge each subquery result row with the input row
//!
//! A predicate over the input alone is not this operator's: the planner puts it
//! below, where it filters with full Cypher semantics.
//!
//! An input with no rows yields no rows; the subquery does not run.

use crate::query::df_graph::common::{
    CHUNK_BYTES, arrow_err, collect_input_partitions, compute_plan_properties, execute_subplan,
    execute_subplan_with_outer_row, execute_subplan_with_properties, extract_row_params,
    operator_reservation, slice_bytes,
};
use crate::query::df_graph::mutation_common::WriteMark;
use crate::query::df_graph::{GraphExecutionContext, MutationContext};
use crate::query::planner::{LogicalPlan, UnreadColumns};
use arrow_array::builder::{
    BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringBuilder, UInt64Builder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::SessionContext;
use futures::Stream;
use parking_lot::RwLock;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use uni_common::core::schema::Schema as UniSchema;
use uni_common::cypher_value_codec::handle::HandleScope;
use uni_common::{Edge, Node, Value};
use uni_plugin::metered::OperatorMeter;
use uni_store::storage::manager::StorageManager;

/// Apply (correlated subquery) execution plan.
///
/// The input is pre-planned as a physical plan (executed directly).
/// The subquery is stored as a **logical** plan and re-planned per row at runtime
/// with correlated parameters injected.
/// Handles both `SubqueryCall` and `Apply`.
pub struct GraphApplyExec {
    /// Physical plan for the driving input (e.g., MATCH scan).
    /// Pre-planned at construction time to preserve property context.
    input_exec: Arc<dyn ExecutionPlan>,

    /// Logical plan for the correlated subquery (re-planned per row).
    subquery_plan: LogicalPlan,

    /// Graph execution context shared with sub-planners.
    graph_ctx: Arc<GraphExecutionContext>,

    /// DataFusion session context.
    session_ctx: Arc<RwLock<SessionContext>>,

    /// Storage manager for creating sub-planners.
    storage: Arc<StorageManager>,

    /// Schema for label/edge type lookups.
    schema_info: Arc<UniSchema>,

    /// Query parameters.
    params: uni_common::Params,

    /// Output schema (merged: surviving input columns + subquery columns).
    /// Subquery fields override input fields of the same name.
    output_schema: SchemaRef,

    /// Indices into `input_exec.schema()` for input columns that survive the
    /// schema merge (i.e., their name is NOT also in the subquery's output).
    /// Pre-computed at construction so the per-row hot path avoids re-deriving
    /// the filter. The leading `kept_input_indices.len()` columns of
    /// `output_schema` correspond 1:1 to these input indices.
    kept_input_indices: Arc<[usize]>,

    /// Parallel to `kept_input_indices`: when `Some((var, prop))`, the kept
    /// input column `var.prop` must be refreshed from `sub_row[var]`'s Map
    /// instead of sliced from the input batch. This carries SET-mutated
    /// dotted columns from the subquery's post-SET Map across the Apply
    /// boundary so the outer plan's `RETURN v.prop` sees the updated value.
    kept_input_overrides: Arc<[Option<(String, String)>]>,

    /// Cached plan properties.
    properties: Arc<PlanProperties>,

    /// Outer mutation context, threaded into the per-row sub-planner so that
    /// `CALL { ... SET/CREATE/MERGE/DELETE ... }` writes route through the
    /// same transaction's L0 buffer. `None` for read-only outer plans.
    mutation_ctx: Option<Arc<MutationContext>>,

    /// Execution metrics.
    metrics: ExecutionPlanMetricsSet,

    /// Property requirements the outer plan places on the variables a
    /// node-yielding procedure sub-plan binds. `Some` exactly when the
    /// subquery is such a call; see [`GraphApplyExec::with_subplan_properties`].
    subplan_properties: Option<Arc<HashMap<String, std::collections::HashSet<String>>>>,
}

impl fmt::Debug for GraphApplyExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphApplyExec").finish_non_exhaustive()
    }
}

impl GraphApplyExec {
    /// Create a new Apply execution plan.
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        input_exec: Arc<dyn ExecutionPlan>,
        subquery_plan: LogicalPlan,
        graph_ctx: Arc<GraphExecutionContext>,
        session_ctx: Arc<RwLock<SessionContext>>,
        storage: Arc<StorageManager>,
        schema_info: Arc<UniSchema>,
        params: uni_common::Params,
        output_schema: SchemaRef,
        kept_input_indices: Vec<usize>,
        kept_input_overrides: Vec<Option<(String, String)>>,
        mutation_ctx: Option<Arc<MutationContext>>,
    ) -> Self {
        let properties = compute_plan_properties(output_schema.clone());

        Self {
            input_exec,
            subquery_plan,
            graph_ctx,
            session_ctx,
            storage,
            schema_info,
            params,
            output_schema,
            kept_input_indices: kept_input_indices.into(),
            kept_input_overrides: kept_input_overrides.into(),
            properties,
            mutation_ctx,
            metrics: ExecutionPlanMetricsSet::new(),
            subplan_properties: None,
        }
    }

    /// This operator without the input columns `unread` covers in its output.
    ///
    /// The sub-plan still sees them: they leave after it has run. `None` when
    /// that leaves no column to count the rows by.
    pub(crate) fn without_columns(&self, unread: &UnreadColumns) -> Option<Self> {
        let inputs = self.kept_input_indices.len();
        let kept: Vec<usize> = (0..self.output_schema.fields().len())
            .filter(|&i| i >= inputs || !unread.covers(self.output_schema.field(i).name()))
            .collect();
        if kept.is_empty() {
            return None;
        }
        let from_input: Vec<usize> = kept.iter().copied().filter(|&i| i < inputs).collect();
        let schema = Arc::new(self.output_schema.project(&kept).ok()?);
        let mut narrowed = Self::new(
            Arc::clone(&self.input_exec),
            self.subquery_plan.clone(),
            Arc::clone(&self.graph_ctx),
            Arc::clone(&self.session_ctx),
            Arc::clone(&self.storage),
            Arc::clone(&self.schema_info),
            self.params.clone(),
            schema,
            from_input
                .iter()
                .map(|&i| self.kept_input_indices[i])
                .collect(),
            from_input
                .iter()
                .map(|&i| self.kept_input_overrides[i].clone())
                .collect(),
            self.mutation_ctx.clone(),
        );
        narrowed
            .subplan_properties
            .clone_from(&self.subplan_properties);
        Some(narrowed)
    }

    /// Plan each row's procedure sub-plan with `properties` — the properties
    /// the clauses after the `CALL` read from the node it yields. The output
    /// schema was typed from the same set, so every row carries the columns
    /// the schema names.
    #[must_use]
    pub fn with_subplan_properties(
        mut self,
        properties: HashMap<String, std::collections::HashSet<String>>,
    ) -> Self {
        self.subplan_properties = Some(Arc::new(properties));
        self
    }
}

impl DisplayAs for GraphApplyExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GraphApplyExec")
    }
}

impl ExecutionPlan for GraphApplyExec {
    fn name(&self) -> &str {
        "GraphApplyExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        // The input is pre-planned and executed as is, so it is a physical
        // child: PROFILE reports its rows and time under it, and this
        // operator's own time excludes them. The per-row sub-plans are
        // re-planned at execution time and are not children; their work is
        // this operator's own.
        vec![&self.input_exec]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let [input_exec] = <[_; 1]>::try_from(children).map_err(|c| {
            datafusion::error::DataFusionError::Plan(format!(
                "GraphApplyExec expects exactly 1 child, got {}",
                c.len()
            ))
        })?;
        let mut new = Self::new(
            input_exec,
            self.subquery_plan.clone(),
            self.graph_ctx.clone(),
            self.session_ctx.clone(),
            self.storage.clone(),
            self.schema_info.clone(),
            self.params.clone(),
            self.output_schema.clone(),
            self.kept_input_indices.to_vec(),
            self.kept_input_overrides.to_vec(),
            self.mutation_ctx.clone(),
        );
        new.subplan_properties = self.subplan_properties.clone();
        Ok(Arc::new(new))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);
        let input_meter = meter.clone();

        let input_exec = self.input_exec.clone();
        let subquery_plan = self.subquery_plan.clone();
        let graph_ctx = self.graph_ctx.clone();
        let session_ctx = self.session_ctx.clone();
        let storage = self.storage.clone();
        let schema_info = self.schema_info.clone();
        let params = self.params.clone();
        let output_schema = self.output_schema.clone();
        let kept_input_indices = self.kept_input_indices.clone();
        let kept_input_overrides = self.kept_input_overrides.clone();
        let mutation_ctx = self.mutation_ctx.clone();
        let subplan_properties = self.subplan_properties.clone();

        let fut = async move {
            run_apply(
                input_exec,
                &subquery_plan,
                &graph_ctx,
                &session_ctx,
                &storage,
                &schema_info,
                &params,
                &output_schema,
                &kept_input_indices,
                &kept_input_overrides,
                mutation_ctx.as_ref(),
                subplan_properties.as_deref(),
                &input_meter,
            )
            .await
        };

        Ok(meter.output(Box::pin(ApplyStream {
            state: ApplyStreamState::Running(Box::pin(fut)),
            schema: self.output_schema.clone(),
        })))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

// ---------------------------------------------------------------------------
// Core apply logic
// ---------------------------------------------------------------------------

/// Convert record batches into row-oriented `HashMap<String, Value>` representation.
fn batches_to_row_maps(batches: &[RecordBatch]) -> DFResult<Vec<HashMap<String, Value>>> {
    batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row_idx| extract_row_params(batch, row_idx))
        })
        .collect::<DFResult<Vec<_>>>()
}

/// Trait to abstract over typed append for primitive Arrow builders.
///
/// This avoids repeating the same get-value/convert/append-or-null pattern
/// for each numeric/boolean type in `value_to_single_row_array`.
trait PrimitiveAppend<T> {
    fn append_typed_value(&mut self, val: T);
    fn append_typed_null(&mut self);
    fn finish_to_array(self) -> ArrayRef;
}

macro_rules! impl_primitive_append {
    ($builder:ty, $native:ty, $array:ty) => {
        impl PrimitiveAppend<$native> for $builder {
            fn append_typed_value(&mut self, val: $native) {
                self.append_value(val);
            }
            fn append_typed_null(&mut self) {
                self.append_null();
            }
            fn finish_to_array(mut self) -> ArrayRef {
                Arc::new(self.finish()) as ArrayRef
            }
        }
    };
}

impl_primitive_append!(UInt64Builder, u64, arrow_array::UInt64Array);
impl_primitive_append!(Int64Builder, i64, arrow_array::Int64Array);
impl_primitive_append!(Int32Builder, i32, arrow_array::Int32Array);
impl_primitive_append!(Float64Builder, f64, arrow_array::Float64Array);
impl_primitive_append!(BooleanBuilder, bool, arrow_array::BooleanArray);

/// Slice a single row, projecting only the input columns whose name survives
/// the Apply schema merge (i.e., not overridden by a subquery RETURN column).
fn slice_kept_row(batch: &RecordBatch, row_idx: usize, kept: &[usize]) -> Vec<ArrayRef> {
    kept.iter()
        .map(|&i| batch.column(i).slice(row_idx, 1))
        .collect()
}

/// Whether a subquery plan is a procedure call (`CALL p(…) YIELD …`), possibly
/// under row-preserving wrappers, rather than a `CALL { … }` body.
///
/// A shape predicate, not a search: a `CALL { … }` body that calls a procedure
/// somewhere inside is still a subquery body. Every variant is classified, so
/// a new one must decide whether it is such a wrapper.
#[deny(clippy::wildcard_enum_match_arm)]
fn is_procedure_call(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::ProcedureCall { .. } => true,
        // Wrappers a `YIELD … WHERE … RETURN …` tail or a fork-fusion marker
        // put over the call.
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input }
        | LogicalPlan::FusedIndexScanWrapped { inner: input, .. } => is_procedure_call(input),
        // Intentional stops: any other node makes this a subquery body.
        LogicalPlan::Union { .. }
        | LogicalPlan::Scan { .. }
        | LogicalPlan::FusedIndexScan { .. }
        | LogicalPlan::MultiplicityInsensitive { .. }
        | LogicalPlan::DropColumns { .. }
        | LogicalPlan::ExtIdLookup { .. }
        | LogicalPlan::ScanAll { .. }
        | LogicalPlan::ScanMainByLabels { .. }
        | LogicalPlan::Empty
        | LogicalPlan::OuterRow { .. }
        | LogicalPlan::Unwind { .. }
        | LogicalPlan::Traverse { .. }
        | LogicalPlan::TraverseMainByType { .. }
        | LogicalPlan::Create { .. }
        | LogicalPlan::CreateBatch { .. }
        | LogicalPlan::Merge { .. }
        | LogicalPlan::Set { .. }
        | LogicalPlan::Remove { .. }
        | LogicalPlan::Delete { .. }
        | LogicalPlan::Foreach { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Window { .. }
        | LogicalPlan::CrossJoin { .. }
        | LogicalPlan::Apply { .. }
        | LogicalPlan::RecursiveCTE { .. }
        | LogicalPlan::SubqueryCall { .. }
        | LogicalPlan::SubqueryJoin { .. }
        | LogicalPlan::VectorKnn { .. }
        | LogicalPlan::ShortestPath { .. }
        | LogicalPlan::AllShortestPaths { .. }
        | LogicalPlan::QuantifiedPattern { .. }
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_)
        | LogicalPlan::BindZeroLengthPath { .. }
        | LogicalPlan::BindPath { .. }
        | LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. } => false,
    }
}

/// Build a canonical cache key for a row's correlation parameters.
///
/// A `BTreeMap` makes the key order-independent and gives real `Hash` + `Eq`
/// over `Value`. The previous implementation keyed the dedup cache by a bare
/// `u64` `DefaultHasher` digest of `format!("{val:?}")` with NO equality
/// re-check, so any hash collision (or two values whose Debug renders
/// identically) returned another row's subquery results. (review H7)
fn canonical_params_key(params: &HashMap<String, Value>) -> BTreeMap<&str, &Value> {
    params.iter().map(|(k, v)| (k.as_str(), v)).collect()
}

/// Run the apply operation: execute input, correlate subquery, merge results.
///
/// Uses Arrow-native row slicing for input columns to preserve complex types
/// (Struct, List, etc.), and only converts to Value for parameter injection.
#[expect(clippy::too_many_arguments)]
async fn run_apply(
    input_exec: Arc<dyn ExecutionPlan>,
    subquery_plan: &LogicalPlan,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    params: &uni_common::Params,
    output_schema: &SchemaRef,
    kept_input_indices: &[usize],
    kept_input_overrides: &[Option<(String, String)>],
    mutation_ctx: Option<&Arc<MutationContext>>,
    subplan_properties: Option<&HashMap<String, std::collections::HashSet<String>>>,
    meter: &OperatorMeter,
) -> DFResult<AppliedRows> {
    let apply_start = std::time::Instant::now();
    let is_proc_call = is_procedure_call(subquery_plan);
    tracing::debug!("run_apply: is_procedure_call={}", is_proc_call);

    // 1. Execute pre-planned input physical plan directly
    let task_ctx = session_ctx.read().task_ctx();
    // #261. `run_apply` holds the whole input for the life of the call -- it
    // indexes into it per row while every sub-plan runs -- so the reservation
    // lives here rather than inside the collect.
    let mut reservation = operator_reservation("GraphApplyExec", 0, &task_ctx);
    let input_batches =
        collect_input_partitions(&input_exec, task_ctx, &mut reservation, meter).await?;

    // 2. Collect (batch_ref, row_idx) for every input row, along with its Value-based params for subquery injection.
    let mut entries: Vec<(&RecordBatch, usize, HashMap<String, Value>)> = Vec::new();
    for batch in &input_batches {
        for row_idx in 0..batch.num_rows() {
            let row_params = extract_row_params(batch, row_idx)?;
            entries.push((batch, row_idx, row_params));
        }
    }

    tracing::debug!("run_apply: entries count = {}", entries.len());

    // A procedure call is never served from the cache: whether it writes, or
    // answers differently on each call (`uni.create.uuid()`), is the
    // procedure's business, and a cache hit ran it once for two equal rows.
    let subquery_has_writes = subquery_plan.contains_writes() || is_proc_call;
    // A body that answers differently each time runs once per row, too. Two rows
    // that differ only in a column nothing reads look alike here
    // (`planner::required`), and shared one `rand()`.
    let answers_vary =
        subquery_has_writes || crate::query::planner::calls_unrepeatable_function(subquery_plan);
    let is_unit_subquery = output_schema.fields().len() == kept_input_indices.len();

    // 3. No input rows, no output rows. The body runs once per input row, so
    // over none it does not run at all, correlated or not: running it once
    // with no outer row emitted its rows as if the input had one (and a
    // correlated body failed with `Unresolved parameter`). A standalone
    // `CALL { … }` is not this case: its input is the one-row `Empty`.
    if entries.is_empty() {
        return Ok(AppliedRows::whole(RecordBatch::new_empty(
            output_schema.clone(),
        )));
    }

    // The body's node and relationship imports, bound to the input row's
    // own columns for them (`bind_outer_row`), so an imported `a` supports
    // inside the body every operation it supports outside it.
    let bound_subquery_plan =
        crate::query::planner::bind_outer_row(subquery_plan, &input_exec.schema());

    // 4. For each input row, execute subquery and collect output column arrays.
    //    Each output row is: surviving input columns (sliced via
    //    `kept_input_indices`) + subquery columns. Input columns whose name is
    //    overridden by a subquery RETURN are dropped here so the merged
    //    `output_schema` matches the data layout.
    let num_output_cols = output_schema.fields().len();
    // Accumulate per-column arrays for all output rows
    let mut column_arrays: Vec<Vec<ArrayRef>> = vec![Vec::new(); num_output_cols];

    let mut total_subplan_time = std::time::Duration::ZERO;
    let mut subplan_executions = 0;

    // Cache to deduplicate subplan executions for identical row parameters.
    // Keyed by the sorted params (real Hash + Eq) — not a bare u64 hash —
    // so a hash collision can never serve a different row's results. (review H7)
    let mut subplan_cache: HashMap<BTreeMap<&str, &Value>, Vec<HashMap<String, Value>>> =
        HashMap::new();
    // Rows emitted, counted apart from the column accumulators: an output
    // with no columns (a standalone unit `CALL { CREATE … }`) has none to
    // count them by.
    let mut output_rows: usize = 0;
    // Where output batches end: one is closed after `CHUNK_BYTES` of input
    // columns, which its rows repeat.
    let mut batch_ends: Vec<usize> = Vec::new();
    let mut repeated_bytes: usize = 0;
    let mut cache_hits = 0;

    // A writing body runs once per outer row, and each run must see the
    // writes of the runs before it: every outer row carries the entities its
    // input bound as the input read them, so before a row runs, each entity
    // it binds that an earlier run wrote is read back into it.
    let write_mark = mutation_ctx
        .filter(|_| subquery_has_writes)
        .map(|m| (WriteMark::take(&m.writer, m.tx_l0_override.as_ref()), m));

    for (index, (batch, row_idx, row_params)) in entries.iter().enumerate() {
        let refreshed = match &write_mark {
            Some((mark, m)) if index > 0 => {
                let slice = batch.slice(*row_idx, 1);
                let fresh = mark
                    .refresh_batch(&slice, &m.writer, &m.prop_manager, m.query_ctx.as_ref())
                    .await?;
                let params = extract_row_params(&fresh, 0)?;
                Some((fresh, params))
            }
            _ => None,
        };
        let (batch, row_idx, row_params) = match &refreshed {
            Some((fresh, params)) => (fresh, 0, params),
            None => (*batch, *row_idx, row_params),
        };
        // For procedure calls (CALL...YIELD), pass row_params as outer_values to avoid
        // shadowing user parameters. For regular subqueries (CALL { ... }), merge them
        // into parameters for backward compatibility with correlated variables.
        let mut sub_params = params.clone();
        if !is_proc_call {
            sub_params.extend(row_params.clone());
        }

        // Check cache for identical row params. NEVER dedup a subquery that
        // WRITES: its side effects (e.g. `UNWIND [1,1,1] AS x CALL { CREATE (:N) }`)
        // must run once per outer row, so a params-keyed cache hit would execute
        // them only once. The cache is read-only-subquery-only.
        let sub_rows = if !answers_vary
            && let Some(cached_rows) = subplan_cache.get(&canonical_params_key(row_params))
        {
            // Cache hit: reuse previous results
            cache_hits += 1;
            tracing::debug!("run_apply: cache hit for row params, skipping execute_subplan");
            cached_rows.clone()
        } else {
            // Cache miss: execute subplan
            let subplan_start = std::time::Instant::now();
            let sub_batches = if let (true, Some(props)) = (is_proc_call, subplan_properties) {
                execute_subplan_with_properties(
                    subquery_plan,
                    &sub_params,
                    row_params,
                    graph_ctx,
                    session_ctx,
                    storage,
                    schema_info,
                    mutation_ctx,
                    props,
                )
                .await?
            } else if is_proc_call {
                execute_subplan(
                    subquery_plan,
                    &sub_params,
                    row_params,
                    graph_ctx,
                    session_ctx,
                    storage,
                    schema_info,
                    mutation_ctx,
                )
                .await?
            } else {
                execute_subplan_with_outer_row(
                    &bound_subquery_plan,
                    &sub_params,
                    batch.slice(row_idx, 1),
                    graph_ctx,
                    session_ctx,
                    storage,
                    schema_info,
                    mutation_ctx,
                )
                .await?
            };
            let subplan_elapsed = subplan_start.elapsed();
            total_subplan_time += subplan_elapsed;
            subplan_executions += 1;
            if let Some(counters) = graph_ctx.counters() {
                counters.add_subquery_execution();
            }

            tracing::debug!(
                "run_apply: execute_subplan #{} took {:?}",
                subplan_executions,
                subplan_elapsed
            );

            let rows = batches_to_row_maps(&sub_batches)?;
            // Only memoize read-only subqueries (see above). Without
            // writes, `refreshed` is `None` and the row is in `entries`.
            if !answers_vary {
                subplan_cache.insert(canonical_params_key(&entries[index].2), rows.clone());
            }
            rows
        };

        let input_row_arrays = slice_kept_row(batch, row_idx, kept_input_indices);
        let row_bytes: usize = input_row_arrays.iter().map(slice_bytes).sum();

        if sub_rows.is_empty() {
            if is_unit_subquery {
                // Unit subquery: side effects have executed; pass the input
                // row through (no subquery columns to append).
                for (col_idx, arr) in input_row_arrays.iter().enumerate() {
                    column_arrays[col_idx].push(arr.clone());
                }
                output_rows += 1;
            }
            // else: inner-join semantics — skip this input row.
            continue;
        }

        // A unit subquery or void procedure call keeps each input row once,
        // however many rows its body made: it names no columns, so it has
        // nothing to multiply the row by. The last row carries the body's
        // final view of any entity it updated.
        let sub_rows: &[HashMap<String, Value>] = if is_unit_subquery {
            &sub_rows[sub_rows.len() - 1..]
        } else {
            &sub_rows
        };
        for sub_row in sub_rows {
            append_cross_join_row(
                &mut column_arrays,
                &input_row_arrays,
                sub_row,
                output_schema,
                kept_input_overrides,
                is_unit_subquery,
                graph_ctx.handle_scope(),
            )?;
            output_rows += 1;
            repeated_bytes += row_bytes;
            if repeated_bytes >= CHUNK_BYTES {
                batch_ends.push(output_rows);
                repeated_bytes = 0;
            }
        }
    }

    // 5. Hand the accumulated arrays on, to be concatenated batch by batch.
    if batch_ends.last() != Some(&output_rows) {
        batch_ends.push(output_rows);
    }
    let result = match &write_mark {
        // The clauses after this one see the writes of every run, an earlier
        // row's included.
        Some((mark, m)) => {
            let batch = concat_column_arrays(&column_arrays, output_schema, 0..output_rows)?;
            mark.refresh_batch(&batch, &m.writer, &m.prop_manager, m.query_ctx.as_ref())
                .await
                .map(AppliedRows::whole)
        }
        None => Ok(AppliedRows {
            whole: None,
            column_arrays,
            batch_ends: batch_ends.into(),
            emitted: 0,
        }),
    };

    let apply_elapsed = apply_start.elapsed();
    tracing::debug!(
        "run_apply: completed in {:?}, {} subplan executions, {} cache hits, {:?} total subplan time",
        apply_elapsed,
        subplan_executions,
        cache_hits,
        total_subplan_time
    );

    result
}

/// Build a single-row Arrow array from a builder and optional value.
fn single_row_array<B, T>(mut builder: B, val: Option<T>) -> ArrayRef
where
    B: PrimitiveAppend<T>,
{
    match val {
        Some(v) => builder.append_typed_value(v),
        None => builder.append_typed_null(),
    }
    builder.finish_to_array()
}

/// Build a one-row column of `data_type` holding `val`, through the scan's
/// property-column builder.
///
/// Errors when the builder cannot produce exactly `data_type`: a column of
/// another type would only fail later, at batch construction, with less
/// context.
fn single_row_typed_column(val: &Value, data_type: &DataType) -> DFResult<ArrayRef> {
    const SLOT: &str = "value";
    let vid = uni_common::core::id::Vid::new(0);
    let props = HashMap::from([(vid, HashMap::from([(SLOT.to_string(), val.clone())]))]);
    let column = uni_store::runtime::columnar_scan::build_property_column_static(
        &[vid],
        &props,
        SLOT,
        data_type,
        uni_store::runtime::columnar_scan::BlobEncoding::Tagged,
    )
    .map_err(crate::typed_error::df_error)?;
    if column.data_type() != data_type {
        return Err(datafusion::error::DataFusionError::Internal(format!(
            "value_to_single_row_array: built {:?} for declared {data_type:?}",
            column.data_type()
        )));
    }
    Ok(column)
}

/// Convert a single Value to a single-row Arrow array of `field`'s type.
///
/// Takes the field, not its type alone: a declared `Bytes` column holds the
/// bytes verbatim and only its field's marker tells it from a tagged one.
pub(crate) fn value_to_single_row_array(val: &Value, field: &Field) -> DFResult<ArrayRef> {
    use uni_store::runtime::columnar_scan::BlobEncoding;

    let data_type = field.data_type();
    Ok(match data_type {
        DataType::UInt64 => single_row_array(
            UInt64Builder::with_capacity(1),
            val.as_u64().or_else(|| val.as_i64().map(|v| v as u64)),
        ),
        DataType::Int64 => single_row_array(Int64Builder::with_capacity(1), val.as_i64()),
        DataType::Int32 => single_row_array(
            Int32Builder::with_capacity(1),
            val.as_i64().map(|v| v as i32),
        ),
        DataType::Float64 => single_row_array(Float64Builder::with_capacity(1), val.as_f64()),
        DataType::Boolean => single_row_array(BooleanBuilder::with_capacity(1), val.as_bool()),
        DataType::Null => Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
        DataType::LargeBinary => {
            let mut b = arrow_array::builder::LargeBinaryBuilder::with_capacity(1, 64);
            match val {
                Value::Null => b.append_null(),
                Value::Bytes(raw) if BlobEncoding::of_field(field) == BlobEncoding::Raw => {
                    b.append_value(raw);
                }
                other => b.append_value(uni_common::cypher_value_codec::encode(other)),
            }
            Arc::new(b.finish()) as ArrayRef
        }
        DataType::Utf8 => {
            let mut b = StringBuilder::with_capacity(1, 64);
            match val {
                Value::Null => b.append_null(),
                Value::String(s) => b.append_value(s),
                other => b.append_value(format!("{other}")),
            }
            Arc::new(b.finish()) as ArrayRef
        }
        DataType::List(inner_field) if inner_field.data_type() == &DataType::Utf8 => {
            let mut b = arrow_array::builder::ListBuilder::new(StringBuilder::new());
            match val {
                Value::List(items) => {
                    for item in items {
                        match item {
                            Value::String(s) => b.values().append_value(s),
                            Value::Null => b.values().append_null(),
                            other => b.values().append_value(format!("{other}")),
                        }
                    }
                    b.append(true);
                }
                Value::Null => b.append_null(),
                other => {
                    b.values().append_value(format!("{other}"));
                    b.append(true);
                }
            }
            Arc::new(b.finish()) as ArrayRef
        }
        // A list of CypherValues (`COLLECT { }`, a mixed list): each element
        // is encoded. The typed builder below covers declared types only.
        DataType::List(item) | DataType::LargeList(item)
            if item.data_type() == &DataType::LargeBinary =>
        {
            let items = match val {
                Value::List(items) => Some(items.as_slice()),
                Value::Null => None,
                other => Some(std::slice::from_ref(other)),
            };
            let encoded: arrow_array::LargeBinaryArray = items
                .unwrap_or_default()
                .iter()
                .map(|v| (!v.is_null()).then(|| uni_common::cypher_value_codec::encode(v)))
                .collect();
            let len = items.map_or(0, <[Value]>::len);
            let nulls = arrow::buffer::NullBuffer::from(vec![items.is_some()]);
            let encoded = Arc::new(encoded) as ArrayRef;
            let item = Arc::clone(item);
            if matches!(data_type, DataType::LargeList(_)) {
                let offsets = arrow::buffer::OffsetBuffer::from_lengths([len]);
                Arc::new(arrow_array::LargeListArray::try_new(
                    item,
                    offsets,
                    encoded,
                    Some(nulls),
                )?) as ArrayRef
            } else {
                let offsets = arrow::buffer::OffsetBuffer::from_lengths([len]);
                Arc::new(arrow_array::ListArray::try_new(
                    item,
                    offsets,
                    encoded,
                    Some(nulls),
                )?) as ArrayRef
            }
        }
        // A struct that encodes a *value* -- a DateTime, a Time, a sparse
        // vector -- is not an entity; it goes to the typed builder below.
        DataType::Struct(fields)
            if !uni_common::core::schema::is_datetime_struct(data_type)
                && !uni_common::core::schema::is_time_struct(data_type)
                && !uni_common::core::schema::is_sparse_vector_struct(data_type) =>
        {
            // Encode a graph entity (`Value::Map` / `Value::Node` / `Value::Edge`)
            // into a single-row StructArray matching the declared field
            // layout. Used by the unit-subquery refresh path so the bare
            // entity column reflects post-SET state — `compile_property_access`
            // (expr_compiler.rs) tries struct-field extraction before flat
            // columns, so a stale Struct would shadow our refreshed dotted
            // columns.
            //
            // A native entity answers its system fields (`_vid`, `_labels`,
            // `_eid`, ...) through `entity_property`, and its whole property
            // map is the `_all_props` container. Reading only its property
            // map left `_vid` null, and a struct with a null identity reads
            // as a null entity: after `CALL { WITH n SET ... }`,
            // `properties(n)` and `collect(n)` returned null and `n.name`
            // read null (the #234 asymmetry `append_cross_join_row` fixed for
            // dotted columns).
            let mut child_arrays: Vec<ArrayRef> = Vec::with_capacity(fields.len());
            for child_field in fields.iter() {
                let name = child_field.name().as_str();
                let child_val = match val {
                    Value::Map(m) => m.get(name).cloned().unwrap_or(Value::Null),
                    Value::Node(Node { properties, .. }) | Value::Edge(Edge { properties, .. })
                        if name == "_all_props" =>
                    {
                        Value::Map(properties.clone())
                    }
                    Value::Node(_) | Value::Edge(_) => val.entity_property(name),
                    _ => Value::Null,
                };
                child_arrays.push(value_to_single_row_array(&child_val, child_field)?);
            }
            let pairs: Vec<(Arc<arrow_schema::Field>, ArrayRef)> =
                fields.iter().cloned().zip(child_arrays).collect();
            Arc::new(arrow_array::StructArray::from(pairs)) as ArrayRef
        }
        // Every other type -- a declared property's `Map` (`List<Struct>`),
        // typed lists, vectors, temporals, `Float32`, ... -- is built by the
        // scan's property-column builder, which covers every type a declared
        // property can have. Writing the value's display text into a `Utf8`
        // column instead produced a column of the wrong type, which failed
        // the batch ("column types must match").
        _ => single_row_typed_column(val, data_type)?,
    })
}

/// Append one cross-joined row (input + subquery) to the per-column accumulator.
///
/// Input columns use Arrow-native sliced arrays to preserve complex types,
/// EXCEPT:
///   * `kept_input_overrides[i] = Some((var, prop))` — refresh `var.prop`
///     from the subquery's post-SET bare `var` Map in `sub_row` so dotted
///     columns surface fresh values across the Apply boundary.
///   * When `is_unit_subquery` is true, ALSO refresh any kept input column
///     whose name appears as a key in `sub_row`. Unit subqueries (no
///     RETURN, write-only side effects) re-emit the modified outer row
///     under the SAME column names; using the sub_row value gives outer
///     `RETURN v.prop` the post-SET binding even though the unit subquery
///     contributes no explicit RETURN fields.
///
/// Subquery columns convert `Value` to single-row Arrow arrays as before.
fn append_cross_join_row(
    column_arrays: &mut [Vec<ArrayRef>],
    input_row_arrays: &[ArrayRef],
    sub_row: &HashMap<String, Value>,
    output_schema: &SchemaRef,
    kept_input_overrides: &[Option<(String, String)>],
    is_unit_subquery: bool,
    scope: &HandleScope,
) -> DFResult<()> {
    // Add input columns (Arrow-native), with per-column refresh from sub_row
    // when applicable (see fn-doc).
    for (col_idx, arr) in input_row_arrays.iter().enumerate() {
        if let Some(Some((var, prop))) = kept_input_overrides.get(col_idx) {
            // The native arms read only the *property* map, so a system field —
            // `_vid` above all — became `Value::Null` and was written straight
            // into a non-nullable column, failing batch construction. The map
            // arm answered it, because a map carries `_vid` among its keys: the
            // same asymmetry, at the last place the entity is read (#234).
            //
            // Falling back to the input column when the entity cannot answer is
            // deliberate: a genuinely absent property must stay absent, but a
            // field the entity simply does not carry must not overwrite a value
            // the input already had.
            let extracted = sub_row.get(var).map(|v| v.entity_property(prop));
            let field = &output_schema.fields()[col_idx];
            if let Some(val) = extracted.filter(|v| !v.is_null()) {
                let new_arr = value_to_single_row_array(&val, field)?;
                column_arrays[col_idx].push(new_arr);
            } else if field.is_nullable() {
                let new_arr = value_to_single_row_array(&Value::Null, field)?;
                column_arrays[col_idx].push(new_arr);
            } else {
                column_arrays[col_idx].push(arr.clone());
            }
            continue;
        }
        if is_unit_subquery {
            // Refresh the kept input column from the subquery's post-SET
            // sub_row. Two cases:
            //   * Dotted (`v.prop`): extract `prop` from `sub_row[v]` (the
            //     subquery emits the modified bare Map under key `v`, not
            //     as dotted columns).
            //   * Bare (`v`): replace with `sub_row[v]` itself, encoded
            //     into the field's declared type. This covers the Struct
            //     case (`value_to_single_row_array` now has a Struct arm)
            //     and is required because `compile_property_access` in
            //     `expr_compiler.rs` tries Struct-field extraction BEFORE
            //     the flat-column fallback — a stale Struct would shadow
            //     refreshed dotted columns.
            let field = &output_schema.fields()[col_idx];
            let column = crate::query::df_expr::split_column(field.name(), |base| {
                sub_row.contains_key(base)
            });
            let refreshed: Option<Value> = if let Some((base, prop)) = column {
                // The native arms read only the *property* map, so a system
                // field — `_vid` above all — resolved to `None` and the column
                // kept its stale input value, which for a natively-encoded
                // entity was never materialised at all. A non-nullable
                // `{var}._vid` then failed batch construction (#234).
                match sub_row.get(base) {
                    Some(v @ (Value::Map(_) | Value::Node(_) | Value::Edge(_))) => {
                        let val = v.entity_property(prop);
                        (!val.is_null()).then_some(val)
                    }
                    _ => None,
                }
            } else {
                sub_row.get(field.name()).cloned()
            };
            if let Some(val) = refreshed {
                let new_arr = value_to_single_row_array(&val, field)?;
                column_arrays[col_idx].push(new_arr);
                continue;
            }
        }
        column_arrays[col_idx].push(arr.clone());
    }

    // Add subquery columns using Value -> Arrow conversion
    let num_input_cols = input_row_arrays.len();
    let num_output_cols = output_schema.fields().len();
    for (col_arr, field) in column_arrays[num_input_cols..num_output_cols]
        .iter_mut()
        .zip(output_schema.fields()[num_input_cols..num_output_cols].iter())
    {
        let col_name = field.name();
        let val = sub_row.get(col_name).cloned().unwrap_or(Value::Null);
        let arr = match &val {
            // A list the body returned is carried like one collected here: a
            // clause that fans the row out copies a reference, not the list.
            // It is interned encoded, so it costs what the column would have.
            Value::List(_) if field.data_type() == &DataType::LargeBinary => {
                let blob = scope.intern_encoded(uni_common::cypher_value_codec::encode(&val));
                Arc::new(arrow_array::LargeBinaryArray::from_vec(vec![&blob])) as ArrayRef
            }
            _ => value_to_single_row_array(&val, field)?,
        };
        col_arr.push(arr);
    }
    Ok(())
}

/// What an apply produced, one array per output row and column.
///
/// The arrays of the input's columns are slices of the input: a value repeated
/// in a thousand rows is held once until its rows are concatenated, so that is
/// done one bounded batch at a time.
struct AppliedRows {
    /// A batch already built, instead of the arrays.
    whole: Option<RecordBatch>,
    column_arrays: Vec<Vec<ArrayRef>>,
    /// Row counts at which the remaining batches end.
    batch_ends: std::collections::VecDeque<usize>,
    /// Rows in the batches before them.
    emitted: usize,
}

impl AppliedRows {
    fn whole(batch: RecordBatch) -> Self {
        Self {
            whole: Some(batch),
            column_arrays: Vec::new(),
            batch_ends: std::collections::VecDeque::new(),
            emitted: 0,
        }
    }

    /// The next batch, or `None` after the last.
    fn next_batch(&mut self, schema: &SchemaRef) -> Option<DFResult<RecordBatch>> {
        if let Some(batch) = self.whole.take() {
            return Some(Ok(batch));
        }
        let end = self.batch_ends.pop_front()?;
        let rows = std::mem::replace(&mut self.emitted, end)..end;
        Some(concat_column_arrays(&self.column_arrays, schema, rows))
    }
}

/// Concatenates the arrays of the output rows `rows` into one `RecordBatch`.
///
/// Returns an empty batch if no rows were accumulated. An output with no
/// columns (a standalone unit subquery, `CALL { CREATE … } RETURN 1`) is a
/// batch of `rows` rows and no columns; indexing the first accumulator
/// panicked there.
fn concat_column_arrays(
    column_arrays: &[Vec<ArrayRef>],
    output_schema: &SchemaRef,
    rows: std::ops::Range<usize>,
) -> DFResult<RecordBatch> {
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(output_schema.clone()));
    }
    if column_arrays.is_empty() {
        return RecordBatch::try_new_with_options(
            output_schema.clone(),
            Vec::new(),
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )
        .map_err(arrow_err);
    }

    let mut final_columns: Vec<ArrayRef> = Vec::with_capacity(column_arrays.len());
    for arrays in column_arrays {
        let refs: Vec<&dyn arrow_array::Array> =
            arrays[rows.clone()].iter().map(|a| a.as_ref()).collect();
        let concatenated = arrow::compute::concat(&refs).map_err(arrow_err)?;
        final_columns.push(concatenated);
    }

    RecordBatch::try_new(output_schema.clone(), final_columns).map_err(arrow_err)
}

// ---------------------------------------------------------------------------
// Stream implementation
// ---------------------------------------------------------------------------

/// Stream state for the apply operation.
enum ApplyStreamState {
    /// The apply computation is running.
    Running(Pin<Box<dyn std::future::Future<Output = DFResult<AppliedRows>> + Send>>),
    /// The rows are being handed on.
    Emitting(AppliedRows),
    /// Computation completed.
    Done,
}

/// Stream that runs the apply operation and emits the result.
struct ApplyStream {
    state: ApplyStreamState,
    schema: SchemaRef,
}

impl Stream for ApplyStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            let schema = Arc::clone(&self.schema);
            match &mut self.state {
                ApplyStreamState::Running(fut) => match std::task::ready!(fut.as_mut().poll(cx)) {
                    Ok(rows) => self.state = ApplyStreamState::Emitting(rows),
                    Err(e) => {
                        self.state = ApplyStreamState::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                },
                ApplyStreamState::Emitting(rows) => match rows.next_batch(&schema) {
                    Some(batch) => return Poll::Ready(Some(batch)),
                    None => self.state = ApplyStreamState::Done,
                },
                ApplyStreamState::Done => return Poll::Ready(None),
            }
        }
    }
}

impl RecordBatchStream for ApplyStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(pairs: &[(&str, Value)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    /// H7: the dedup cache key must distinguish rows by *value equality*, not by
    /// a lossy `u64` hash. Distinct param sets get distinct cache entries;
    /// identical params (regardless of insertion order) collapse to one.
    #[test]
    fn test_canonical_params_key_distinguishes_by_value() {
        let rows = [1, 2, 1].map(|x| params(&[("x", Value::Int(x))]));
        let [a, b, c] = rows.each_ref().map(canonical_params_key);
        assert_ne!(a, b, "different values must yield different keys");
        assert_eq!(a, c, "equal values must yield equal keys");

        // Order-independence: same content, different insertion order → same key.
        let m1 = params(&[("a", Value::Int(1)), ("b", Value::String("z".into()))]);
        let m2 = params(&[("b", Value::String("z".into())), ("a", Value::Int(1))]);
        assert_eq!(canonical_params_key(&m1), canonical_params_key(&m2));

        // Used as a real cache key: two distinct rows never alias each other.
        let mut cache: HashMap<BTreeMap<&str, &Value>, &str> = HashMap::new();
        cache.insert(a.clone(), "row-1");
        cache.insert(b.clone(), "row-2");
        assert_eq!(cache.get(&a), Some(&"row-1"));
        assert_eq!(cache.get(&b), Some(&"row-2"));
        assert_eq!(cache.len(), 2);
    }
}
