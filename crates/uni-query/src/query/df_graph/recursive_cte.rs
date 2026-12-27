// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Recursive CTE execution plan for DataFusion.
//!
//! Implements `WITH RECURSIVE` by iteratively executing the recursive part
//! with an updated working table until a fixed point is reached (no new rows).
//!
//! # Algorithm
//!
//! 1. Execute the anchor (initial) query → working table
//! 2. Loop:
//!    a. Bind working table as a parameter under the CTE name
//!    b. Re-plan and execute the recursive query with updated params
//!    c. Deduplicate against previously seen rows (cycle detection)
//!    d. If no new rows, terminate
//!    e. Accumulate new rows and repeat
//! 3. Output all accumulated rows as a single-column list

use crate::query::df_graph::common::{
    arrow_err, compute_plan_properties, execute_subplan, owner_of_engine_column,
};
use crate::query::df_graph::unwind::batch_cell_value;
use crate::query::df_graph::{GraphExecutionContext, MutationContext};
use crate::query::planner::LogicalPlan;
use arrow_array::RecordBatch;
use arrow_array::builder::{Int64Builder, LargeListBuilder};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use datafusion::prelude::SessionContext;
use futures::Stream;
use parking_lot::RwLock;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use uni_common::Value;
use uni_common::core::schema::Schema as UniSchema;
use uni_common::semantics::equivalence_key;
use uni_plugin::metered::OperatorMeter;
use uni_store::storage::manager::StorageManager;

/// Maximum number of CTE iterations before forced termination.
const MAX_ITERATIONS: usize = 1000;

/// Recursive CTE execution plan.
///
/// Stores **logical** plans (not physical) and re-plans + executes on each
/// iteration with updated parameters. The CTE name is injected as a parameter
/// containing the current working table.
pub struct RecursiveCTEExec {
    /// Name of the CTE (e.g., `hierarchy`).
    cte_name: String,

    /// Logical plan for the anchor query.
    initial_plan: LogicalPlan,

    /// Logical plan for the recursive query.
    recursive_plan: LogicalPlan,

    /// Graph execution context shared with sub-planners.
    graph_ctx: Arc<GraphExecutionContext>,

    /// DataFusion session context.
    session_ctx: Arc<RwLock<SessionContext>>,

    /// Storage manager for creating sub-planners.
    storage: Arc<StorageManager>,

    /// Schema for label/edge type lookups.
    schema_info: Arc<UniSchema>,

    /// Query parameters (will be extended with CTE working table).
    params: uni_common::Params,

    /// Output schema (single column: the CTE name containing JSON-encoded values).
    output_schema: SchemaRef,

    /// Cached plan properties.
    properties: Arc<PlanProperties>,

    /// Outer mutation context, threaded into each iteration's sub-planner
    /// so that writes inside the recursive body (rare but supported by the
    /// general API) route through the same transaction's L0 buffer.
    mutation_ctx: Option<Arc<MutationContext>>,

    /// Execution metrics.
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for RecursiveCTEExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecursiveCTEExec")
            .field("cte_name", &self.cte_name)
            .finish()
    }
}

impl RecursiveCTEExec {
    /// Create a new recursive CTE execution plan.
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        cte_name: String,
        initial_plan: LogicalPlan,
        recursive_plan: LogicalPlan,
        graph_ctx: Arc<GraphExecutionContext>,
        session_ctx: Arc<RwLock<SessionContext>>,
        storage: Arc<StorageManager>,
        schema_info: Arc<UniSchema>,
        params: uni_common::Params,
        mutation_ctx: Option<Arc<MutationContext>>,
    ) -> Self {
        // Output schema: single column named after CTE, containing a LargeList<Int64>.
        // Each element is a VID (cast to Int64) from the CTE results. The `n IN hierarchy`
        // expression is rewritten to `CAST(n._vid AS Int64) IN hierarchy` by the expression
        // translator, so the types match.
        let inner_field = Arc::new(Field::new("item", DataType::Int64, true));
        let field = Field::new(&cte_name, DataType::LargeList(inner_field), false);
        let output_schema = Arc::new(Schema::new(vec![field]));
        let properties = compute_plan_properties(output_schema.clone());

        Self {
            cte_name,
            initial_plan,
            recursive_plan,
            graph_ctx,
            session_ctx,
            storage,
            schema_info,
            params,
            output_schema,
            properties,
            mutation_ctx,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for RecursiveCTEExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecursiveCTEExec: {}", self.cte_name)
    }
}

impl ExecutionPlan for RecursiveCTEExec {
    fn name(&self) -> &str {
        "RecursiveCTEExec"
    }

    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        // No physical children — sub-plans are re-planned at execution time
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(datafusion::error::DataFusionError::Plan(
                "RecursiveCTEExec has no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);

        // Clone all fields needed for the async computation
        let cte_name = self.cte_name.clone();
        let initial_plan = self.initial_plan.clone();
        let recursive_plan = self.recursive_plan.clone();
        let graph_ctx = self.graph_ctx.clone();
        let session_ctx = self.session_ctx.clone();
        let storage = self.storage.clone();
        let schema_info = self.schema_info.clone();
        let params = self.params.clone();
        let output_schema = self.output_schema.clone();
        let mutation_ctx = self.mutation_ctx.clone();

        let fut = async move {
            run_cte_loop(
                &cte_name,
                &initial_plan,
                &recursive_plan,
                &graph_ctx,
                &session_ctx,
                &storage,
                &schema_info,
                &params,
                &output_schema,
                mutation_ctx.as_ref(),
            )
            .await
        };

        Ok(meter.output(Box::pin(RecursiveCTEStream {
            state: RecursiveCTEStreamState::Running(Box::pin(fut)),
            schema: self.output_schema.clone(),
        })))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

// ---------------------------------------------------------------------------
// Free functions for the CTE iteration loop
// ---------------------------------------------------------------------------

/// One row of the working table.
#[derive(Clone)]
struct CteRow {
    /// The only column's value, or a map of all columns.
    value: Value,
    /// The id of the vertex the recursion goes on from; see [`row_vid`].
    vid: Option<u64>,
}

/// The rows of `batches`.
fn batches_to_rows(batches: &[RecordBatch]) -> DFResult<Vec<CteRow>> {
    let mut values = Vec::new();
    for batch in batches {
        let num_cols = batch.num_columns();
        let schema = batch.schema();
        // The first by name, so that every run takes the same one.
        let identity = schema
            .fields()
            .iter()
            .filter(|f| owner_of_engine_column(f, "_vid", &DataType::UInt64).is_some())
            .map(|f| f.name().as_str())
            .min();

        for row_idx in 0..batch.num_rows() {
            let value = if num_cols == 1 {
                batch_cell_value(batch, 0, row_idx)?
            } else {
                let mut map = Vec::new();
                for col_idx in 0..num_cols {
                    let col_name = schema.field(col_idx).name().clone();
                    let val = batch_cell_value(batch, col_idx, row_idx)?;
                    map.push((col_name, val));
                }
                Value::Map(map.into_iter().collect())
            };
            let vid = row_vid(&value, identity.filter(|_| num_cols > 1));
            values.push(CteRow { value, vid });
        }
    }
    Ok(values)
}

/// The id of the vertex that `value`, a row of a CTE, stands for.
///
/// A CTE working-set row legitimately carries a raw id as well as an entity —
/// a single-column `RETURN id(n)` recursion produces integers — so this uses
/// the lenient [`uni_common::Value::coerce_vid`].
///
/// A row of several columns is a map, and `identity` the key of it that is an
/// identity column (`n._vid`). Only the columns tell: a map the statement made
/// can have a key that is spelled so.
fn row_vid(value: &Value, identity: Option<&str>) -> Option<u64> {
    if let Some(vid) = value.coerce_vid() {
        return Some(vid.as_u64());
    }
    let Value::Map(map) = value else {
        return None;
    };
    map.get(identity?)?.as_u64()
}

/// Run the full recursive CTE iteration loop and produce the output batch.
#[expect(clippy::too_many_arguments)]
async fn run_cte_loop(
    cte_name: &str,
    initial_plan: &LogicalPlan,
    recursive_plan: &LogicalPlan,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    params: &uni_common::Params,
    output_schema: &SchemaRef,
    mutation_ctx: Option<&Arc<MutationContext>>,
) -> DFResult<RecordBatch> {
    // 1. Execute anchor
    let anchor_batches = execute_subplan(
        initial_plan,
        params,
        &HashMap::new(), // No outer values for anchor
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        mutation_ctx,
    )
    .await?;
    let mut working_values = batches_to_rows(&anchor_batches)?;
    let mut result_values = working_values.clone();

    // Track seen values for cycle detection, by the key equivalent rows share.
    let mut seen: HashSet<Vec<u8>> = working_values
        .iter()
        .map(|row| equivalence_key(&row.value))
        .collect();

    let mut converged = working_values.is_empty();

    // 2. Iterate
    for _iteration in 0..MAX_ITERATIONS {
        if working_values.is_empty() {
            break;
        }

        // Bind working table VIDs to CTE name in params.
        // Extract VIDs so the expression translator resolves `hierarchy` as List<Int64>,
        // matching the VID column type used by `n._vid IN hierarchy`.
        let vid_list = Value::List(
            working_values
                .iter()
                .filter_map(|row| row.vid.map(|vid| Value::Int(vid as i64)))
                .collect(),
        );
        let mut next_params = params.clone();
        next_params.insert(cte_name.to_string(), vid_list);

        // Execute recursive part
        let recursive_batches = execute_subplan(
            recursive_plan,
            &next_params,
            &HashMap::new(), // No outer values for recursive part
            graph_ctx,
            session_ctx,
            storage,
            schema_info,
            mutation_ctx,
        )
        .await?;
        let next_values = batches_to_rows(&recursive_batches)?;

        if next_values.is_empty() {
            converged = true;
            break;
        }

        // Filter out already-seen values (cycle detection)
        let new_values: Vec<CteRow> = next_values
            .into_iter()
            .filter(|row| {
                seen.insert(equivalence_key(&row.value)) // returns false if already present
            })
            .collect();

        if new_values.is_empty() {
            converged = true;
            break;
        }

        result_values.extend(new_values.clone());
        working_values = new_values;
    }

    if !converged {
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "Recursive CTE {cte_name} exceeded its iteration limit ({MAX_ITERATIONS})"
        )));
    }

    // 3. Build output: single row with a LargeList<Int64> column of VIDs.
    // Each element is a VID (as Int64) extracted from the CTE results.
    let mut list_builder = LargeListBuilder::new(Int64Builder::new());
    for vid in result_values.iter().filter_map(|row| row.vid) {
        list_builder.values().append_value(vid as i64);
    }
    list_builder.append(true);
    let array = Arc::new(list_builder.finish());

    RecordBatch::try_new(output_schema.clone(), vec![array]).map_err(arrow_err)
}

// ---------------------------------------------------------------------------
// Stream implementation
// ---------------------------------------------------------------------------

/// Stream state for the recursive CTE.
enum RecursiveCTEStreamState {
    /// The CTE computation is running.
    Running(Pin<Box<dyn std::future::Future<Output = DFResult<RecordBatch>> + Send>>),
    /// Computation completed, batch ready to emit.
    Done,
}

/// Stream that runs the recursive CTE and emits the result.
struct RecursiveCTEStream {
    state: RecursiveCTEStreamState,
    schema: SchemaRef,
}

impl Stream for RecursiveCTEStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut self.state {
            RecursiveCTEStreamState::Running(fut) => match fut.as_mut().poll(cx) {
                Poll::Ready(Ok(batch)) => {
                    self.state = RecursiveCTEStreamState::Done;
                    Poll::Ready(Some(Ok(batch)))
                }
                Poll::Ready(Err(e)) => {
                    self.state = RecursiveCTEStreamState::Done;
                    Poll::Ready(Some(Err(e)))
                }
                Poll::Pending => Poll::Pending,
            },
            RecursiveCTEStreamState::Done => Poll::Ready(None),
        }
    }
}

impl RecordBatchStream for RecursiveCTEStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, LargeBinaryArray, UInt64Array};
    use uni_common::cypher_value_codec::encode;

    fn vids(columns: Vec<(&str, ArrayRef)>) -> Vec<Option<u64>> {
        let batch = RecordBatch::try_from_iter(columns).unwrap();
        let rows = batches_to_rows(&[batch]).unwrap();
        rows.into_iter().map(|row| row.vid).collect()
    }

    fn encoded(value: Value) -> ArrayRef {
        Arc::new(LargeBinaryArray::from_iter_values([encode(&value)]))
    }

    #[test]
    fn a_row_goes_on_from_its_identity_column_only() {
        let id: ArrayRef = Arc::new(UInt64Array::from(vec![7]));
        // The property comes first by name.
        let property = encoded(Value::Int(3));
        assert_eq!(
            vids(vec![("n.A._vid", property.clone()), ("n._vid", id)]),
            [Some(7)]
        );
        assert_eq!(
            vids(vec![("n.A._vid", property.clone()), ("n.b", property)]),
            [None]
        );
        // A map the statement made.
        let map = Value::Map(HashMap::from([("n._vid".to_owned(), Value::Int(3))]));
        assert_eq!(vids(vec![("m", encoded(map))]), [None]);
    }
}
