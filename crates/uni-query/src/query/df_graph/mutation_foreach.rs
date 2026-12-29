// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! DataFusion ExecutionPlan for Cypher FOREACH clauses.
//!
//! FOREACH executes side-effect mutations (CREATE, SET, REMOVE, DELETE, MERGE)
//! for each item in a list expression, per input row. The output rows are
//! passed through unchanged (FOREACH does not modify the caller-visible result).

use super::common::compute_plan_properties;
use super::mutation_common::{
    MutationContext, WriteMark, any_property_schema, batches_to_rows, in_any_property_schema,
    relabeled_by,
};
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::Result as DFResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use std::fmt;
use std::sync::Arc;
use uni_common::Value;
use uni_cypher::ast::Expr;
use uni_plugin::metered::OperatorMeter;
use uni_query_functions::row_eval::node;

use crate::query::df_graph::common::{collect_accounted, operator_reservation};
use crate::query::planner::LogicalPlan;

/// DataFusion `ExecutionPlan` for Cypher FOREACH clauses.
///
/// FOREACH is a side-effect-only operator: it iterates over a list expression
/// per input row and executes body plans (mutations) for each item. The input
/// rows are passed through unchanged to downstream operators.
///
/// Implements the "eager barrier" pattern: collects all input batches, then
/// processes FOREACH side effects, then yields original batches.
#[derive(Debug)]
pub struct ForeachExec {
    /// Child plan producing input rows.
    input: Arc<dyn ExecutionPlan>,

    /// Iteration variable name (bound per list item).
    variable: String,

    /// AST expression for the list to iterate over.
    list_expr: Expr,

    /// Body plans to execute per list item.
    body: Vec<LogicalPlan>,

    /// Shared mutation context with executor and writer.
    mutation_ctx: Arc<MutationContext>,

    /// Whether the body can change the labels of a node.
    relabels: bool,

    /// Output schema: the input's, as FOREACH is pass-through, with its
    /// properties encoded where the body can write one of any type.
    schema: SchemaRef,

    /// Plan properties for DataFusion optimizer.
    properties: Arc<PlanProperties>,

    /// Metrics.
    metrics: ExecutionPlanMetricsSet,
}

impl ForeachExec {
    /// Create a new `ForeachExec`.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        variable: String,
        list_expr: Expr,
        body: Vec<LogicalPlan>,
        mutation_ctx: Arc<MutationContext>,
    ) -> Self {
        // A body holds no procedure call.
        let relabels = body.iter().any(|plan| plan.may_change_labels(&|_| false));
        let schema = if relabels || relabeled_by(&input) {
            any_property_schema(&input.schema())
        } else {
            input.schema()
        };
        let properties = compute_plan_properties(schema.clone());
        Self {
            input,
            variable,
            list_expr,
            body,
            mutation_ctx,
            relabels,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Whether the body can change the labels of a node.
    pub(crate) fn relabels(&self) -> bool {
        self.relabels
    }
}

impl DisplayAs for ForeachExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ForeachExec [var={}]", self.variable)
    }
}

impl ExecutionPlan for ForeachExec {
    fn name(&self) -> &str {
        "ForeachExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(datafusion::error::DataFusionError::Plan(
                "ForeachExec requires exactly one child".to_string(),
            ));
        }
        Ok(Arc::new(ForeachExec::new(
            children[0].clone(),
            self.variable.clone(),
            self.list_expr.clone(),
            self.body.clone(),
            self.mutation_ctx.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let input = self.input.clone();
        let schema = self.schema.clone();
        let variable = self.variable.clone();
        let list_expr = self.list_expr.clone();
        let body = self.body.clone();
        let mutation_ctx = self.mutation_ctx.clone();
        let meter = OperatorMeter::new(&self.metrics, partition);

        let stream = futures::stream::once(execute_foreach_inner(
            input,
            variable,
            list_expr,
            body,
            mutation_ctx,
            Arc::clone(&schema),
            partition,
            context,
            meter.clone(),
        ))
        .try_flatten();

        Ok(meter.output(Box::pin(RecordBatchStreamAdapter::new(schema, stream))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// Inner async function for FOREACH execution.
#[expect(clippy::too_many_arguments)]
async fn execute_foreach_inner(
    input: Arc<dyn ExecutionPlan>,
    variable: String,
    list_expr: Expr,
    body: Vec<LogicalPlan>,
    mutation_ctx: Arc<MutationContext>,
    output_schema: SchemaRef,
    partition: usize,
    task_ctx: Arc<TaskContext>,
    meter: OperatorMeter,
) -> DFResult<futures::stream::Iter<std::vec::IntoIter<DFResult<RecordBatch>>>> {
    // 1. Collect all input batches (eager barrier)
    // #261. An eager barrier, and one whose row-oriented copy downstream is
    // larger than the Arrow original it is built from.
    let mut reservation = operator_reservation("ForeachExec", partition, &task_ctx);
    let input_stream = meter.input(input.execute(partition, task_ctx)?);
    let input_batches = collect_accounted(input_stream, &mut reservation).await?;

    let input_row_count: usize = input_batches.iter().map(|b| b.num_rows()).sum();
    tracing::debug!(
        variable = variable.as_str(),
        rows = input_row_count,
        "Executing FOREACH"
    );

    fn df_err<E>(msg: &str, e: E) -> datafusion::error::DataFusionError
    where
        E: std::fmt::Display + Send + Sync + 'static,
    {
        crate::typed_error::df_error_with(format!("FOREACH: {msg}: {e}"), e)
    }

    // 2. Convert to rows for expression evaluation
    let rows = batches_to_rows(&input_batches)
        .map_err(|e| df_err("failed to convert batches to rows", e))?;

    // 3. Execute FOREACH body per row, per list item
    let exec = &mutation_ctx.executor;
    let pm = &mutation_ctx.prop_manager;
    let params = &mutation_ctx.params;
    let ctx = mutation_ctx.query_ctx.as_ref();

    let writer_lock = &mutation_ctx.writer;
    let writer: &uni_store::Writer = writer_lock.as_ref();

    // Input rows run in order, and a row's body sees the writes of the bodies
    // before it, as running the statement once per row does. Each row carries
    // its own copy of every entity from the MATCH, so before a row runs, every
    // entity it binds that an earlier body wrote -- through any variable, a
    // body `MERGE`'s included -- is read back into it (see `WriteMark`).
    let mark = WriteMark::take(writer, mutation_ctx.tx_l0_override.as_ref());
    for mut row in rows {
        mark.refresh_rows(std::slice::from_mut(&mut row), 1, writer, pm, ctx)
            .await
            .map_err(|e| df_err("refreshing written entities", e))?;
        // Evaluate the list expression
        let list_val = exec
            .evaluate_expr(&list_expr, &row, pm, params, ctx)
            .await
            .map_err(|e| df_err("list evaluation failed", e))?;

        let items = match list_val {
            Value::List(items) => items,
            other => match node::elements(&other, "FOREACH") {
                Ok(Some(items)) => items.into_owned(),
                Ok(None) => continue,
                Err(e) => return Err(df_err("list evaluation failed", e)),
            },
        };

        // Execute body plans for each item.
        //
        // The scope is built once per input row and *reused* across items, with
        // only the iteration variable rebound. Cloning it from `row` per item
        // instead — which is what this did — discarded every write the previous
        // items made, so an accumulating body silently under-counted:
        // `FOREACH (i IN [1,2,3] | SET n.seen = n.seen + 1)` left `seen = 1`,
        // because all three iterations read the row's original `seen = 0`.
        // openCypher requires a later iteration to observe an earlier one's
        // writes. Reachable only since #176 gave the clause a front end.
        let mut scope = row;
        for (i, item) in items.into_iter().enumerate() {
            scope.insert(variable.clone(), item);
            // An iteration sees the writes of the iterations before it. Those
            // made through a scope variable are in the scope already; this
            // picks up one made through another variable bound to the same
            // entity (a body `MERGE` that matched it).
            if i > 0 {
                mark.refresh_rows(std::slice::from_mut(&mut scope), 1, writer, pm, ctx)
                    .await
                    .map_err(|e| df_err("refreshing written entities", e))?;
            }

            exec.execute_foreach_body(
                &body,
                &mut scope,
                writer,
                pm,
                params,
                ctx,
                mutation_ctx.tx_l0_override.as_ref(),
            )
            .await
            .map_err(|e| df_err("body execution failed", e))?;
        }
    }

    tracing::debug!(
        variable = variable.as_str(),
        rows = input_row_count,
        "FOREACH complete"
    );

    // 4. Pass through the original batches (FOREACH is side-effect only).
    //
    // Emitted as they arrived, not rebuilt from `rows`. The previous code did
    // `rows_to_batches(&rows, &schema)` "in case the schema needs
    // normalization", but that round trip is lossy: an entity column arrives as
    // a `Struct` and comes back out of `Value` as `LargeBinary`, so the rebuild
    // failed against this operator's own schema —
    //
    //   expected Struct("_vid": UInt64, "_labels": List(Utf8), ...)
    //   but found LargeBinary at column index 4
    //
    // — on the first query that ever reached this operator. `rows` stays as the
    // body's evaluation scope and is no longer the source of the output. The
    // output schema is the input's, unless labels have changed: then its
    // properties are encoded here, for a write of any type to fit in.
    //
    // Only reachable since #176 gave `FOREACH` a front end; see
    // `cypher_write::foreach_test`.
    //
    // Every cell of an entity a body wrote is refreshed, though: the clauses
    // after this one see the writes of every row.
    let mut result_batches = Vec::with_capacity(input_batches.len());
    for batch in &input_batches {
        let batch = in_any_property_schema(batch, &output_schema)?;
        result_batches.push(mark.refresh_batch(&batch, writer, pm, ctx).await?);
    }
    let results: Vec<DFResult<RecordBatch>> = result_batches.into_iter().map(Ok).collect();
    Ok(futures::stream::iter(results))
}
