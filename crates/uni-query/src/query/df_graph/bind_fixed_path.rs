// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Fixed-length path binding execution plan for DataFusion.
//!
//! This module provides [`BindFixedPathExec`], a DataFusion [`ExecutionPlan`] that
//! synthesizes a path struct from existing node and edge columns in the batch.
//!
//! Used for patterns like `p = (a)-[r]->(b)` or `p = (a)-[r1]->(b)-[r2]->(c)`
//! where the traversals are single-hop and the path variable needs to be materialized.
//! After a variable-length step or a quantified group, which adds itself to the
//! path, it goes on from the path the input holds: `p = (a)-[*]->(b)-[r]->(c)`.

use super::GraphExecutionContext;
use super::common::{
    EntityPropertyCache, append_bound_path, arrow_err, as_paths, compute_plan_properties,
    extract_column_value,
};
use arrow_array::builder::{
    LargeBinaryBuilder, ListBuilder, StringBuilder, StructBuilder, UInt64Builder,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::SchemaRef;
use datafusion::common::Result as DFResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use uni_common::core::id::{Eid, Vid};
use uni_plugin::metered::OperatorMeter;

/// Execution plan that binds a fixed-length path from existing node/edge columns.
///
/// For patterns like `p = (a)-[r]->(b)` or `p = (a)-[r1]->(b)-[r2]->(c)`,
/// this creates a Path struct with nodes and relationships from the already-computed
/// columns in the input batch. Where the input already has the path variable, the
/// first of the nodes is the one that path ends at, and the rest is added to it.
pub struct BindFixedPathExec {
    /// Input execution plan.
    input: Arc<dyn ExecutionPlan>,

    /// Node variable names in path order (e.g., ["a", "b"] or ["a", "b", "c"]).
    node_variables: Vec<String>,

    /// Edge variable names in path order (e.g., ["r"] or ["r1", "r2"]).
    edge_variables: Vec<String>,

    /// Relationship types the pattern wrote, one entry per `edge_variables`
    /// slot. Used only as the last-resort type name for an anonymous
    /// relationship, which has no `_type` column to read. See its use below.
    edge_type_names: Vec<Vec<String>>,

    /// Path variable name (e.g., "p" in `p = (a)-[r]->(b)`).
    path_variable: String,

    /// Graph execution context for property/label lookup.
    graph_ctx: Arc<GraphExecutionContext>,

    /// Output schema.
    schema: SchemaRef,

    /// Cached plan properties.
    properties: Arc<PlanProperties>,

    /// Execution metrics.
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for BindFixedPathExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BindFixedPathExec")
            .field("node_variables", &self.node_variables)
            .field("edge_variables", &self.edge_variables)
            .field("path_variable", &self.path_variable)
            .finish()
    }
}

impl BindFixedPathExec {
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        node_variables: Vec<String>,
        edge_variables: Vec<String>,
        edge_type_names: Vec<Vec<String>>,
        path_variable: String,
        graph_ctx: Arc<GraphExecutionContext>,
    ) -> Self {
        let schema = super::common::extend_schema_with_path(input.schema(), &path_variable);
        let properties = compute_plan_properties(schema.clone());

        Self {
            input,
            node_variables,
            edge_variables,
            edge_type_names,
            path_variable,
            graph_ctx,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for BindFixedPathExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "BindFixedPathExec: {} = ({}) via [{}]",
            self.path_variable,
            self.node_variables.join(", "),
            self.edge_variables.join(", "),
        )
    }
}

impl ExecutionPlan for BindFixedPathExec {
    fn name(&self) -> &str {
        "BindFixedPathExec"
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
                "BindFixedPathExec requires exactly one child".to_string(),
            ));
        }

        Ok(Arc::new(Self::new(
            children[0].clone(),
            self.node_variables.clone(),
            self.edge_variables.clone(),
            self.edge_type_names.clone(),
            self.path_variable.clone(),
            self.graph_ctx.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);
        let input_stream = meter.input(self.input.execute(partition, context)?);

        Ok(meter.output(Box::pin(BindFixedPathStream {
            input: input_stream,
            node_variables: self.node_variables.clone(),
            edge_variables: self.edge_variables.clone(),
            edge_type_names: self.edge_type_names.clone(),
            path_variable: self.path_variable.clone(),
            schema: self.schema.clone(),
            graph_ctx: self.graph_ctx.clone(),
            pending: None,
        })))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// An in-flight [`EntityPropertyCache`] fetch and the batch waiting on it.
type PendingPrefetch = (
    Pin<Box<dyn std::future::Future<Output = DFResult<EntityPropertyCache>> + Send>>,
    RecordBatch,
);

/// Stream that synthesizes path structs from existing node/edge columns.
struct BindFixedPathStream {
    input: SendableRecordBatchStream,
    node_variables: Vec<String>,
    edge_variables: Vec<String>,
    /// See [`BindFixedPathExec::edge_type_names`].
    edge_type_names: Vec<Vec<String>>,
    path_variable: String,
    schema: SchemaRef,
    graph_ctx: Arc<GraphExecutionContext>,

    /// In-flight property pre-fetch for the batch being materialized. Path
    /// element structs carry user properties in a `properties` blob whose only
    /// synchronous accessor reads the L0 write buffers alone, so a flushed
    /// entity would come back with no properties. See
    /// [`super::common::EntityPropertyCache`].
    pending: Option<PendingPrefetch>,
}

impl BindFixedPathStream {
    /// The column holding `edge_var`'s eid. Internal tracking columns are named
    /// directly; user-named edge variables use the `{var}._eid` form.
    fn eid_column_name(edge_var: &str) -> String {
        if edge_var.starts_with("__eid_to_") {
            edge_var.to_string()
        } else {
            format!("{}._eid", edge_var)
        }
    }

    /// The entities this batch will materialize into path element structs.
    fn batch_entities(&self, batch: &RecordBatch) -> (Vec<Vid>, Vec<Eid>) {
        let mut vids = Vec::new();
        let mut eids = Vec::new();
        for row_idx in 0..batch.num_rows() {
            for node_var in &self.node_variables {
                if let Some(vid) = extract_column_value(
                    batch,
                    &format!("{}._vid", node_var),
                    row_idx,
                    |arr: &arrow_array::UInt64Array, i| Vid::from(arr.value(i)),
                ) {
                    vids.push(vid);
                }
            }
            for edge_var in &self.edge_variables {
                if let Some(eid) = extract_column_value(
                    batch,
                    &Self::eid_column_name(edge_var),
                    row_idx,
                    |arr: &arrow_array::UInt64Array, i| Eid::from(arr.value(i)),
                ) {
                    eids.push(eid);
                }
            }
        }
        (vids, eids)
    }

    fn process_batch(
        &self,
        batch: RecordBatch,
        prop_cache: Option<&EntityPropertyCache>,
    ) -> DFResult<RecordBatch> {
        let num_rows = batch.num_rows();
        let query_ctx = self.graph_ctx.query_context();
        let path_column = self.schema.index_of(&self.path_variable)?;
        let bound_paths = batch
            .column_by_name(&self.path_variable)
            .map(|column| as_paths(column.as_ref()))
            .transpose()?;

        // Build node and edge struct fields
        let node_struct_fields = super::common::node_struct_fields();
        let edge_struct_fields = super::common::edge_struct_fields();

        let mut nodes_builder = ListBuilder::new(StructBuilder::new(
            node_struct_fields,
            vec![
                Box::new(UInt64Builder::new()),
                Box::new(ListBuilder::new(StringBuilder::new())),
                Box::new(LargeBinaryBuilder::new()),
            ],
        ));
        let mut rels_builder = ListBuilder::new(StructBuilder::from_fields(
            edge_struct_fields,
            num_rows * self.edge_variables.len(),
        ));
        let mut path_validity = Vec::with_capacity(num_rows);

        for row_idx in 0..num_rows {
            // A path is NULL if a node or edge it needs is missing, or the path
            // it goes on from.
            let row_has_no_bound_path = bound_paths.is_some_and(|paths| paths.is_null(row_idx));
            let row_has_missing_node = self.node_variables.iter().any(|node_var| {
                let vid_col_name = format!("{}._vid", node_var);
                extract_column_value::<arrow_array::UInt64Array, u64>(
                    &batch,
                    &vid_col_name,
                    row_idx,
                    |arr, i| arr.value(i),
                )
                .is_none()
            });
            let row_has_missing_edge = self.edge_variables.iter().any(|edge_var| {
                let eid_col_name = Self::eid_column_name(edge_var);
                extract_column_value::<arrow_array::UInt64Array, u64>(
                    &batch,
                    &eid_col_name,
                    row_idx,
                    |arr, i| arr.value(i),
                )
                .is_none()
            });

            if row_has_no_bound_path || row_has_missing_node || row_has_missing_edge {
                nodes_builder.append(false);
                rels_builder.append(false);
                path_validity.push(false);
                continue;
            }

            let mut node_variables = self.node_variables.as_slice();
            if let Some(paths) = bound_paths
                && let Some((junction, rest)) = node_variables.split_first()
                && let Some(junction) = extract_column_value(
                    &batch,
                    &format!("{junction}._vid"),
                    row_idx,
                    |arr: &arrow_array::UInt64Array, i| Vid::from(arr.value(i)),
                )
            {
                append_bound_path(
                    paths,
                    row_idx,
                    junction,
                    &mut nodes_builder,
                    &mut rels_builder,
                )?;
                node_variables = rest;
            }

            // Add all nodes in path order
            for node_var in node_variables {
                let vid_col_name = format!("{}._vid", node_var);

                let vid: Option<Vid> = extract_column_value(
                    &batch,
                    &vid_col_name,
                    row_idx,
                    |arr: &arrow_array::UInt64Array, i| Vid::from(arr.value(i)),
                );

                // The operator that bound this node already emitted its
                // labels; the L0 chain inside the appender answers only for a
                // still-resident vertex, so without this a path over flushed
                // data reported every node as unlabelled.
                let labels_col = format!("{}._labels", node_var);
                let batch_labels = extract_column_value(
                    &batch,
                    &labels_col,
                    row_idx,
                    |arr: &arrow_array::ListArray, i| {
                        let values = arr.value(i);
                        values
                            .as_any()
                            .downcast_ref::<arrow_array::StringArray>()
                            .map(|s| {
                                (0..s.len())
                                    .filter(|j| !s.is_null(*j))
                                    .map(|j| s.value(j).to_string())
                                    .collect::<Vec<String>>()
                            })
                            .unwrap_or_default()
                    },
                );

                super::common::append_node_to_struct_optional_with_labels(
                    nodes_builder.values(),
                    vid,
                    &query_ctx,
                    prop_cache,
                    batch_labels,
                );
            }
            nodes_builder.append(true);

            // Add all edges in path order
            // Edge i connects node_variables[i] to node_variables[i+1]
            for (edge_idx, edge_var) in self.edge_variables.iter().enumerate() {
                // Internal tracking columns like __eid_to_b are the column name directly;
                // named edge variables use {var}._eid format
                let eid_col_name = Self::eid_column_name(edge_var);

                let eid: Option<Eid> = extract_column_value(
                    &batch,
                    &eid_col_name,
                    row_idx,
                    |arr: &arrow_array::UInt64Array, i| Eid::from(arr.value(i)),
                );

                // Try to get the edge type name from the batch column (populated by
                // GraphTraverseExec from the schema). This is the primary source;
                // L0 lookup is only a fallback for in-memory mutations.
                let batch_type_name: Option<String> = if !edge_var.starts_with("__eid_to_") {
                    let type_col_name = format!("{}._type", edge_var);
                    extract_column_value(
                        &batch,
                        &type_col_name,
                        row_idx,
                        |arr: &arrow_array::StringArray, i| arr.value(i).to_string(),
                    )
                } else {
                    None
                };

                // A relationship in a path must report its STORED (start -> end)
                // direction, even when the path traversed it backward (undirected
                // `-[r]-` or incoming `<-[r]-`). The L0 chain holds the stored
                // endpoints for in-memory edges; for flushed (L1-resident) edges
                // `resolve_stored_edge_endpoints` recovers the orientation via a
                // directed-outgoing adjacency probe, keyed by the edge type id
                // resolved from the batch `_type` column (falling back to the L0
                // type). The adjacent path-node columns supply the traversal
                // order, which is also the final fallback when the probe is
                // inconclusive.
                //
                // Deliberately not routed through `common::append_traversed_edge`
                // like the traversal operators are: this is a fixed-length path,
                // so the eid is an `Option` (an unmatched OPTIONAL binding), the
                // candidate type ids are derived from a *name* rather than given,
                // and the traversal endpoints may legitimately be 0 when a
                // `_vid` column is absent. Nothing but the shape is shared.
                //
                // The batch `_type` column is storage-backed, but it only exists
                // for a *named* relationship: an anonymous one is carried by a
                // bare `__eid_to_<target>` column with no sibling `_type`, which
                // is why `batch_type_name` is `None` above. That left the L0
                // chain as the only source, and it answers only for an edge that
                // is still resident — so `MATCH p = (a)-[:T]->()` reported an
                // empty relationship type for every flushed edge, declared or
                // schemaless alike. The adjacency probe below identifies the
                // type of a flushed edge as a by-product of locating it, which
                // is the missing third source; `resolve_stored_edge` reports it
                // rather than `resolve_stored_edge_endpoints`, which drops it.
                let adjacent = |idx: usize| {
                    self.node_variables
                        .get(idx)
                        .and_then(|nv| {
                            let col = format!("{}._vid", nv);
                            extract_column_value::<arrow_array::UInt64Array, u64>(
                                &batch,
                                &col,
                                row_idx,
                                |arr, i| arr.value(i),
                            )
                        })
                        .unwrap_or(0)
                };
                let traversal_src = adjacent(edge_idx);
                let traversal_dst = adjacent(edge_idx + 1);

                let served = eid.and_then(|e| prop_cache?.virtual_edge(e));
                let (src_vid, dst_vid, probed_type_id) = match (served, eid) {
                    // The store knows nothing of one that a plugin serves.
                    (Some(edge), _) => (edge.start.as_u64(), edge.end.as_u64(), None),
                    (None, Some(e)) => {
                        // `edge_type_id_unified`, not `edge_type_id_by_name`:
                        // the latter reads only the declared `edge_types` map,
                        // so an undeclared type resolved to no candidate at all
                        // and the orientation probe ran blind.
                        let edge_type_ids: Vec<u32> = batch_type_name
                            .as_deref()
                            .and_then(|name| {
                                self.graph_ctx
                                    .storage()
                                    .schema_manager()
                                    .schema()
                                    .edge_type_id_unified(name)
                            })
                            .or_else(|| {
                                uni_store::runtime::l0_visibility::get_edge_type(e, &query_ctx)
                                    .and_then(|name| {
                                        self.graph_ctx
                                            .storage()
                                            .schema_manager()
                                            .schema()
                                            .edge_type_id_unified(&name)
                                    })
                            })
                            .map(|id| vec![id])
                            .unwrap_or_default();
                        let resolved = self.graph_ctx.resolve_stored_edge(
                            e,
                            uni_common::core::id::Vid::from(traversal_src),
                            uni_common::core::id::Vid::from(traversal_dst),
                            &edge_type_ids,
                        );
                        (resolved.src, resolved.dst, resolved.type_id)
                    }
                    (None, None) => (traversal_src, traversal_dst, None),
                };

                // Batch column first, then the probe. The appender supplies the
                // L0 chain as the remaining source; the probe and the chain are
                // mutually exclusive (flushed versus resident), so their order
                // relative to each other cannot matter.
                //
                // The pattern's own type is the last resort, and it is used only
                // when the slot named exactly one — then every edge the slot
                // matched has that type by construction. It is what covers an
                // anonymous relationship over an *undeclared* type, whose
                // traversal is planned as a main-table scan by name and so warms
                // no adjacency for the probe to consult. Two or more
                // alternatives (`-[:A|:B]->`) stay unresolved rather than
                // guessing which one this edge was.
                let type_name = batch_type_name
                    .or_else(|| served.map(|edge| edge.type_name.clone()))
                    .or_else(|| {
                        probed_type_id.and_then(|id| {
                            self.graph_ctx
                                .storage()
                                .schema_manager()
                                .schema()
                                .edge_type_name_by_id_unified(id)
                        })
                    })
                    .or_else(|| match self.edge_type_names.get(edge_idx) {
                        Some(types) if types.len() == 1 => Some(types[0].clone()),
                        _ => None,
                    });

                super::common::append_edge_to_struct_optional_with(
                    rels_builder.values(),
                    eid,
                    src_vid,
                    dst_vid,
                    type_name,
                    &query_ctx,
                    prop_cache,
                );
            }
            rels_builder.append(true);
            path_validity.push(true);
        }

        let nodes_array = Arc::new(nodes_builder.finish()) as ArrayRef;
        let rels_array = Arc::new(rels_builder.finish()) as ArrayRef;

        let path_array =
            super::common::build_path_struct_array(nodes_array, rels_array, path_validity)?;

        let mut columns: Vec<ArrayRef> = batch.columns().to_vec();
        if bound_paths.is_some() {
            columns[path_column] = Arc::new(path_array);
        } else {
            columns.push(Arc::new(path_array));
        }

        RecordBatch::try_new(self.schema.clone(), columns).map_err(arrow_err)
    }
}

impl Stream for BindFixedPathStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if let Some((mut fut, batch)) = self.pending.take() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(cache)) => {
                        let result = self.process_batch(batch, Some(&cache));
                        return Poll::Ready(Some(result));
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
                    Poll::Pending => {
                        self.pending = Some((fut, batch));
                        return Poll::Pending;
                    }
                }
            }

            match self.input.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    let (vids, eids) = self.batch_entities(&batch);
                    let graph_ctx = self.graph_ctx.clone();
                    let fut = Box::pin(async move {
                        let query_ctx = graph_ctx.query_context();
                        EntityPropertyCache::prefetch(&graph_ctx, &query_ctx, &vids, &eids).await
                    });
                    self.pending = Some((fut, batch));
                    // Continue the loop to poll the freshly created future.
                }
                other => return other,
            }
        }
    }
}

impl RecordBatchStream for BindFixedPathStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}
