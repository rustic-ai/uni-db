// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Common helpers shared across graph execution plan implementations.
//!
//! This module provides shared utilities to reduce code duplication across
//! the df_graph module's execution plan implementations.

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::array::Array;
use datafusion::common::Result as DFResult;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning};
use datafusion::physical_plan::PlanProperties;
use datafusion::prelude::SessionContext;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use uni_common::Value;
use uni_common::core::id::{Eid, Vid};
use uni_common::core::schema::Schema as UniSchema;
use uni_cypher::ast::{BinaryOp, CypherLiteral, Expr};
use uni_store::storage::direction::Direction;
use uni_store::storage::manager::StorageManager;

use super::GraphExecutionContext;
use super::procedure_call::map_yield_to_canonical;
use super::unwind::{arrow_to_json_value, batch_cell_value};
use crate::query::df_graph::MutationContext;
use crate::query::executor::procedure::ProcedureRegistry;

/// Replace any interned-value handle in `batches` with its self-contained
/// encoding.
///
/// A handle is only meaningful while the query scope that registered it is
/// alive, and a plan's output outlives that scope: the planner that owns it is
/// dropped when the batches are returned. So the edge of a plan is where handles
/// stop, the statement's and a sub-plan's alike.
///
/// Cheap when there is nothing to do — a column with no handle in it is passed
/// through by `Arc` rather than rebuilt — and it operates on the *final* row
/// count, not the intermediate fan-out the interning existed to protect.
///
/// # Errors
///
/// If a handle can no longer be resolved, which means its scope ended early.
pub(crate) fn materialize_handles_in_batches(batches: &mut [RecordBatch]) -> DFResult<()> {
    for batch in batches.iter_mut() {
        let mut columns = batch.columns().to_vec();
        let mut replaced = false;
        for column in &mut columns {
            if let Some(whole) = uni_plugin::handles::materialize_array(column)? {
                *column = whole;
                replaced = true;
            }
        }
        if replaced {
            *batch = RecordBatch::try_new(batch.schema(), columns).map_err(arrow_err)?;
        }
    }
    Ok(())
}

use crate::query::df_planner::HybridPhysicalPlanner;
use crate::query::executor::core::{OperatorStats, collect_plan_metrics};
use crate::query::planner::LogicalPlan;

/// Convert an `ArrowError` into a `DataFusionError`.
///
/// Wraps the Arrow-level error into DataFusion's `ArrowError` variant. Use this
/// with `.map_err(arrow_err)` when calling raw Arrow compute kernels from
/// DataFusion execution plans.
pub fn arrow_err(e: arrow::error::ArrowError) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::ArrowError(Box::new(e), None)
}

/// Convert an error raised under a physical operator into a `DataFusionError`.
///
/// `DataFusionError::Execution` with the error's text, unless the error
/// carries a typed engine error (a writer's constraint violation, an option
/// refusal), which is kept as the source so the API reports its `UniError`
/// variant (see [`crate::typed_error`]).
pub(crate) fn exec_err<E>(e: E) -> datafusion::error::DataFusionError
where
    E: std::fmt::Display + Send + Sync + 'static,
{
    crate::typed_error::df_error(e)
}

/// Check a query's cancellation token and deadline.
///
/// Shared body behind `GraphExecutionContext::check_timeout` and
/// `QueryProcedureHost::check_timeout`, which carry the same two fields.
///
/// # Errors
///
/// Returns an error if the token has been cancelled or the deadline has passed.
pub(crate) fn check_deadline(
    token: Option<&tokio_util::sync::CancellationToken>,
    deadline: Option<std::time::Instant>,
) -> anyhow::Result<()> {
    if let Some(token) = token
        && token.is_cancelled()
    {
        return Err(anyhow::anyhow!("Query cancelled"));
    }
    if let Some(deadline) = deadline
        && std::time::Instant::now() > deadline
    {
        return Err(anyhow::anyhow!("Query timed out"));
    }
    Ok(())
}

/// Block on `fut` from a synchronous context without touching the caller's runtime.
///
/// Physical operators run inside a DataFusion stream `poll_next`, so they cannot
/// `block_on` the ambient runtime. This drives the future on a scoped thread
/// through the process-wide runtime and translates both runtime creation
/// failures and thread panics into `DataFusionError::Execution`.
///
/// It must not build a runtime per call: storage state first created during
/// the call (Lance's index readers and their I/O loop) is cached beyond it, and
/// is bound to the runtime that created it (#290).
///
/// `what` names the operation for the error messages (`"{what} failed: {e}"` and
/// `"{what} thread panicked"`).
///
/// # Errors
///
/// Returns an error if the runtime cannot be built, the future fails, or the
/// worker thread panics.
pub(crate) fn block_on_scoped<T, F>(what: &str, fut: F) -> DFResult<T>
where
    T: Send,
    F: std::future::Future<Output = anyhow::Result<T>> + Send,
{
    use uni_store::runtime::io_runtime::{BridgeError, block_on_io_runtime};

    match block_on_io_runtime(fut) {
        Ok(r) => r.map_err(|e| crate::typed_error::df_error_with(format!("{what} failed: {e}"), e)),
        Err(BridgeError::Runtime(e)) => Err(crate::typed_error::df_error_with(
            format!("Runtime creation failed: {e}"),
            e,
        )),
        Err(BridgeError::Panicked) => Err(datafusion::error::DataFusionError::Execution(format!(
            "{what} thread panicked"
        ))),
    }
}

/// Tracks how much *distinct* memory a set of `RecordBatch`es holds.
///
/// # Why identity, not arithmetic
///
/// Neither of Arrow's own size functions answers the question a memory
/// reservation asks. `get_array_memory_size` reports the full capacity of every
/// buffer an array points into, so batches that share buffers each report the
/// whole parent and summing them multiplies the same bytes once per batch.
/// `get_slice_memory_size` narrows an array to its own window but does not push
/// that window down into nested children, so it is only right for flat types.
///
/// All three were measured on the same input — a `MATCH (a:Src), (b:Dst) CREATE
/// (a)-[:E]->(b)` whose join emits **one row per batch**:
///
/// | measure | per one-row batch | 10 000 rows |
/// |---|---|---|
/// | `get_array_memory_size` | 3 256 057 B | ~32 GB claimed |
/// | `get_slice_memory_size` | 420 185 B | ~4 GB claimed |
/// | ...with struct children re-sliced | 420 185 B | unchanged — the residue is a `List(Utf8)` child Arrow does not narrow either |
/// | distinct buffers (this) | ~420 KB once, then ~0 | a few MB |
///
/// The first two both exhausted a 1 GiB pool on ten thousand rows. The tell was
/// that the figure did not move when the row count was cut by four: a charge
/// that ignores its input is not measuring it.
///
/// Keying on `Buffer::data_ptr` — the allocation, not the array's view into it —
/// makes the shared case cost what it actually costs: the first batch to touch
/// a buffer pays for it, and every later batch sharing it pays nothing.
///
/// # When *not* to use this
///
/// Only accumulation needs it. An operator that holds **one** batch at a time
/// and `try_resize`s to its size is already right with `get_array_memory_size`,
/// and should stay that way: holding a one-row slice of a large buffer really
/// does keep that whole allocation resident, so the parent's capacity is the
/// honest charge rather than an over-count. The defect is specific to adding
/// those figures up across batches that share.
pub(crate) struct BatchFootprint {
    /// Allocation start addresses already charged.
    seen: std::collections::HashSet<usize>,
    /// A clone of every buffer counted, purely to keep it alive.
    ///
    /// Without this the address key is unsound: free an array and the allocator
    /// hands the same address back for the next one, which then matches a stale
    /// entry and is charged nothing. That is not hypothetical — it is what the
    /// `unshared_batches_are_each_charged` control caught, which reported ten
    /// independent 1 000-row arrays as **36 772 bytes** because each was dropped
    /// before the next was built.
    ///
    /// Holding an `Arc` bump per distinct buffer makes the invariant structural
    /// instead of a comment: an address in `seen` cannot be recycled while the
    /// footprint that recorded it is alive. The footprints here are locals that
    /// live for one collection loop, so this pins nothing for long.
    keepalive: Vec<arrow::buffer::Buffer>,
}

impl BatchFootprint {
    pub(crate) fn new() -> Self {
        Self {
            seen: std::collections::HashSet::new(),
            keepalive: Vec::new(),
        }
    }

    /// Bytes `batch` adds beyond everything already counted.
    pub(crate) fn add(&mut self, batch: &RecordBatch) -> usize {
        batch
            .columns()
            .iter()
            .map(|c| self.add_data(&c.to_data()))
            .sum()
    }

    /// Bytes these columns add beyond everything already counted.
    ///
    /// The batch-shaped [`add`](Self::add) with the batch taken apart, for
    /// columns held on their own rather than inside a `RecordBatch`.
    pub(crate) fn add_arrays(&mut self, arrays: &[ArrayRef]) -> usize {
        arrays.iter().map(|c| self.add_data(&c.to_data())).sum()
    }

    fn add_data(&mut self, data: &arrow::array::ArrayData) -> usize {
        let mut bytes = 0;
        for buf in data.buffers() {
            if self.seen.insert(buf.data_ptr().as_ptr() as usize) {
                bytes += buf.capacity();
                self.keepalive.push(buf.clone());
            }
        }
        if let Some(nulls) = data.nulls() {
            let buf = nulls.buffer();
            if self.seen.insert(buf.data_ptr().as_ptr() as usize) {
                bytes += buf.capacity();
                self.keepalive.push(buf.clone());
            }
        }
        for child in data.child_data() {
            bytes += self.add_data(child);
        }
        bytes
    }
}

/// What one `RecordBatch` costs on its own, sharing nothing.
pub(crate) fn batch_bytes(batch: &RecordBatch) -> usize {
    BatchFootprint::new().add(batch)
}

/// Bytes of repeated input columns after which an operator closes a batch.
///
/// A batch is otherwise closed at the session's batch size, 8192 rows. A column
/// of 256 KiB values that something above reads made that one 2 GiB batch. Small
/// rows never reach this first.
pub(crate) const CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// Bytes `array` refers to, not those of the buffers it is a slice of.
///
/// 0 for a layout Arrow cannot measure: such a column does not close a batch.
pub(crate) fn slice_bytes(array: &arrow_array::ArrayRef) -> usize {
    arrow_array::Array::to_data(array)
        .get_slice_memory_size()
        .unwrap_or(0)
}

/// Register a memory-pool consumer for one operator instance (#261).
///
/// The name reaches the user verbatim in a `ResourcesExhausted` message, and
/// that is the whole point of it: an operator that reserves anonymously refuses
/// a query without saying which part of the plan could not fit, and the tests
/// that guard these reservations discriminate on exactly this string. Keep it
/// the operator's type name.
pub(crate) fn operator_reservation(
    name: &str,
    partition: usize,
    context: &datafusion::execution::TaskContext,
) -> datafusion::execution::memory_pool::MemoryReservation {
    datafusion::execution::memory_pool::MemoryConsumer::new(format!("{name}[{partition}]"))
        .register(context.memory_pool())
}

/// Drain a stream into a `Vec<RecordBatch>`, charging the pool as it grows.
///
/// This replaces `stream.try_collect().await?` at every eager barrier in
/// `df_graph` (#261). The difference is not cosmetic: `try_collect` resolves
/// only once the whole input is already resident, so a budget checked after it
/// records a peak that has already happened, while charging batch by batch
/// refuses at the point the budget is actually crossed.
///
/// The caller owns the returned batches and the reservation that covers them;
/// releasing is the caller's business, because only the caller knows when they
/// stop being its own.
pub(crate) async fn collect_accounted(
    mut stream: datafusion::execution::SendableRecordBatchStream,
    reservation: &mut datafusion::execution::memory_pool::MemoryReservation,
) -> DFResult<Vec<RecordBatch>> {
    use futures::StreamExt;
    let mut batches = Vec::new();
    // One footprint across the whole collection: batches from the same producer
    // routinely share buffers, and charging each in isolation would bill the
    // same allocation once per batch.
    let mut footprint = BatchFootprint::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        reservation.try_grow(footprint.add(&batch))?;
        batches.push(batch);
    }
    Ok(batches)
}

/// Concatenate accounted batches into one, charging the combined copy.
///
/// `concat_batches` holds the parts and the whole at once — which #261 names as
/// one of the recurring shapes — so the combined batch is charged *before* it
/// exists and the parts are released only after it does. Doing it the other way
/// round would let a concatenation that does not fit succeed, because the
/// ceiling would be measured against a budget the parts had already vacated.
pub(crate) fn concat_accounted(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    reservation: &mut datafusion::execution::memory_pool::MemoryReservation,
) -> DFResult<RecordBatch> {
    let mut footprint = BatchFootprint::new();
    let parts: usize = batches.iter().map(|b| footprint.add(b)).sum();
    reservation.try_grow(parts)?;
    let combined = arrow::compute::concat_batches(schema, batches.iter()).map_err(arrow_err)?;
    drop(batches);
    reservation.shrink(parts);
    Ok(combined)
}

/// Compute standard plan properties for graph operators.
///
/// All graph operators use the same plan properties:
/// - Unknown partitioning with 1 partition
/// - Incremental emission type
/// - Bounded execution
pub fn compute_plan_properties(schema: SchemaRef) -> Arc<PlanProperties> {
    Arc::new(PlanProperties::new(
        EquivalenceProperties::new(schema),
        Partitioning::UnknownPartitioning(1),
        datafusion::physical_plan::execution_plan::EmissionType::Incremental,
        datafusion::physical_plan::execution_plan::Boundedness::Bounded,
    ))
}

/// Return the Arrow `DataType` for `_labels` columns: `List<Utf8>`.
///
/// This is used across scan, traverse, bind, and other modules whenever a
/// `_labels` field needs to be declared in a schema. Centralizing the
/// definition avoids divergence and reduces boilerplate.
pub fn labels_data_type() -> DataType {
    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
}

/// Extract a `UInt64Array` of vertex/edge IDs from an Arrow column.
///
/// Accepts both `UInt64` (native VID type) and `Int64` (from parameter
/// injection where `arrow_to_json_value` round-trips through `Value::Int`).
/// For `Int64` columns the values are cast to `UInt64`.
///
/// # Errors
///
/// Returns a `DataFusionError::Execution` if the column is neither `UInt64`
/// nor `Int64`.
pub fn column_as_vid_array(
    col: &dyn arrow_array::Array,
) -> datafusion::error::Result<std::borrow::Cow<'_, arrow_array::UInt64Array>> {
    use arrow_array::{Int64Array, StructArray, UInt64Array};
    use arrow_schema::DataType;

    if let Some(arr) = col.as_any().downcast_ref::<UInt64Array>() {
        return Ok(std::borrow::Cow::Borrowed(arr));
    }

    if let Some(arr) = col.as_any().downcast_ref::<Int64Array>() {
        let cast: UInt64Array = arr.iter().map(|v| v.map(|i| i as u64)).collect();
        return Ok(std::borrow::Cow::Owned(cast));
    }

    // Support entity-struct aliases (e.g., WITH coalesce(b, c) AS x) where
    // traversal inputs may provide the source as a Struct with an "_vid" field.
    if let Some(arr) = col.as_any().downcast_ref::<StructArray>()
        && let DataType::Struct(fields) = arr.data_type()
        && let Some((vid_idx, _)) = fields.find("_vid")
    {
        let vids = column_as_vid_array(arr.column(vid_idx).as_ref())?;
        // A null entity is marked on the struct; its `_vid` child still holds a
        // placeholder 0. Without the parent's nulls a null node read as the
        // vertex 0, and a traversal from it walked that vertex's edges.
        let nulls = arrow::buffer::NullBuffer::union(arr.nulls(), vids.nulls());
        return Ok(std::borrow::Cow::Owned(UInt64Array::new(
            vids.values().clone(),
            nulls,
        )));
    }

    // Support CypherValue-encoded Node values in LargeBinary columns
    // (e.g., from list comprehension loop variables over node collections)
    if let Some(arr) = col.as_any().downcast_ref::<arrow_array::LargeBinaryArray>() {
        let vids = vids_from_large_binary(arr)?;
        return Ok(std::borrow::Cow::Owned(vids));
    }

    // OPTIONAL MATCH can produce all-null columns with Arrow Null type
    if *col.data_type() == DataType::Null {
        let vids: UInt64Array = (0..col.len()).map(|_| None::<u64>).collect();
        return Ok(std::borrow::Cow::Owned(vids));
    }

    Err(datafusion::error::DataFusionError::Execution(format!(
        "VID column has type {:?}, expected UInt64 or Int64",
        col.data_type()
    )))
}

/// The edge ids earlier elements of a MATCH pattern bound, per row.
///
/// A fixed hop publishes one id per row (`r._eid`, `__eid_to_<var>`); a
/// variable-length hop publishes the list of edges it walked (its step
/// variable, `List<Edge>`). Relationship uniqueness excludes both.
pub struct UsedEdgeIds<'a> {
    flat: Vec<&'a arrow_array::UInt64Array>,
    lists: Vec<(&'a arrow_array::ListArray, &'a arrow_array::UInt64Array)>,
}

impl UsedEdgeIds<'_> {
    /// The edge ids bound on `row`, in no particular order.
    pub fn for_row(&self, row: usize) -> impl Iterator<Item = u64> + '_ {
        let flat = self
            .flat
            .iter()
            .filter(move |arr| !arr.is_null(row))
            .map(move |arr| arr.value(row));
        let listed = self
            .lists
            .iter()
            .filter(move |(list, _)| !list.is_null(row))
            .flat_map(move |(list, eids)| {
                let offsets = list.value_offsets();
                let (from, to) = (offsets[row] as usize, offsets[row + 1] as usize);
                (from..to)
                    .filter(|&i| !eids.is_null(i))
                    .map(|i| eids.value(i))
            });
        flat.chain(listed)
    }
}

/// Reads the relationship-uniqueness columns `used_edge_columns` of `batch`.
///
/// # Errors
///
/// Fails when a column is missing or is neither `UInt64` nor a list of edge
/// structs: proceeding would silently allow an edge to be reused.
pub fn used_edge_id_arrays<'a>(
    batch: &'a arrow_array::RecordBatch,
    used_edge_columns: &[String],
) -> datafusion::error::Result<UsedEdgeIds<'a>> {
    let columns = batch.schema();
    let mut used = UsedEdgeIds {
        flat: Vec::new(),
        lists: Vec::new(),
    };
    for col in used_edge_columns {
        let column = batch.column_by_name(col).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!(
                "relationship-uniqueness column '{col}' is missing from the traversal input \
                 (columns: {:?}); proceeding would silently allow an edge to be reused",
                columns
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect::<Vec<_>>()
            ))
        })?;
        if let Some(flat) = column.as_any().downcast_ref::<arrow_array::UInt64Array>() {
            used.flat.push(flat);
            continue;
        }
        let eids = column
            .as_any()
            .downcast_ref::<arrow_array::ListArray>()
            .and_then(|list| {
                let edges = list
                    .values()
                    .as_any()
                    .downcast_ref::<arrow_array::StructArray>()?;
                let eids = edges
                    .column_by_name("_eid")?
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()?;
                Some((list, eids))
            })
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(format!(
                    "relationship-uniqueness column '{col}' has type {:?}, expected UInt64 \
                     or a list of edges; proceeding would silently allow an edge to be reused",
                    column.data_type()
                ))
            })?;
        used.lists.push(eids);
    }
    Ok(used)
}

/// `rows` without the columns `unread` covers.
///
/// An operator that copies its input's columns into several rows drops them
/// itself, before the copy; above any other operator this is a projection. When
/// nothing is left, one constant column stays to count the rows by: operators
/// that build batches column by column have no other way to.
pub(crate) fn drop_columns(
    rows: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    unread: &crate::query::planner::UnreadColumns,
) -> anyhow::Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
    use super::{apply::GraphApplyExec, unwind::GraphUnwindExec};
    use datafusion::physical_expr::expressions::{Column, lit};
    use datafusion::physical_plan::PhysicalExpr;
    use datafusion::physical_plan::projection::ProjectionExec;

    let schema = rows.schema();
    let mut kept: Vec<(Arc<dyn PhysicalExpr>, String)> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !unread.covers(field.name()))
        .map(|(index, field)| {
            let column = Arc::new(Column::new(field.name(), index)) as Arc<dyn PhysicalExpr>;
            (column, field.name().clone())
        })
        .collect();
    if kept.len() == schema.fields().len() {
        return Ok(rows);
    }
    crate::query::planner::count_unread_column_drop();
    if let Some(unwind) = rows.downcast_ref::<GraphUnwindExec>()
        && let Some(narrowed) = unwind.without_columns(unread)
    {
        return Ok(Arc::new(narrowed));
    }
    if let Some(apply) = rows.downcast_ref::<GraphApplyExec>()
        && let Some(narrowed) = apply.without_columns(unread)
    {
        return Ok(Arc::new(narrowed));
    }
    if kept.is_empty() {
        let first = unread.variables().next().unwrap_or_default();
        kept.push((lit(true), format!("__row_of_{first}")));
    }
    Ok(Arc::new(ProjectionExec::try_new(kept, rows)?))
}

/// The outer columns that expressions hidden from `children()` read, as
/// `Column`s against `outer`.
///
/// A comprehension, quantifier or `reduce` compiles its body against the outer
/// schema plus its own variables, and keeps the body out of `children()`
/// because DataFusion would misread the inner columns. But DataFusion also
/// uses `children()` to decide which columns an expression needs: `CASE`
/// projects each batch down to the columns its branches reference (and
/// renumbers them) before evaluating a branch. A body it cannot see then read
/// a batch without its columns, or with them at other positions — an error, or
/// the wrong column read silently. Exposing these references as extra children
/// makes DataFusion keep them; [`realign_by_name`] puts them back where the
/// body expects them.
pub fn outer_column_refs(
    hidden: &[&Arc<dyn datafusion::physical_plan::PhysicalExpr>],
    outer: &arrow_schema::Schema,
    inner_names: &[&str],
) -> Vec<Arc<dyn datafusion::physical_plan::PhysicalExpr>> {
    use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion::physical_expr::expressions::{Column, Literal};

    let mut indices = std::collections::BTreeSet::new();
    let mut opaque = false;
    for expr in hidden {
        let _ = expr.apply(|e| {
            // `EXISTS`, a pattern predicate and a subquery comprehension read
            // the batch by name and have no children to say what.
            opaque |= e.children().is_empty() && !e.is::<Column>() && !e.is::<Literal>();
            if let Some(col) = e.downcast_ref::<Column>()
                && col.index() < outer.fields().len()
                && outer.field(col.index()).name() == col.name()
                && !inner_names.contains(&col.name())
            {
                indices.insert(col.index());
            }
            Ok(TreeNodeRecursion::Continue)
        });
    }
    if opaque {
        indices.extend(
            (0..outer.fields().len())
                .filter(|&index| !inner_names.contains(&outer.field(index).name().as_str())),
        );
    }
    indices
        .into_iter()
        .map(|idx| {
            Arc::new(Column::new(outer.field(idx).name(), idx))
                as Arc<dyn datafusion::physical_plan::PhysicalExpr>
        })
        .collect()
}

/// Renames the columns that belong to a variable `name` of the outer row.
///
/// A node or relationship is spread over `n._vid`, `n.t` and the like. Where a
/// loop variable takes over the name, those columns must go with it: they
/// stayed, so `MATCH (n:Doc) RETURN [n IN [{t: 1}] | n.t]` read the outer
/// `n.t`. The columns keep their place, which the executors rely on.
pub(crate) fn hide_columns_of(fields: &mut [arrow_schema::FieldRef], name: &str) {
    for field in fields {
        if let Some(rest) = field
            .name()
            .strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('.'))
        {
            let hidden = format!("__hidden_{name}:{rest}");
            *field = std::sync::Arc::new(field.as_ref().clone().with_name(hidden));
        }
    }
}

/// The columns of `batch` with row `indices[i]` at position `i`, for the rows a
/// list's elements or a pattern's matches are evaluated against.
///
/// Only the columns `outer_refs` names (see [`outer_column_refs`]) are copied.
/// Copying all of them made `[x IN xs | x]` cost every other column of the row
/// once per element (#373). The rest keep their place with NULLs, or with empty
/// values where NULL is not allowed.
pub(crate) fn repeat_outer_columns(
    batch: &arrow_array::RecordBatch,
    indices: &arrow_array::UInt32Array,
    outer_refs: &[Arc<dyn datafusion::physical_plan::PhysicalExpr>],
) -> datafusion::error::Result<Vec<arrow_array::ArrayRef>> {
    use datafusion::physical_expr::expressions::Column;

    // By name: a projection above may have renumbered the references, and
    // `batch` is back in the compiled layout.
    let read: std::collections::HashSet<&str> = outer_refs
        .iter()
        .filter_map(|expr| expr.downcast_ref::<Column>())
        .map(Column::name)
        .collect();
    let rows = arrow_array::Array::len(indices);
    batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, column)| {
            let data_type = field.data_type();
            // As cheap to copy as to blank out.
            if !read.contains(field.name().as_str()) && !data_type.is_primitive() {
                if field.is_nullable() {
                    return Ok(arrow_array::new_null_array(data_type, rows));
                }
                if let Ok(empty) = datafusion::scalar::ScalarValue::new_default(data_type) {
                    return empty.to_array_of_size(rows);
                }
            }
            arrow::compute::take(column, indices, None)
                .map_err(|e| crate::typed_error::df_error_with(format!("Take failed: {e}"), e))
        })
        .collect()
}

/// `batch` laid out as `schema`, matching columns by name.
///
/// The inverse of a projection such as `CASE`'s (see [`outer_column_refs`]):
/// a column the batch lacks is not read by anything evaluated against the
/// result, and is filled with NULLs. Returns the batch unchanged when it is
/// already laid out as `schema`.
pub fn realign_by_name(
    batch: &arrow_array::RecordBatch,
    schema: &arrow_schema::Schema,
) -> datafusion::error::Result<arrow_array::RecordBatch> {
    let same = batch.num_columns() == schema.fields().len()
        && batch
            .schema()
            .fields()
            .iter()
            .zip(schema.fields())
            .all(|(a, b)| a.name() == b.name());
    if same {
        return Ok(batch.clone());
    }
    let rows = batch.num_rows();
    let (fields, columns): (Vec<Field>, Vec<arrow_array::ArrayRef>) = schema
        .fields()
        .iter()
        .map(|field| {
            let column = batch
                .column_by_name(field.name())
                .cloned()
                .unwrap_or_else(|| arrow_array::new_null_array(field.data_type(), rows));
            (
                Field::new(field.name(), column.data_type().clone(), true),
                column,
            )
        })
        .unzip();
    arrow_array::RecordBatch::try_new_with_options(
        Arc::new(arrow_schema::Schema::new(fields)),
        columns,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(arrow_err)
}

/// The ids of the nodes in a column of CypherValue-encoded values, null for a
/// null.
///
/// # Errors
///
/// An element that does not decode, or that is not a node: a null id means
/// "no entity here", and a map or number standing where a pattern needs a
/// node is not the vertex it spells.
fn vids_from_large_binary(
    arr: &arrow_array::LargeBinaryArray,
) -> DFResult<arrow_array::UInt64Array> {
    use uni_common::cypher_value_codec;

    (0..arr.len())
        .map(|i| {
            if arr.is_null(i) {
                return Ok(None);
            }
            let value = cypher_value_codec::decode(arr.value(i)).map_err(|e| {
                datafusion::error::DataFusionError::Execution(format!(
                    "an entity column's value failed to decode: {e}"
                ))
            })?;
            match value {
                Value::Node(node) => Ok(Some(node.vid.as_u64())),
                Value::Null => Ok(None),
                _ => Err(not_a_node()),
            }
        })
        .collect()
}

/// The error of a pattern whose variable holds something other than a node.
pub(crate) fn not_a_node() -> datafusion::error::DataFusionError {
    crate::typed_error::df_error(uni_common::UniError::Type {
        expected: "a node bound to the variable of a pattern".to_owned(),
        actual: "another value".to_owned(),
    })
}

/// The ids of the nodes `name` is bound to: its identity column
/// `{name}._vid`, or the bare column holding the nodes themselves.
///
/// `column` is the identity column's name. `None` when the batch has neither.
///
/// # Errors
///
/// When the bare column holds anything but nodes. A number is not a node's id
/// there: `UNWIND [1, 2] AS n` with a pattern for `n` matched vertices 1 and 2.
pub(crate) fn bound_node_vids<'b>(
    batch: &'b RecordBatch,
    column: &str,
) -> DFResult<Option<std::borrow::Cow<'b, arrow_array::UInt64Array>>> {
    if let Some(ids) = batch.column_by_name(column) {
        return column_as_vid_array(ids.as_ref()).map(Some);
    }
    let Some(nodes) = column
        .strip_suffix("._vid")
        .and_then(|name| batch.column_by_name(name))
    else {
        return Ok(None);
    };
    match nodes.data_type() {
        DataType::Struct(_) | DataType::LargeBinary => {
            column_as_vid_array(nodes.as_ref()).map(Some)
        }
        _ if nodes.null_count() == nodes.len() => Ok(Some(std::borrow::Cow::Owned(
            arrow_array::UInt64Array::new_null(nodes.len()),
        ))),
        _ => Err(not_a_node()),
    }
}

/// Extract VIDs from a column of CypherValue-encoded Node values.
///
/// Takes a `LargeBinary` array where each element is a CypherValue-encoded
/// value and extracts VIDs from Node values.
pub fn extract_vids_from_cypher_value_column(col: &dyn Array) -> DFResult<arrow_array::ArrayRef> {
    let binary_col = col
        .as_any()
        .downcast_ref::<arrow_array::LargeBinaryArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "extract_vids_from_cypher_value_column: expected LargeBinary column".to_string(),
            )
        })?;
    Ok(Arc::new(vids_from_large_binary(binary_col)?) as arrow_array::ArrayRef)
}

/// Extract a typed value from a column at a given row index.
///
/// Looks up `col_name` in the batch schema, downcasts to `T`, and applies
/// `extract_fn` if the value is valid. Returns `None` if the column is missing,
/// the downcast fails, or the value is null.
pub(crate) fn extract_column_value<T: arrow_array::Array + 'static, R>(
    batch: &RecordBatch,
    col_name: &str,
    row_idx: usize,
    extract_fn: impl FnOnce(&T, usize) -> R,
) -> Option<R> {
    let (idx, _) = batch.schema().column_with_name(col_name)?;
    let col = batch.column(idx);
    let arr = col.as_any().downcast_ref::<T>()?;
    if arr.is_valid(row_idx) {
        Some(extract_fn(arr, row_idx))
    } else {
        None
    }
}

/// Build the standard node struct fields for path structures.
///
/// Used when materializing path objects containing nodes.
/// Fields: `_vid`, `_labels`, `properties`
pub fn node_struct_fields() -> arrow_schema::Fields {
    arrow_schema::Fields::from(vec![
        Field::new("_vid", DataType::UInt64, false),
        Field::new("_labels", labels_data_type(), true),
        Field::new("properties", DataType::LargeBinary, true),
    ])
}

/// Build the standard edge struct fields for path structures.
///
/// Used when materializing path objects containing edges.
/// Fields: `_eid`, `_type_name`, `_src`, `_dst`, `properties`
pub fn edge_struct_fields() -> arrow_schema::Fields {
    arrow_schema::Fields::from(vec![
        Field::new("_eid", DataType::UInt64, false),
        Field::new("_type_name", DataType::Utf8, false),
        Field::new("_src", DataType::UInt64, false),
        Field::new("_dst", DataType::UInt64, false),
        Field::new("properties", DataType::LargeBinary, true),
    ])
}

/// Encode a properties HashMap to CypherValue bytes for LargeBinary columns.
///
/// Used when materializing path properties that need to be stored in LargeBinary
/// columns. Converts the HashMap into a `Value::Map` and encodes it using the
/// CypherValue codec.
pub fn encode_props_to_cv(props: &std::collections::HashMap<String, uni_common::Value>) -> Vec<u8> {
    let val = uni_common::Value::Map(props.clone());
    uni_common::cypher_value_codec::encode(&val)
}

/// Build edge list field for schema with given step variable name.
///
/// Creates a list of edge structs for the relationship variable in VLP patterns.
/// For example, `r` in `MATCH (a)-[r*1..3]->(b)` gets a `List<EdgeStruct>`.
pub fn build_edge_list_field(step_var: &str) -> Field {
    let edge_item = Field::new("item", DataType::Struct(edge_struct_fields()), true);
    // Field must be nullable to support OPTIONAL MATCH unmatched (r = NULL)
    Field::new(step_var, DataType::List(Arc::new(edge_item)), true)
}

/// Build node list field for schema with given variable name.
///
/// Creates a list of node structs for a GQL group variable bound inside a
/// quantified path pattern — the node counterpart of [`build_edge_list_field`].
/// The element layout is [`node_struct_fields`], which is what lets the result
/// normalizer recognise the elements as nodes.
pub fn build_node_list_field(var: &str) -> Field {
    let node_item = Field::new("item", DataType::Struct(node_struct_fields()), true);
    // Nullable to support OPTIONAL MATCH with no match.
    Field::new(var, DataType::List(Arc::new(node_item)), true)
}

/// Build path struct field for schema with given path variable name.
///
/// Creates a struct field with `nodes` and `relationships` lists.
pub fn build_path_struct_field(path_var: &str) -> Field {
    let node_item = Field::new("item", DataType::Struct(node_struct_fields()), true);
    let nodes_field = Field::new("nodes", DataType::List(Arc::new(node_item)), true);

    let edge_item = Field::new("item", DataType::Struct(edge_struct_fields()), true);
    let relationships_field =
        Field::new("relationships", DataType::List(Arc::new(edge_item)), true);

    Field::new(
        path_var,
        DataType::Struct(arrow_schema::Fields::from(vec![
            nodes_field,
            relationships_field,
        ])),
        true,
    )
}

/// Extend an input schema with a path struct field.
///
/// Clones the fields from `input_schema` and appends a path struct field
/// using [`build_path_struct_field`].
pub fn extend_schema_with_path(input_schema: SchemaRef, path_variable: &str) -> SchemaRef {
    let mut fields: Vec<Arc<Field>> = input_schema.fields().to_vec();
    fields.push(Arc::new(build_path_struct_field(path_variable)));
    Arc::new(Schema::new(fields))
}

/// Build a path struct array from nodes and relationships list arrays.
///
/// Combines the nodes and relationships arrays into a single `StructArray` with
/// the standard path structure (`nodes`, `relationships`), applying the given
/// validity mask.
pub fn build_path_struct_array(
    nodes_array: ArrayRef,
    rels_array: ArrayRef,
    path_validity: Vec<bool>,
) -> DFResult<arrow_array::StructArray> {
    Ok(arrow_array::StructArray::try_new(
        arrow_schema::Fields::from(vec![
            Arc::new(Field::new("nodes", nodes_array.data_type().clone(), true)),
            Arc::new(Field::new(
                "relationships",
                rels_array.data_type().clone(),
                true,
            )),
        ]),
        vec![nodes_array, rels_array],
        Some(arrow::buffer::NullBuffer::from(path_validity)),
    )?)
}

/// Create a `ListBuilder<StructBuilder>` for building edge list arrays.
///
/// Used when materializing edge lists for step variables (`r` in `[r*1..3]`)
/// and path relationship arrays. Returns a builder whose struct fields match
/// `edge_struct_fields()`.
pub fn new_edge_list_builder()
-> arrow_array::builder::ListBuilder<arrow_array::builder::StructBuilder> {
    use arrow_array::builder::{LargeBinaryBuilder, StringBuilder, StructBuilder, UInt64Builder};
    arrow_array::builder::ListBuilder::new(StructBuilder::new(
        edge_struct_fields(),
        vec![
            Box::new(UInt64Builder::new()),
            Box::new(StringBuilder::new()),
            Box::new(UInt64Builder::new()),
            Box::new(UInt64Builder::new()),
            Box::new(LargeBinaryBuilder::new()),
        ],
    ))
}

/// Create a `ListBuilder<StructBuilder>` for building node list arrays.
///
/// Used when materializing path node arrays. Returns a builder whose struct
/// fields match `node_struct_fields()`.
pub fn new_node_list_builder()
-> arrow_array::builder::ListBuilder<arrow_array::builder::StructBuilder> {
    use arrow_array::builder::{
        LargeBinaryBuilder, ListBuilder, StringBuilder, StructBuilder, UInt64Builder,
    };
    arrow_array::builder::ListBuilder::new(StructBuilder::new(
        node_struct_fields(),
        vec![
            Box::new(UInt64Builder::new()),
            Box::new(ListBuilder::new(StringBuilder::new())),
            Box::new(LargeBinaryBuilder::new()),
        ],
    ))
}

/// Storage-backed properties for the entities of a batch, fetched up front.
///
/// The struct appenders below run inside synchronous Arrow builder loops, and
/// the only synchronous property accessor is `l0_visibility`, which reads the
/// write buffers alone — a vertex or edge that has been flushed to Lance reads
/// back as having no properties at all. Resolving that lazily is not an option
/// from a sync loop, so callers materializing entity structs pre-fetch the
/// batch's entities here and hand the result to the `_with` appenders.
///
/// [`uni_store::PropertyManager::get_batch_vertex_props`] and its edge twin already overlay
/// the full L0 chain (pending flush buffers, then the live buffer, then the
/// transaction buffer) on top of storage with the correct MVCC precedence, so a
/// cache hit is authoritative and needs no further L0 consultation. When no
/// cache is supplied the appenders keep the historical L0-only behaviour.
#[derive(Debug, Default)]
pub struct EntityPropertyCache {
    vertices: HashMap<uni_common::core::id::Vid, uni_common::Properties>,
    edges: HashMap<uni_common::core::id::Eid, uni_common::Properties>,
    /// Labels for the same vertices, for the same reason the properties are
    /// here: the synchronous accessor beside them reads the L0 write buffers
    /// alone, so a flushed vertex came back with none. Labels are not
    /// properties and were never added, which left every path and comprehension
    /// reporting a flushed node as unlabelled while the properties beside it
    /// were correct.
    labels: HashMap<uni_common::core::id::Vid, Vec<String>>,
}

impl EntityPropertyCache {
    /// Fetch properties for every distinct vertex and edge in one round trip each.
    ///
    /// `_all_props` is the wildcard sentinel: path structs serialize whatever the
    /// entity has, so there is no narrower projection to request.
    pub async fn prefetch(
        graph_ctx: &GraphExecutionContext,
        query_ctx: &uni_store::runtime::context::QueryContext,
        vids: &[uni_common::core::id::Vid],
        eids: &[uni_common::core::id::Eid],
    ) -> DFResult<Self> {
        use std::collections::HashSet;

        let pm = graph_ctx.property_manager();
        let to_df = |e: anyhow::Error| {
            crate::typed_error::df_error_with(
                format!("Failed to pre-fetch path element properties: {e}"),
                e,
            )
        };

        let mut cache = Self::default();

        if !vids.is_empty() {
            let distinct: Vec<_> = vids
                .iter()
                .copied()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            cache.vertices = pm
                .get_batch_vertex_props(&distinct, &["_all_props"], Some(query_ctx))
                .await
                .map_err(to_df)?;
            // `resolve_vertex_labels` is the L0 chain followed by the in-memory
            // `VidLabelsIndex`, so this is map lookups rather than a round trip.
            cache.labels = distinct
                .iter()
                .filter_map(|vid| {
                    graph_ctx
                        .resolve_vertex_labels(*vid, query_ctx)
                        .map(|labels| (*vid, labels))
                })
                .collect();
        }

        if !eids.is_empty() {
            let distinct: Vec<_> = eids
                .iter()
                .copied()
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            // The edge accessor keys its result by the eid reinterpreted as a Vid.
            // No hint available here, and this is the one caller where that is
            // true: the eids come from already-materialised paths, which carry
            // no type column. `None` is therefore correct rather than lazy —
            // and it no longer means the all-types fan-out, since
            // `get_batch_edge_props` now resolves what L0 misses against
            // `main_edges` in one indexed pass over its `type` column (#222).
            cache.edges = pm
                .get_batch_edge_props(&distinct, &["_all_props"], None, Some(query_ctx))
                .await
                .map_err(to_df)?
                .into_iter()
                .map(|(k, v)| (uni_common::core::id::Eid::from(k.as_u64()), v))
                .collect();
        }

        Ok(cache)
    }

    pub(crate) fn vertex(&self, vid: uni_common::core::id::Vid) -> Option<&uni_common::Properties> {
        self.vertices.get(&vid)
    }

    /// The vertex's labels, resolved through storage at pre-fetch time.
    pub(crate) fn vertex_labels(&self, vid: uni_common::core::id::Vid) -> Option<&[String]> {
        self.labels.get(&vid).map(Vec::as_slice)
    }

    fn edge(&self, eid: uni_common::core::id::Eid) -> Option<&uni_common::Properties> {
        self.edges.get(&eid)
    }
}

/// Everything [`append_traversed_edge`] needs that does not vary per edge.
///
/// Bundled rather than passed positionally because the call sites are spread
/// across free functions and four different `self` types, and because six
/// same-typed positional arguments is exactly the transposition hazard the
/// helper exists to remove.
pub struct EdgeAppendCtx<'a> {
    pub graph_ctx: &'a GraphExecutionContext,
    pub query_ctx: &'a uni_store::runtime::context::QueryContext,
    /// Candidate types for the stored-direction probe. Empty is allowed — the
    /// probe then falls back to the adjacency manager's warmed types.
    pub edge_type_ids: &'a [u32],
    pub prop_cache: Option<&'a EntityPropertyCache>,
    /// Last-resort type name, for a caller that knows the pattern's types but
    /// not which one each edge matched. Consulted only after both authoritative
    /// sources have failed.
    pub fixed_type_name: Option<&'a str>,
}

impl EdgeAppendCtx<'_> {
    /// Resolve an edge's type name.
    ///
    /// Two authoritative sources, exactly one of which applies to any given
    /// edge: the L0 visibility chain knows a resident edge's type but returns
    /// `None` once it is flushed (it has no storage fallback, unlike its
    /// endpoint sibling), and the adjacency probe identifies a flushed edge's
    /// type as a by-product of locating it but never runs for a resident one.
    /// Consulting both is what keeps `_type_name` correct across a flush.
    pub(crate) fn type_name(&self, eid: Eid, probed_type_id: Option<u32>) -> String {
        if let Some(name) = uni_store::runtime::l0_visibility::get_edge_type(eid, self.query_ctx) {
            return name;
        }
        if let Some(name) = probed_type_id.and_then(|id| {
            self.graph_ctx
                .storage()
                .schema_manager()
                .schema()
                .edge_type_name_by_id_unified(id)
        }) {
            return name;
        }
        // Neither resident nor located by the probe. The empty string is used
        // rather than a word like "UNKNOWN" because no real edge type can be
        // named it, so an unresolvable type stays distinguishable from data.
        self.fixed_type_name.unwrap_or_default().to_string()
    }
}

/// Append one traversed edge to a struct builder in its **stored** orientation.
///
/// `traversal_src` / `traversal_dst` are the order the query walked the hop,
/// which is not necessarily the order the edge is stored in — an undirected or
/// incoming pattern walks it backwards, and a relationship in a result must
/// still report `(start -> end)`. Both the orientation and the type name are
/// resolved through [`GraphExecutionContext::resolve_stored_edge`], so they
/// survive the edge being flushed out of the write buffers.
pub fn append_traversed_edge(
    builder: &mut arrow_array::builder::StructBuilder,
    ctx: &EdgeAppendCtx<'_>,
    eid: Eid,
    traversal_src: Vid,
    traversal_dst: Vid,
) {
    let resolved =
        ctx.graph_ctx
            .resolve_stored_edge(eid, traversal_src, traversal_dst, ctx.edge_type_ids);
    let type_name = ctx.type_name(eid, resolved.type_id);
    append_edge_to_struct_with(
        builder,
        eid,
        &type_name,
        resolved.src,
        resolved.dst,
        ctx.query_ctx,
        ctx.prop_cache,
    );
}

/// Append a single edge to an edge struct builder.
///
/// Writes `_eid`, `_type_name`, `_src`, `_dst`, and `properties` fields,
/// then appends the struct row. Equivalent to
/// [`append_edge_to_struct_with`] with no cache — see that function for why
/// callers that materialize whole batches should supply one.
pub fn append_edge_to_struct(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    eid: uni_common::core::id::Eid,
    type_name: &str,
    src_vid: u64,
    dst_vid: u64,
    query_ctx: &uni_store::runtime::context::QueryContext,
) {
    append_edge_to_struct_with(
        struct_builder,
        eid,
        type_name,
        src_vid,
        dst_vid,
        query_ctx,
        None,
    )
}

/// Append a single edge to an edge struct builder, resolving properties from
/// `cache` when one is supplied and falling back to the L0 chain otherwise.
pub fn append_edge_to_struct_with(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    eid: uni_common::core::id::Eid,
    type_name: &str,
    src_vid: u64,
    dst_vid: u64,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
) {
    use arrow_array::builder::{LargeBinaryBuilder, StringBuilder, UInt64Builder};
    use uni_store::runtime::l0_visibility;

    struct_builder
        .field_builder::<UInt64Builder>(0)
        .unwrap()
        .append_value(eid.as_u64());
    struct_builder
        .field_builder::<StringBuilder>(1)
        .unwrap()
        .append_value(type_name);
    struct_builder
        .field_builder::<UInt64Builder>(2)
        .unwrap()
        .append_value(src_vid);
    struct_builder
        .field_builder::<UInt64Builder>(3)
        .unwrap()
        .append_value(dst_vid);
    let props_builder = struct_builder
        .field_builder::<LargeBinaryBuilder>(4)
        .unwrap();
    let cached = cache.and_then(|c| c.edge(eid));
    let resolved = match cached {
        Some(props) => Some(std::borrow::Cow::Borrowed(props)),
        None => l0_visibility::get_edge_properties(eid, query_ctx).map(std::borrow::Cow::Owned),
    };
    if let Some(props) = resolved {
        let cv_bytes = encode_props_to_cv(&props);
        props_builder.append_value(&cv_bytes);
    } else {
        props_builder.append_null();
    }
    struct_builder.append(true);
}

/// Append a null edge struct row (placeholder values + null validity).
///
/// Arrow struct builders require all field builders to advance even for null rows.
/// This appends default placeholder values and marks the struct row as null.
fn append_null_edge_struct(struct_builder: &mut arrow_array::builder::StructBuilder) {
    use arrow_array::builder::{LargeBinaryBuilder, StringBuilder, UInt64Builder};

    struct_builder
        .field_builder::<UInt64Builder>(0)
        .unwrap()
        .append_value(0);
    struct_builder
        .field_builder::<StringBuilder>(1)
        .unwrap()
        .append_value("");
    struct_builder
        .field_builder::<UInt64Builder>(2)
        .unwrap()
        .append_value(0);
    struct_builder
        .field_builder::<UInt64Builder>(3)
        .unwrap()
        .append_value(0);
    struct_builder
        .field_builder::<LargeBinaryBuilder>(4)
        .unwrap()
        .append_null();
    struct_builder.append(false);
}

/// Append an edge to a struct builder, handling the `Option<Eid>` case.
///
/// When `eid` is `Some`, resolves the type name from `batch_type_name` (primary)
/// or L0 visibility (fallback), then delegates to [`append_edge_to_struct`].
/// When `eid` is `None`, appends a null struct row.
pub fn append_edge_to_struct_optional(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    eid: Option<uni_common::core::id::Eid>,
    src_vid: u64,
    dst_vid: u64,
    batch_type_name: Option<String>,
    query_ctx: &uni_store::runtime::context::QueryContext,
) {
    append_edge_to_struct_optional_with(
        struct_builder,
        eid,
        src_vid,
        dst_vid,
        batch_type_name,
        query_ctx,
        None,
    )
}

/// [`append_edge_to_struct_optional`] with an optional pre-fetched property cache.
pub fn append_edge_to_struct_optional_with(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    eid: Option<uni_common::core::id::Eid>,
    src_vid: u64,
    dst_vid: u64,
    batch_type_name: Option<String>,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
) {
    match eid {
        Some(e) => {
            use uni_store::runtime::l0_visibility;
            let type_name = batch_type_name
                .or_else(|| l0_visibility::get_edge_type(e, query_ctx))
                .unwrap_or_default();
            append_edge_to_struct_with(
                struct_builder,
                e,
                &type_name,
                src_vid,
                dst_vid,
                query_ctx,
                cache,
            );
        }
        None => append_null_edge_struct(struct_builder),
    }
}

/// Append a single node to a node struct builder.
///
/// Equivalent to [`append_node_to_struct_with`] with no cache — see that
/// function for why callers that materialize whole batches should supply one.
pub fn append_node_to_struct(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: uni_common::core::id::Vid,
    query_ctx: &uni_store::runtime::context::QueryContext,
) {
    append_node_to_struct_with(struct_builder, vid, query_ctx, None)
}

/// Append a single node to a node struct builder, resolving properties from
/// `cache` when one is supplied and falling back to the L0 chain otherwise.
///
/// Writes `_vid`, `_labels`, and `properties` fields, then appends the struct row.
pub fn append_node_to_struct_with(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: uni_common::core::id::Vid,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
) {
    append_node_to_struct_with_labels(struct_builder, vid, query_ctx, cache, None)
}

/// [`append_node_to_struct_with`], with the node's labels supplied.
///
/// See [`append_node_to_struct_optional_with_labels`] for why `batch_labels`
/// exists; the L0 visibility chain is the fallback when it is `None`.
pub fn append_node_to_struct_with_labels(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: uni_common::core::id::Vid,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
    batch_labels: Option<Vec<String>>,
) {
    use arrow_array::builder::{LargeBinaryBuilder, ListBuilder, StringBuilder, UInt64Builder};
    use uni_store::runtime::l0_visibility;

    struct_builder
        .field_builder::<UInt64Builder>(0)
        .unwrap()
        .append_value(vid.as_u64());
    // The operator's own column first, then the pre-fetch (which consulted
    // storage), and the L0 chain last — it answers only for a resident vertex,
    // so on its own it reported a flushed one as unlabelled.
    let labels = batch_labels
        .or_else(|| {
            cache
                .and_then(|c| c.vertex_labels(vid))
                .map(<[String]>::to_vec)
        })
        .unwrap_or_else(|| l0_visibility::get_vertex_labels(vid, query_ctx));
    let labels_builder = struct_builder
        .field_builder::<ListBuilder<StringBuilder>>(1)
        .unwrap();
    let values = labels_builder.values();
    for lbl in &labels {
        values.append_value(lbl);
    }
    labels_builder.append(true);
    let props_builder = struct_builder
        .field_builder::<LargeBinaryBuilder>(2)
        .unwrap();
    let cached = cache.and_then(|c| c.vertex(vid));
    let resolved = match cached {
        Some(props) => Some(std::borrow::Cow::Borrowed(props)),
        None => l0_visibility::get_vertex_properties(vid, query_ctx).map(std::borrow::Cow::Owned),
    };
    if let Some(props) = resolved {
        let cv_bytes = encode_props_to_cv(&props);
        props_builder.append_value(&cv_bytes);
    } else {
        props_builder.append_null();
    }
    struct_builder.append(true);
}

/// Append a null node struct row (placeholder values + null validity).
///
/// Arrow struct builders require all field builders to advance even for null rows.
/// This appends default placeholder values and marks the struct row as null.
fn append_null_node_struct(struct_builder: &mut arrow_array::builder::StructBuilder) {
    use arrow_array::builder::{LargeBinaryBuilder, ListBuilder, StringBuilder, UInt64Builder};

    struct_builder
        .field_builder::<UInt64Builder>(0)
        .unwrap()
        .append_value(0);
    struct_builder
        .field_builder::<ListBuilder<StringBuilder>>(1)
        .unwrap()
        .append(true);
    struct_builder
        .field_builder::<LargeBinaryBuilder>(2)
        .unwrap()
        .append_null();
    struct_builder.append(false);
}

/// Append a node to a struct builder, handling the `Option<Vid>` case.
///
/// When `vid` is `Some`, delegates to [`append_node_to_struct`].
/// When `vid` is `None`, appends a null struct row.
pub fn append_node_to_struct_optional(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: Option<uni_common::core::id::Vid>,
    query_ctx: &uni_store::runtime::context::QueryContext,
) {
    append_node_to_struct_optional_with(struct_builder, vid, query_ctx, None)
}

/// [`append_node_to_struct_optional`] with an optional pre-fetched property cache.
pub fn append_node_to_struct_optional_with(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: Option<uni_common::core::id::Vid>,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
) {
    append_node_to_struct_optional_with_labels(struct_builder, vid, query_ctx, cache, None)
}

/// [`append_node_to_struct_optional_with`], with the node's labels supplied.
///
/// `batch_labels` is the operator's own `{var}._labels` column for this row.
/// It exists because the fallback inside [`append_node_to_struct_with`] reads
/// the L0 visibility chain, which answers only for a vertex that is still
/// resident: a flushed one came back with *no* labels, so a path or a
/// comprehension reported a node that compares unequal to the same node from
/// an ordinary `MATCH`. Pass `None` when the caller has no such column and the
/// L0 chain is genuinely the only source.
pub fn append_node_to_struct_optional_with_labels(
    struct_builder: &mut arrow_array::builder::StructBuilder,
    vid: Option<uni_common::core::id::Vid>,
    query_ctx: &uni_store::runtime::context::QueryContext,
    cache: Option<&EntityPropertyCache>,
    batch_labels: Option<Vec<String>>,
) {
    match vid {
        Some(v) => {
            append_node_to_struct_with_labels(struct_builder, v, query_ctx, cache, batch_labels)
        }
        None => append_null_node_struct(struct_builder),
    }
}

/// Re-encode a `LargeListArray` of CypherValue elements into a `LargeBinaryArray` of CypherValue arrays.
///
/// Each row in the input `LargeListArray` contains zero or more `LargeBinary`
/// elements that are individually CypherValue-encoded values. This function decodes
/// each element, wraps them into a `serde_json::Value::Array`, and re-encodes
/// the whole array as a single CypherValue blob in the output `LargeBinaryArray`.
///
/// Null rows in the input produce null entries in the output.
///
/// # Errors
///
/// Returns a `DataFusionError::Execution` if the input is not a
/// `LargeListArray` or if CypherValue decoding fails.
pub fn large_list_of_cv_to_cv_array(
    list: &datafusion::arrow::array::LargeListArray,
) -> datafusion::error::Result<Arc<dyn datafusion::arrow::array::Array>> {
    use datafusion::arrow::array::{LargeBinaryArray, LargeBinaryBuilder};

    let values = list.values();
    let binary_values = values
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "large_list_of_cv_to_cv_array: inner values must be LargeBinaryArray".to_string(),
            )
        })?;

    let mut builder = LargeBinaryBuilder::new();

    for row_idx in 0..list.len() {
        if list.is_null(row_idx) {
            builder.append_null();
            continue;
        }

        let start = list.offsets()[row_idx] as usize;
        let end = list.offsets()[row_idx + 1] as usize;

        // Stay in Value-space when rebuilding the CypherValue list. The
        // `Value -> serde_json::Value` bridge base64-stringifies `Value::Bytes`,
        // silently corrupting raw-`Bytes` list elements; the codec round-trips
        // `Bytes` and CV-encoded values identically, so this detour is lossless.
        let mut items = Vec::with_capacity(end - start);
        for elem_idx in start..end {
            if binary_values.is_null(elem_idx) {
                items.push(uni_common::Value::Null);
            } else {
                let blob = binary_values.value(elem_idx);
                // A corrupt element is not a null element: pushing Null here
                // made a list silently shorter in content than it looks (#233).
                items.push(uni_common::cypher_value_codec::decode(blob).map_err(|e| {
                    crate::typed_error::df_error_with(
                        format!("list element {elem_idx} failed to decode: {e}"),
                        e,
                    )
                })?);
            }
        }

        let bytes = uni_common::cypher_value_codec::encode(&uni_common::Value::List(items));
        builder.append_value(&bytes);
    }

    Ok(Arc::new(builder.finish()))
}

/// Convert a typed `LargeListArray` to a `LargeBinaryArray` of CypherValue arrays.
///
/// Each row in the input `LargeListArray` contains zero or more elements of a
/// specific type. This function converts each row into a list value and encodes
/// it as a CypherValue blob.
///
/// If the inner type is already `LargeBinary` (CypherValue), delegates to
/// `large_list_of_cv_to_cv_array()`.
///
/// Null rows in the input produce null entries in the output.
///
/// # Errors
///
/// Returns an error if an element cannot be decoded.
pub fn typed_large_list_to_cv_array(
    list: &datafusion::arrow::array::LargeListArray,
) -> datafusion::error::Result<Arc<dyn datafusion::arrow::array::Array>> {
    use datafusion::arrow::array::LargeBinaryBuilder;

    let values = list.values();

    // If inner type is LargeBinary, delegate to existing function
    if values.data_type() == &DataType::LargeBinary {
        return large_list_of_cv_to_cv_array(list);
    }

    let mut builder = LargeBinaryBuilder::new();

    for row_idx in 0..list.len() {
        if list.is_null(row_idx) {
            builder.append_null();
            continue;
        }

        let start = list.offsets()[row_idx] as usize;
        let end = list.offsets()[row_idx + 1] as usize;
        // Through the canonical decoder, not JSON, which has no NaN and no
        // infinity: `[y IN $xs | y]` turned both into null.
        let elements = (start..end)
            .map(|idx| arrow_to_json_value(values.as_ref(), idx))
            .collect::<datafusion::error::Result<Vec<_>>>()?;

        let uni_val = uni_common::Value::List(elements);
        let bytes = uni_common::cypher_value_codec::encode(&uni_val);
        builder.append_value(&bytes);
    }

    Ok(Arc::new(builder.finish()))
}

/// `list` with its values trimmed to the rows it covers and offsets from 0.
///
/// A sliced `LargeListArray` keeps its parent's whole `values()` buffer, and
/// its offsets index into it — they start at the slice's first element, not
/// at 0. Code that pairs `values()` element-for-element with indices built
/// from the offsets (the comprehension and quantifier inner batches) must see
/// the compacted form: with the full buffer, the loop column was longer than
/// every other column of the inner batch, and building it failed with "all
/// columns in a record batch must have the same length" once an operator
/// split its output into slices (a VLP emitting more than one batch's worth
/// of rows for one input). Returns the list unchanged when already compact.
pub fn compact_large_list(
    list: &datafusion::arrow::array::LargeListArray,
) -> datafusion::arrow::array::LargeListArray {
    use datafusion::arrow::array::{Array, LargeListArray};
    use datafusion::arrow::buffer::OffsetBuffer;
    let offsets = list.offsets();
    let first = offsets[0];
    let last = offsets[offsets.len() - 1];
    if first == 0 && last as usize == list.values().len() {
        return list.clone();
    }
    let values = list.values().slice(first as usize, (last - first) as usize);
    let rebased = OffsetBuffer::new(offsets.iter().map(|o| o - first).collect::<Vec<_>>().into());
    let field = match list.data_type() {
        datafusion::arrow::datatypes::DataType::LargeList(f) => f.clone(),
        _ => unreachable!("a LargeListArray has a LargeList type"),
    };
    LargeListArray::new(field, rebased, values, list.nulls().cloned())
}

/// Convert a `LargeBinaryArray` of CypherValue-encoded arrays into a `LargeListArray`.
///
/// Each element in the input array is a CypherValue blob encoding a JSON array (e.g. `[1,2,3]`).
/// Elements are converted to the specified `element_type`. For example, if `element_type`
/// is `Int64`, CypherValue numbers are parsed as i64 values.
///
/// Non-array CypherValue values and nulls produce empty lists.
pub fn cv_array_to_large_list(
    array: &dyn datafusion::arrow::array::Array,
    element_type: &DataType,
) -> datafusion::error::Result<Arc<dyn datafusion::arrow::array::Array>> {
    use datafusion::arrow::array::LargeBinaryArray;
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};

    let binary_arr = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "cv_array_to_large_list: expected LargeBinaryArray".to_string(),
            )
        })?;

    // Collect all elements across all rows in Value-space (not serde_json).
    // The `Value -> serde_json::Value` bridge base64-stringifies `Value::Bytes`,
    // which corrupts raw-`Bytes` list elements (e.g. `[x IN collect(b.data) | x]`).
    // The codec round-trips `Bytes` and CV-encoded values identically, so staying
    // in Value-space is lossless for every element kind.
    let num_rows = binary_arr.len();
    let mut all_elements: Vec<Vec<uni_common::Value>> = Vec::with_capacity(num_rows);
    let mut nulls = Vec::with_capacity(num_rows);

    for i in 0..num_rows {
        if binary_arr.is_null(i) {
            all_elements.push(Vec::new());
            nulls.push(false);
            continue;
        }

        let blob = binary_arr.value(i);
        match uni_common::cypher_value_codec::decode(blob) {
            Ok(uni_common::Value::List(elements)) => {
                all_elements.push(elements);
                nulls.push(true);
            }
            Ok(_) => {
                all_elements.push(Vec::new());
                nulls.push(true);
            }
            Err(e) => {
                return Err(crate::typed_error::df_error_with(
                    format!("a list value failed to decode: {e}"),
                    e,
                ));
            }
        }
    }

    // Build typed values array and offsets
    let mut offsets: Vec<i64> = Vec::with_capacity(num_rows + 1);
    offsets.push(0);

    let values_array: Arc<dyn datafusion::arrow::array::Array> = match element_type {
        DataType::Int64 => {
            let mut builder = datafusion::arrow::array::builder::Int64Builder::new();
            for elems in &all_elements {
                for elem in elems {
                    match elem {
                        uni_common::Value::Int(i) => builder.append_value(*i),
                        uni_common::Value::Float(f) => builder.append_value(*f as i64),
                        _ => builder.append_null(),
                    }
                }
                offsets.push(offsets.last().unwrap() + elems.len() as i64);
            }
            Arc::new(builder.finish())
        }
        DataType::Float64 => {
            let mut builder = datafusion::arrow::array::builder::Float64Builder::new();
            for elems in &all_elements {
                for elem in elems {
                    match elem {
                        uni_common::Value::Float(f) => builder.append_value(*f),
                        uni_common::Value::Int(i) => builder.append_value(*i as f64),
                        _ => builder.append_null(),
                    }
                }
                offsets.push(offsets.last().unwrap() + elems.len() as i64);
            }
            Arc::new(builder.finish())
        }
        DataType::Utf8 | DataType::LargeUtf8 => {
            let mut builder = datafusion::arrow::array::builder::StringBuilder::new();
            for elems in &all_elements {
                for elem in elems {
                    match elem {
                        uni_common::Value::String(s) => builder.append_value(s),
                        uni_common::Value::Null => builder.append_null(),
                        // Non-string element in a Utf8-typed list: preserve the
                        // prior rendering (never reached for raw `Bytes` lists).
                        other => {
                            let json: serde_json::Value = other.clone().into();
                            builder.append_value(json.to_string());
                        }
                    }
                }
                offsets.push(offsets.last().unwrap() + elems.len() as i64);
            }
            Arc::new(builder.finish())
        }
        DataType::Boolean => {
            let mut builder = datafusion::arrow::array::builder::BooleanBuilder::new();
            for elems in &all_elements {
                for elem in elems {
                    match elem {
                        uni_common::Value::Bool(b) => builder.append_value(*b),
                        _ => builder.append_null(),
                    }
                }
                offsets.push(offsets.last().unwrap() + elems.len() as i64);
            }
            Arc::new(builder.finish())
        }
        // Fallback: keep as CypherValue LargeBinary blobs. Encoding straight from
        // the decoded `Value` preserves raw `Bytes` (and CV-encoded values).
        _ => {
            let mut builder = datafusion::arrow::array::builder::LargeBinaryBuilder::new();
            for elems in &all_elements {
                for elem in elems {
                    let bytes = uni_common::cypher_value_codec::encode(elem);
                    builder.append_value(&bytes);
                }
                offsets.push(offsets.last().unwrap() + elems.len() as i64);
            }
            Arc::new(builder.finish())
        }
    };

    // The item type is the one the values were built as, not the one asked
    // for: an element type with no arm here (`Null`, say, for a `reduce` whose
    // accumulator starts as `null`) is built as encoded blobs by the fallback,
    // and declaring it as asked made `LargeListArray::new` panic.
    let field = Arc::new(Field::new("item", values_array.data_type().clone(), true));
    let offset_buffer = OffsetBuffer::new(ScalarBuffer::from(offsets));
    let null_buffer = datafusion::arrow::buffer::NullBuffer::from(nulls);

    let large_list = datafusion::arrow::array::LargeListArray::new(
        field,
        offset_buffer,
        values_array,
        Some(null_buffer),
    );

    Ok(Arc::new(large_list))
}

/// Collect all record batches from all partitions of an execution plan.
///
/// Iterates over each partition, executes it, and collects all resulting
/// batches into a single `Vec`. Shared by `execute_subplan` and `run_apply`.
///
/// # Memory (#261)
///
/// This is the single largest unaccounted materialization in `df_graph`: it had
/// thirteen call sites -- `GraphApplyExec`, `RecursiveCTEExec` (through
/// `execute_subplan`), `LocyProgramExec`, and six inside the fixpoint driver --
/// and every one of them held a whole sub-plan's output with nothing counting
/// it. Taking the reservation as a parameter rather than registering one here is
/// deliberate: the batches outlive this call, so only the caller knows when they
/// stop being its own, and a reservation released on return would account for
/// the accumulation while missing everything held concurrently after it.
pub async fn collect_all_partitions(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    task_ctx: Arc<datafusion::execution::TaskContext>,
    reservation: &mut datafusion::execution::memory_pool::MemoryReservation,
) -> DFResult<Vec<RecordBatch>> {
    let partition_count = plan.properties().output_partitioning().partition_count();

    let mut all_batches = Vec::new();
    for partition in 0..partition_count {
        let stream = plan.execute(partition, task_ctx.clone())?;
        all_batches.extend(collect_accounted(stream, reservation).await?);
    }
    Ok(all_batches)
}

/// [`collect_all_partitions`] for an operator's own child: every partition's
/// stream goes through `meter`'s input probe, so the time spent producing the
/// child's rows is charged to the child, not to the operator collecting them.
pub(crate) async fn collect_input_partitions(
    plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    task_ctx: Arc<datafusion::execution::TaskContext>,
    reservation: &mut datafusion::execution::memory_pool::MemoryReservation,
    meter: &uni_plugin::metered::OperatorMeter,
) -> DFResult<Vec<RecordBatch>> {
    let partition_count = plan.properties().output_partitioning().partition_count();
    let mut all_batches = Vec::new();
    for partition in 0..partition_count {
        let stream = meter.input(plan.execute(partition, task_ctx.clone())?);
        all_batches.extend(collect_accounted(stream, reservation).await?);
    }
    Ok(all_batches)
}

/// Execute a logical plan using a fresh HybridPhysicalPlanner with the given params.
///
/// Shared by `RecursiveCTEExec`, `GraphApplyExec`, and `ExistsExecExpr`.
/// Pass `mutation_ctx = Some(...)` to enable writes inside the sub-plan
/// (`CALL { ... SET/CREATE/MERGE/DELETE }`). `None` is appropriate for
/// read-only sub-plans (Locy rule evaluation, EXISTS predicate).
#[expect(
    clippy::too_many_arguments,
    reason = "Threading mutation_ctx for CALL subquery writes"
)]
pub async fn execute_subplan(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    mutation_ctx: Option<&Arc<MutationContext>>,
) -> DFResult<Vec<RecordBatch>> {
    let (batches, _plan) = execute_subplan_with_outer_vars(
        plan,
        params,
        outer_values,
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        &std::collections::HashSet::new(),
        None,
        mutation_ctx,
    )
    .await?;
    Ok(batches)
}

/// Like [`execute_subplan`], for a correlated subquery body bound to its
/// enclosing row ([`crate::query::planner::bind_outer_row`]).
///
/// `outer_row` is that row, as a one-row batch; the body's node and
/// relationship imports are planned from its columns.
#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors execute_subplan's context parameters plus the outer row"
)]
pub async fn execute_subplan_with_outer_row(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_row: RecordBatch,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    mutation_ctx: Option<&Arc<MutationContext>>,
) -> DFResult<Vec<RecordBatch>> {
    let (batches, _plan) = execute_subplan_with_outer_vars(
        plan,
        params,
        &HashMap::new(),
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        &std::collections::HashSet::new(),
        Some(outer_row),
        mutation_ctx,
    )
    .await?;
    Ok(batches)
}

/// Like [`execute_subplan`], but also returns the per-operator metrics of the
/// clause-body physical plan for profiling.
///
/// Used by the Locy `profile()` path to capture a Cypher-style operator tree
/// ([`OperatorStats`]) for each rule clause body, per fixpoint iteration. The
/// metrics are read from the plan's `BaselineMetrics` after execution via
/// `collect_plan_metrics`, so this MUST run the plan to completion first
/// (which it does, like `execute_subplan`). The non-profiled path calls
/// [`execute_subplan`] instead and pays nothing.
/// Execute a Locy clause body, threading operator stats out when profiling.
///
/// The recursive fixpoint loop (`locy_fixpoint.rs`) and the non-recursive
/// stratum loop (`locy_program.rs`) both need exactly this: run the clause's
/// body plan, and when a profile collector is active also append the
/// per-operator stats. The two loops used to carry byte-identical copies of
/// this `if collector.is_some()` dance; a divergence between them would be
/// silent, so it lives here instead.
///
/// `profiling` mirrors `collector.is_some()` at the call site. Locy clause
/// bodies are read-only, hence the `None` mutation context.
#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors execute_subplan's context parameters plus the profiling switch"
)]
pub async fn execute_locy_clause_body(
    body: &LogicalPlan,
    params: &uni_common::Params,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    profiling: bool,
    iter_ops: &mut Vec<OperatorStats>,
) -> DFResult<Vec<RecordBatch>> {
    if profiling {
        let (batches, ops) = execute_subplan_collecting(
            body,
            params,
            &HashMap::new(),
            graph_ctx,
            session_ctx,
            storage,
            schema_info,
            None,
        )
        .await?;
        iter_ops.extend(ops);
        Ok(batches)
    } else {
        execute_subplan(
            body,
            params,
            &HashMap::new(),
            graph_ctx,
            session_ctx,
            storage,
            schema_info,
            None,
        )
        .await
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors execute_subplan's parameter list; profiling adds only the return value"
)]
pub async fn execute_subplan_collecting(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    mutation_ctx: Option<&Arc<MutationContext>>,
) -> DFResult<(Vec<RecordBatch>, Vec<OperatorStats>)> {
    let (batches, plan) = execute_subplan_with_outer_vars(
        plan,
        params,
        outer_values,
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        &std::collections::HashSet::new(),
        None,
        mutation_ctx,
    )
    .await?;
    let operators = collect_plan_metrics(&plan);
    Ok((batches, operators))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Threading outer_entity_vars for nested EXISTS and mutation_ctx for CALL writes"
)]
/// Like `execute_subplan`, but with outer entity variable names for nested EXISTS.
///
/// The `outer_entity_vars` set is threaded to the `HybridPhysicalPlanner` so its
/// expression compiler can distinguish fresh pattern bindings from correlated
/// references in nested pattern-predicate EXISTS.
pub async fn execute_subplan_with_outer_vars(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    outer_entity_vars: &std::collections::HashSet<String>,
    outer_row: Option<RecordBatch>,
    mutation_ctx: Option<&Arc<MutationContext>>,
) -> DFResult<(
    Vec<RecordBatch>,
    Arc<dyn datafusion::physical_plan::ExecutionPlan>,
)> {
    execute_subplan_planned_with(
        plan,
        params,
        outer_values,
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        outer_entity_vars,
        outer_row,
        mutation_ctx,
        None,
    )
    .await
}

/// [`execute_subplan`] with property requirements the sub-plan cannot see.
///
/// An in-query node-yielding `CALL` runs as an `Apply` sub-plan per outer row,
/// but the properties its node is read for (`node.k`, `RETURN node`) are named
/// by the clauses *after* it, outside the sub-plan. Without them the procedure
/// emits only the node's identity columns, and the `Apply` output — typed from
/// the same requirements at plan time — would not match. See
/// `HybridPhysicalPlanner::plan_apply`.
#[expect(
    clippy::too_many_arguments,
    reason = "Mirrors execute_subplan's context parameters plus the property set"
)]
pub async fn execute_subplan_with_properties(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    mutation_ctx: Option<&Arc<MutationContext>>,
    extra_properties: &HashMap<String, std::collections::HashSet<String>>,
) -> DFResult<Vec<RecordBatch>> {
    let (batches, _plan) = execute_subplan_planned_with(
        plan,
        params,
        outer_values,
        graph_ctx,
        session_ctx,
        storage,
        schema_info,
        &std::collections::HashSet::new(),
        None,
        mutation_ctx,
        Some(extra_properties),
    )
    .await?;
    Ok(batches)
}

#[expect(
    clippy::too_many_arguments,
    reason = "The shared body of the execute_subplan family"
)]
async fn execute_subplan_planned_with(
    plan: &LogicalPlan,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    graph_ctx: &Arc<GraphExecutionContext>,
    session_ctx: &Arc<RwLock<SessionContext>>,
    storage: &Arc<StorageManager>,
    schema_info: &Arc<UniSchema>,
    outer_entity_vars: &std::collections::HashSet<String>,
    outer_row: Option<RecordBatch>,
    mutation_ctx: Option<&Arc<MutationContext>>,
    extra_properties: Option<&HashMap<String, std::collections::HashSet<String>>>,
) -> DFResult<(
    Vec<RecordBatch>,
    Arc<dyn datafusion::physical_plan::ExecutionPlan>,
)> {
    // The sub-plan plans under the outer statement's environment, over the
    // sub-plan's schema and parameters.
    let planner_env = Arc::new(crate::query::planner::PlannerEnv {
        schema: Arc::clone(schema_info),
        params: crate::query::planner::ParamBinding::bound(params.clone()),
        ..(**graph_ctx.planner_env()).clone()
    });
    let mut planner = HybridPhysicalPlanner::with_l0_context(
        session_ctx.clone(),
        storage.clone(),
        graph_ctx.l0_context().clone(),
        graph_ctx.property_manager().clone(),
        planner_env,
        params.clone(),
        outer_values.clone(),
    )
    // A procedure called inside the sub-plan derives its inner executor from
    // the statement's, as one called at the top level does.
    .with_parent_executor(graph_ctx.parent_executor().cloned())
    .within_statement_of(graph_ctx);
    planner.set_outer_entity_vars(outer_entity_vars.clone());
    if let Some(row) = outer_row {
        planner = planner.with_outer_row(row);
    }

    // A sub-plan inherits the outer query's budget: the planner builds its own
    // `GraphExecutionContext` from the L0 context alone, so without this the
    // deadline stops at the subquery boundary and a correlated comprehension
    // re-enters unbounded work once per outer row. See #207.
    planner = planner.with_inherited_deadline(
        &graph_ctx.deadline_clock(),
        graph_ctx.cancellation_token_for_host(),
    );

    // The execution counters inherit for the same reason, and were missing for
    // the same reason: the fresh `GraphExecutionContext` defaults them to
    // `None`, so every scan below this boundary counted into nothing. Unlike a
    // lost deadline this is silent — the query still answers, the counter just
    // reads low, or zero when *all* the work is under a sub-plan. That is the
    // Locy case: a rule body is executed through here, so
    // `LocyResult::metrics().rows_scanned` reported 0 no matter what the rules
    // scanned. Cypher subqueries and correlated `Apply` were under-counting the
    // same way.
    planner = planner.with_counters(graph_ctx.counters().cloned());

    // The sub-plan already runs on the outer `SessionContext`, and so on its
    // memory pool; the pool handle travels too so a procedure called inside
    // the sub-plan hands it to its inner query.
    planner = planner.with_memory_pool(graph_ctx.memory_pool().cloned());

    // Warnings and the `~=` default `K` cross the boundary for the same
    // reason: a fresh context would collect a sub-plan's warnings where
    // nobody harvests them, and size its vector searches by the built-in
    // default instead of the database's.
    planner = planner
        .with_inherited_warnings(graph_ctx)
        .with_vector_knn_default_k(graph_ctx.vector_knn_default_k());

    // Propagate registries from parent context so procedures remain available
    // inside correlated subqueries (Apply operator).
    if let Some(registry) = graph_ctx.algo_registry() {
        planner = planner.with_algo_registry(registry.clone());
    }
    if let Some(registry) = graph_ctx.procedure_registry() {
        planner = planner.with_procedure_registry(registry.clone());
        // The host's plugin registry, as the top-level planner gets it
        // (`executor/read.rs`): without it a sub-plan, which is how a Locy
        // rule body runs, resolves plugin surfaces against the built-ins only.
        if let Some(plugins) = registry.plugin_registry() {
            planner = planner.with_plugin_registry(plugins);
        }
    }
    if let Some(runtime) = graph_ctx.xervo_runtime() {
        planner = planner.with_xervo_runtime(runtime.clone());
    }
    // The transaction's writer, for the same reason: an in-query `CALL` of a
    // `WRITE` procedure runs as a sub-plan of `Apply`, and without the writer
    // its host refused the write that the standalone call performs.
    if let Some(writer) = graph_ctx.writer() {
        planner = planner.with_writer(Arc::clone(writer));
    }

    // Propagate the outer MutationContext so writes inside CALL { ... }
    // subqueries (SET, CREATE, MERGE, DELETE) and RecursiveCTE bodies can
    // route through the same transaction's L0 buffer.
    if let Some(mc) = mutation_ctx {
        planner = planner.with_mutation_context(mc.clone());
    }

    let execution_plan = match extra_properties {
        Some(extra) => planner.plan_with_properties(plan, extra.clone()),
        None => planner.plan(plan),
    }
    .map_err(|e| crate::typed_error::df_error_with(format!("Sub-plan error: {e}"), e))?;

    let task_ctx = session_ctx.read().task_ctx();
    // #261. `execute_subplan` is how `RecursiveCTEExec` runs each iteration and
    // how `GraphApplyExec` runs each row's body, so this one reservation covers
    // the per-iteration and per-row materializations of both. It is released
    // when this call returns: the batches become the caller's, and the caller
    // has its own reservation for whatever it goes on to retain.
    let mut reservation = operator_reservation("RecursiveCTEExec", 0, &task_ctx);
    let mut all_batches =
        collect_all_partitions(&execution_plan, task_ctx, &mut reservation).await?;

    // `planner` owns the scope of whatever the body interned, and ends here.
    // The scope is not the enclosing statement's: a body runs once per outer
    // row, and what each run interned would be held until the statement ended,
    // for lists as well that never leave the body.
    materialize_handles_in_batches(&mut all_batches)?;

    Ok((all_batches, execution_plan))
}

/// Whether `name` is a column of a variable of `schema` (`n._vid`, `n.k`)
/// rather than one that holds a variable whole.
pub(crate) fn is_flat_column(schema: &arrow_schema::Schema, name: &str) -> bool {
    let has = |column: &str| schema.column_with_name(column).is_some();
    crate::query::df_expr::split_column(name, |base| {
        has(base) || has(&format!("{base}._vid")) || has(&format!("{base}._eid"))
    })
    .is_some()
}

/// Extract a single row from a RecordBatch as a HashMap of column name → Value.
///
/// Used to build parameters for correlated subqueries (Apply, EXISTS).
///
/// # Errors
///
/// Fails when a column cannot be decoded (see `arrow_to_json_value`); a
/// subquery must not run against a parameter silently replaced by `NULL`.
pub fn extract_row_params(batch: &RecordBatch, row_idx: usize) -> DFResult<HashMap<String, Value>> {
    let schema = batch.schema();
    (0..batch.num_columns())
        .map(|col_idx| {
            let col_name = schema.field(col_idx).name().clone();
            let val = batch_cell_value(batch, col_idx, row_idx)?;
            Ok((col_name, val))
        })
        .collect()
}

/// Infer the output schema of a ProcedureCall logical plan node.
///
/// This is a simplified version of `GraphProcedureCallExec::build_schema()` that
/// doesn't require target_properties or graph_ctx. It covers common procedure types
/// with basic scalar type inference. For unknown procedures or complex node expansions,
/// it falls back to Utf8.
fn infer_procedure_call_schema(
    procedure_name: &str,
    yield_items: &[(String, Option<String>)],
    _schema_info: &UniSchema,
    procedures: Option<&ProcedureRegistry>,
) -> SchemaRef {
    let node_yield = super::procedure_call::is_node_yield_procedure_static(procedure_name);
    let infer_type = |name: &str| -> DataType {
        match procedure_name {
            "uni.schema.labels" => match name {
                "propertyCount" | "nodeCount" | "indexCount" => DataType::Int64,
                _ => DataType::Utf8,
            },
            "uni.schema.edgeTypes" | "uni.schema.relationshipTypes" => match name {
                "propertyCount" => DataType::Int64,
                "sourceLabels" | "targetLabels" => DataType::LargeBinary,
                _ => DataType::Utf8,
            },
            "uni.schema.indexes" if name == "properties" => DataType::LargeBinary,
            "uni.schema.constraints" => match name {
                "enabled" => DataType::Boolean,
                "properties" => DataType::LargeBinary,
                _ => DataType::Utf8,
            },
            "uni.schema.labelInfo" => match name {
                "nullable" | "indexed" | "unique" => DataType::Boolean,
                _ => DataType::Utf8,
            },
            // Node-yield procedures (search family): infer scalar yield
            // types via the canonical yield-name → Arrow-type table.
            // Node expansion happens at execution time in
            // `GraphProcedureCallExec`.
            n if super::procedure_call::is_node_yield_procedure_static(n) => {
                super::procedure_call::canonical_search_type(map_yield_to_canonical(name))
            }
            // Other uni.schema.indexes yields, unknown procedures, and fallback: all Utf8
            _ => DataType::Utf8,
        }
    };

    let fields: Vec<Field> = yield_items
        .iter()
        .map(|(name, alias)| {
            let col_name = alias.as_ref().unwrap_or(name);
            // The procedure's own declaration first, as the standalone call
            // types its columns (`GraphProcedureCallExec::build_schema`):
            // without it every plugin yield here was Utf8, and the row's
            // `Int` came back as the string `"1"`, so `result + 1` was `"11"`.
            procedures
                .filter(|_| !node_yield)
                .and_then(|r| {
                    super::procedure_call::declared_yield_field(r, procedure_name, name, col_name)
                })
                .unwrap_or_else(|| Field::new(col_name, infer_type(name), true))
        })
        .collect();

    Arc::new(Schema::new(fields))
}

/// Infer the output schema of a logical plan using UniSchema property metadata.
///
/// This is needed because correlated subqueries reference outer variables that
/// don't exist as physical columns at planning time, so we can't dry-run plan
/// the subquery to get its schema. Instead we walk the logical plan and use
/// `UniSchema` property metadata to infer types.
///
/// `procedures` types the yields of a `ProcedureCall` from the procedures'
/// declarations; without it they fall back to a built-in table and `Utf8`.
pub fn infer_logical_plan_schema(
    plan: &LogicalPlan,
    schema_info: &UniSchema,
    procedures: Option<&ProcedureRegistry>,
) -> SchemaRef {
    // Walk to outermost Project
    if let LogicalPlan::Project { projections, .. } = plan {
        let scopes = entity_scopes(plan, schema_info);
        let fields: Vec<Field> = projections
            .iter()
            .map(|(expr, alias)| {
                let name = alias.clone().unwrap_or_else(|| expr.to_string_repr());
                let dt = infer_expr_type(expr, schema_info, &scopes);
                Field::new(name, dt, true)
            })
            .collect();
        return Arc::new(Schema::new(fields));
    }

    // For non-Project plans, walk through wrapping nodes
    match plan {
        LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Distinct { input } => {
            infer_logical_plan_schema(input, schema_info, procedures)
        }

        LogicalPlan::ProcedureCall {
            procedure_name,
            yield_items,
            ..
        } => infer_procedure_call_schema(procedure_name, yield_items, schema_info, procedures),

        // Both arms return the same names. Without this a `CALL { … UNION … }`
        // exported no column, and read as a unit subquery it kept one row.
        LogicalPlan::Union { left, right, .. } => {
            let left = infer_logical_plan_schema(left, schema_info, procedures);
            let right = infer_logical_plan_schema(right, schema_info, procedures);
            let fields: Vec<Field> = left
                .fields()
                .iter()
                .map(|l| {
                    let dt = match right.field_with_name(l.name()).map(Field::data_type) {
                        Ok(r) if r == l.data_type() || *r == DataType::Null => {
                            l.data_type().clone()
                        }
                        Ok(r) if *l.data_type() == DataType::Null => r.clone(),
                        // Neither arm's type holds the other's values.
                        _ => DataType::LargeBinary,
                    };
                    Field::new(l.name(), dt, true)
                })
                .collect();
            Arc::new(Schema::new(fields))
        }

        _ => {
            // Fallback: empty schema
            Arc::new(Schema::empty())
        }
    }
}

/// The labels or edge types a plan variable is known to carry.
#[derive(Debug, Clone, PartialEq)]
enum VarScope {
    /// A vertex carrying every one of these labels.
    AllOf(Vec<String>),
    /// An entity carrying exactly one of these labels or edge types.
    OneOf(Vec<String>),
}

/// The scope of every entity variable `plan` binds, for typing its
/// properties.
///
/// `None` marks a name bound in more than one way — two scans with different
/// labels (a label disjunction plans as a `Union` of per-label scans), or a
/// projection, unwind or path that rebinds it — whose properties therefore
/// have no single declared type. A variable absent from the map is unknown
/// too: an import from the outer query, or an unlabelled scan.
fn entity_scopes(plan: &LogicalPlan, schema_info: &UniSchema) -> HashMap<String, Option<VarScope>> {
    fn bind(scopes: &mut HashMap<String, Option<VarScope>>, var: &str, scope: Option<VarScope>) {
        scopes
            .entry(var.to_string())
            .and_modify(|existing| {
                if *existing != scope {
                    *existing = None;
                }
            })
            .or_insert(scope);
    }
    fn walk(
        plan: &LogicalPlan,
        schema_info: &UniSchema,
        scopes: &mut HashMap<String, Option<VarScope>>,
    ) {
        match plan {
            LogicalPlan::Scan {
                labels, variable, ..
            }
            | LogicalPlan::FusedIndexScan {
                labels, variable, ..
            }
            | LogicalPlan::ScanMainByLabels {
                labels, variable, ..
            } => bind(scopes, variable, Some(VarScope::AllOf(labels.clone()))),
            LogicalPlan::ScanAll { variable, .. } | LogicalPlan::ExtIdLookup { variable, .. } => {
                bind(scopes, variable, None)
            }
            LogicalPlan::Traverse {
                target_variable,
                target_label_id,
                step_variable,
                edge_type_ids,
                is_variable_length,
                path_variable,
                ..
            } => {
                let target = schema_info
                    .label_name_by_id(*target_label_id)
                    .map(|l| VarScope::AllOf(vec![l.to_string()]));
                bind(scopes, target_variable, target);
                if let Some(step) = step_variable {
                    let types = (!is_variable_length).then(|| {
                        edge_type_ids
                            .iter()
                            .filter_map(|id| schema_info.edge_type_name_by_id_unified(*id))
                            .collect::<Vec<_>>()
                    });
                    let scope = types
                        .filter(|t| t.len() == edge_type_ids.len())
                        .map(VarScope::OneOf);
                    bind(scopes, step, scope);
                }
                if let Some(path) = path_variable {
                    bind(scopes, path, None);
                }
            }
            LogicalPlan::TraverseMainByType {
                type_names,
                target_variable,
                step_variable,
                is_variable_length,
                path_variable,
                ..
            } => {
                bind(scopes, target_variable, None);
                if let Some(step) = step_variable {
                    let scope = (!is_variable_length).then(|| VarScope::OneOf(type_names.clone()));
                    bind(scopes, step, scope);
                }
                if let Some(path) = path_variable {
                    bind(scopes, path, None);
                }
            }
            LogicalPlan::Unwind { variable, .. } => bind(scopes, variable, None),
            LogicalPlan::Project { projections, .. } => {
                for (expr, alias) in projections {
                    if let Some(alias) = alias
                        && !matches!(expr, Expr::Variable(v) if v == alias)
                    {
                        bind(scopes, alias, None);
                    }
                }
            }
            _ => {}
        }
        for child in plan.children() {
            walk(child, schema_info, scopes);
        }
    }
    let mut scopes = HashMap::new();
    walk(plan, schema_info, &mut scopes);
    scopes
}

/// Infer Arrow DataType for a Cypher expression using schema metadata.
///
/// A property is typed only from the labels or edge types its variable is
/// known to carry (`scopes`); anything else is the dynamically typed stored
/// value. Typing `s.v` from whichever label happened to declare a `v` read an
/// integer stored on an undeclared label as a float and a string as NULL.
fn infer_expr_type(
    expr: &Expr,
    schema_info: &UniSchema,
    scopes: &HashMap<String, Option<VarScope>>,
) -> DataType {
    use uni_common::core::schema::EntityScope;
    match expr {
        Expr::Property(base, key) => {
            let Expr::Variable(var) = base.as_ref() else {
                return DataType::LargeBinary;
            };
            let meta = match scopes.get(var.as_str()) {
                Some(Some(VarScope::AllOf(labels))) => {
                    schema_info.scoped_property_meta(EntityScope::AllOf(labels), key)
                }
                Some(Some(VarScope::OneOf(labels))) => {
                    schema_info.scoped_property_meta(EntityScope::OneOf(labels), key)
                }
                Some(None) | None => None,
            };
            meta.map_or(DataType::LargeBinary, |m| m.r#type.to_arrow())
        }
        Expr::BinaryOp { left, op, right } => match op {
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                let lt = infer_expr_type(left, schema_info, scopes);
                let rt = infer_expr_type(right, schema_info, scopes);
                // `+` also concatenates strings and lists, and `-` subtracts
                // temporals: only two numbers make a number.
                let numeric = |t: &DataType| t.is_integer() || t.is_floating();
                if numeric(&lt) && numeric(&rt) {
                    numeric_promotion(&lt, &rt)
                } else {
                    DataType::LargeBinary
                }
            }
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
            | BinaryOp::And
            | BinaryOp::Or => DataType::Boolean,
            _ => DataType::LargeBinary,
        },
        Expr::Literal(lit) => match lit {
            CypherLiteral::Integer(_) => DataType::Int64,
            CypherLiteral::Float(_) => DataType::Float64,
            CypherLiteral::String(_) => DataType::Utf8,
            CypherLiteral::Bool(_) => DataType::Boolean,
            CypherLiteral::Null => DataType::Null,
            CypherLiteral::Bytes(_) => DataType::LargeBinary,
        },
        Expr::Variable(_) => DataType::LargeBinary,
        Expr::FunctionCall { name, args, .. } => match name.to_lowercase().as_str() {
            "count" => DataType::Int64,
            // `sum` keeps an integer input integral until it overflows, when
            // it continues as a float, so an integer sum is a Cypher value
            // (as the planner's `_cypher_sum` returns it); `avg` of numbers
            // is a float. Either over a value of unknown type (or durations)
            // is whatever that value makes it.
            "sum" | "avg" => {
                let arg_type = args.first().map_or(DataType::LargeBinary, |arg| {
                    infer_expr_type(arg, schema_info, scopes)
                });
                match arg_type {
                    DataType::Float32 | DataType::Float64 => DataType::Float64,
                    t if t.is_integer() => DataType::Float64,
                    _ => DataType::LargeBinary,
                }
            }
            "min" | "max" => {
                if let Some(arg) = args.first() {
                    infer_expr_type(arg, schema_info, scopes)
                } else {
                    DataType::LargeBinary
                }
            }
            "tostring" | "trim" | "ltrim" | "rtrim" | "tolower" | "toupper" | "left" | "right"
            | "substring" | "replace" | "reverse" | "type" => DataType::Utf8,
            "tointeger" | "toint" | "size" | "length" | "id" => DataType::Int64,
            "tofloat" => DataType::Float64,
            // Numeric statistical aggregates always yield Float64.
            "stdev" | "stddev" | "stdevp" | "stddevp" | "variance" | "variancep" => {
                DataType::Float64
            }
            "toboolean" => DataType::Boolean,
            _ => DataType::LargeBinary,
        },
        _ => DataType::LargeBinary,
    }
}

/// Numeric type promotion for binary arithmetic.
fn numeric_promotion(left: &DataType, right: &DataType) -> DataType {
    match (left, right) {
        (DataType::Float64, _) | (_, DataType::Float64) => DataType::Float64,
        (DataType::Float32, _) | (_, DataType::Float32) => DataType::Float64,
        (DataType::Int64, _) | (_, DataType::Int64) => DataType::Int64,
        (DataType::Int32, _) | (_, DataType::Int32) => DataType::Int64,
        _ => DataType::Int64,
    }
}

/// Whether [`evaluate_simple_expr`] can evaluate `expr` with no row in scope.
///
/// True for literals, parameters, lists and maps of such, unary and binary
/// operators over them, and built-in scalar functions of them — every constant
/// a query writes as an operator argument, including a negative literal (which
/// the parser produces as a unary minus over a literal). False for anything
/// that reads a row: a variable, a property, a subquery.
pub(crate) fn is_simple_evaluable(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) | Expr::Parameter(_) => true,
        Expr::List(items) => items.iter().all(is_simple_evaluable),
        Expr::Map(entries) => entries.iter().all(|(_, v)| is_simple_evaluable(v)),
        Expr::UnaryOp { expr, .. } => is_simple_evaluable(expr),
        Expr::BinaryOp { left, right, .. } => {
            is_simple_evaluable(left) && is_simple_evaluable(right)
        }
        Expr::FunctionCall {
            name,
            args,
            distinct: false,
            window_spec: None,
        } => {
            uni_query_functions::expr_eval::is_scalar_function(name)
                && args.iter().all(is_simple_evaluable)
        }
        _ => false,
    }
}

/// Evaluate a simple expression to get a `uni_common::Value`.
///
/// Supports:
/// - Literal values
/// - Parameter references ($param)
/// - Variable references (node/edge variables from MATCH)
/// - Literal lists
/// - Literal maps ({key: value, ...})
/// - Unary (`-x`, `NOT x`) and binary operators over any of these
/// - Built-in scalar functions of any of these, and the functions `functions`
///   resolves (the statement's plugin scalars and custom functions, as the
///   row evaluator resolves them); any other function is refused as unknown
///
/// [`is_simple_evaluable`] says which expressions need no `outer_values`.
pub(crate) fn evaluate_simple_expr(
    expr: &Expr,
    params: &uni_common::Params,
    outer_values: &HashMap<String, Value>,
    functions: &uni_query_functions::expr_eval::ScalarFallback<'_>,
) -> DFResult<Value> {
    match expr {
        Expr::Literal(lit) => Ok(lit.to_value()),

        Expr::Parameter(name) => params.get(name).cloned().ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(format!("Parameter '{}' not found", name))
        }),

        Expr::Variable(name) => {
            // Node variables are stored as "{name}._vid" in outer_values
            let vid_key = format!("{}._vid", name);
            if let Some(val) = outer_values.get(&vid_key) {
                return Ok(val.clone());
            }
            // Fall back to plain name (edge variables, scalar columns)
            outer_values.get(name).cloned().ok_or_else(|| {
                datafusion::error::DataFusionError::Execution(format!(
                    "Variable '{}' not found in scope (looked for '{}' and '{}')",
                    name, vid_key, name
                ))
            })
        }

        Expr::List(items) => {
            let values: Vec<Value> = items
                .iter()
                .map(|item| evaluate_simple_expr(item, params, outer_values, functions))
                .collect::<DFResult<_>>()?;
            Ok(Value::List(values))
        }

        Expr::Map(entries) => {
            let map: HashMap<String, Value> = entries
                .iter()
                .map(|(k, v)| {
                    evaluate_simple_expr(v, params, outer_values, functions)
                        .map(|val| (k.clone(), val))
                })
                .collect::<DFResult<_>>()?;
            Ok(Value::Map(map))
        }

        Expr::UnaryOp { op, expr: inner } => {
            let value = evaluate_simple_expr(inner, params, outer_values, functions)?;
            eval_simple_unary(op, value)
        }

        Expr::BinaryOp { left, op, right } => {
            let l = evaluate_simple_expr(left, params, outer_values, functions)?;
            let r = evaluate_simple_expr(right, params, outer_values, functions)?;
            uni_query_functions::expr_eval::eval_binary_op(&l, op, &r)
                .map_err(crate::typed_error::df_error)
        }

        Expr::FunctionCall {
            name,
            args,
            distinct: false,
            window_spec: None,
        } => {
            let values = args
                .iter()
                .map(|arg| evaluate_simple_expr(arg, params, outer_values, functions))
                .collect::<DFResult<Vec<_>>>()?;
            let result = if uni_query_functions::expr_eval::is_scalar_function(name) {
                uni_query_functions::expr_eval::eval_scalar_function(name, &values, None)
            } else {
                functions(name, &values.iter().collect::<Vec<_>>()).unwrap_or_else(|| {
                    Err(anyhow::Error::new(crate::query::df_expr::unknown_function(
                        name,
                    )))
                })
            };
            result.map_err(crate::typed_error::df_error)
        }

        _ => Err(datafusion::error::DataFusionError::Execution(format!(
            "Unsupported expression type for procedure argument: {:?}",
            expr
        ))),
    }
}

/// Applies `-` or `NOT` to an evaluated constant, with Cypher's NULL rules.
///
/// `-i64::MIN` is an overflow error rather than a wrapped value.
fn eval_simple_unary(op: &uni_cypher::ast::UnaryOp, value: Value) -> DFResult<Value> {
    use uni_cypher::ast::UnaryOp;
    let err = |msg: String| datafusion::error::DataFusionError::Execution(msg);
    match (op, value) {
        (_, Value::Null) => Ok(Value::Null),
        (UnaryOp::Neg, Value::Int(i)) => i
            .checked_neg()
            .map(Value::Int)
            .ok_or_else(|| err(format!("integer overflow negating {i}"))),
        (UnaryOp::Neg, Value::Float(f)) => Ok(Value::Float(-f)),
        (UnaryOp::Not, Value::Bool(b)) => Ok(Value::Bool(!b)),
        (UnaryOp::Neg, other) => Err(err(format!("cannot negate {other:?}"))),
        (UnaryOp::Not, other) => Err(err(format!("NOT requires a boolean, got {other:?}"))),
    }
}

/// Merge edge property metadata across multiple edge types.
///
/// When a traversal spans several edge types, property columns must accommodate
/// all of them. This function collects property metadata from each type and
/// resolves conflicts: if two types define the same property with different
/// data types, the merged type widens to `CypherValue`. Nullability is merged
/// with OR (if either is nullable, the result is nullable).
/// Target-vertex property types a traversal can rely on without a target label.
///
/// The planner collapses a multi-label edge endpoint to "no label", which left
/// the target's properties untyped (`LargeBinary`) and so read through the
/// per-vertex map path. But the edge type *declares* its endpoints, so the
/// candidate labels are known even when the pattern names none -- the same
/// source the unlabelled-source narrowing draws on, read from the other end.
///
/// Returns the candidate labels and their merged property metadata, and only
/// when every candidate declares every requested property at the same type.
/// Anything less returns `None` and leaves the caller on the untyped path:
/// a label that lacks the column cannot be scanned for it (the read fails with
/// `No field named ...`), and two labels that disagree on its type cannot share
/// one Arrow column. Being wrong here yields a silently absent value rather than
/// an error, so the bar is unanimity, not a best guess.
pub fn uniform_target_schema_props(
    uni_schema: &UniSchema,
    edge_type_ids: &[u32],
    direction: Direction,
    target_properties: &[String],
) -> Option<(
    Vec<String>,
    HashMap<String, uni_common::core::schema::PropertyMeta>,
)> {
    // `_all_props` is a whole-entity request with no columnar form.
    if target_properties.is_empty() || target_properties.iter().any(|p| p == "_all_props") {
        return None;
    }

    let mut labels: Vec<String> = Vec::new();
    let mut sorted_ids = edge_type_ids.to_vec();
    sorted_ids.sort_unstable();
    for edge_type_id in sorted_ids {
        let name = uni_schema.edge_type_name_by_id_unified(edge_type_id)?;
        let meta = uni_schema.resolve_edge_type(name.as_str())?;
        // Traversing outgoing lands on the declared destination, incoming on the
        // declared source; an undirected hop can land on either.
        let sides: &[&Vec<String>] = match direction {
            Direction::Outgoing => &[&meta.dst_labels],
            Direction::Incoming => &[&meta.src_labels],
            Direction::Both => &[&meta.src_labels, &meta.dst_labels],
        };
        for side in sides {
            if side.is_empty() {
                // An undeclared endpoint means the target could be anything.
                return None;
            }
            labels.extend(side.iter().cloned());
        }
    }
    labels.sort_unstable();
    labels.dedup();
    if labels.is_empty() {
        return None;
    }

    let merged = merged_label_props(uni_schema, &labels, target_properties)?;
    Some((labels, merged))
}

/// Merge the given labels' metadata for the given properties, when they agree.
///
/// `None` unless every label declares every property at the same type -- the
/// same bar [`uniform_target_schema_props`] applies, exposed separately so the
/// read path can resolve the very types the schema was built from. The two must
/// not drift: a column typed one way and produced another fails the batch.
pub fn merged_label_props(
    uni_schema: &UniSchema,
    labels: &[String],
    properties: &[String],
) -> Option<HashMap<String, uni_common::core::schema::PropertyMeta>> {
    let mut merged: HashMap<String, uni_common::core::schema::PropertyMeta> = HashMap::new();
    for prop in properties {
        let mut agreed: Option<uni_common::core::schema::PropertyMeta> = None;
        for label in labels {
            let meta = uni_schema.properties.get(label.as_str())?.get(prop)?;
            match &mut agreed {
                Some(acc) => {
                    if acc.r#type != meta.r#type {
                        return None;
                    }
                    acc.nullable |= meta.nullable;
                }
                None => agreed = Some(meta.clone()),
            }
        }
        merged.insert(prop.clone(), agreed?);
    }
    Some(merged)
}

/// The property columns a traversal over `edge_type_ids` reads, typed.
///
/// Every property any of the edge types declares is listed, so the read
/// treats it as a column rather than an overflow-only name. Its type is the
/// declared one only when every edge type in scope declares it at that type:
/// an edge of a type that does not (a schemaless type, or one declaring it
/// differently) stores whatever was written, and typing its column from a
/// sibling type's declaration read an integer above 2^53 as a rounded float
/// and a string as NULL. Those properties are typed `CypherValue`.
pub fn merged_edge_schema_props(
    uni_schema: &UniSchema,
    edge_type_ids: &[u32],
) -> HashMap<String, uni_common::core::schema::PropertyMeta> {
    use uni_common::core::schema::{DataType as UniDataType, EntityScope};
    let mut sorted_ids = edge_type_ids.to_vec();
    sorted_ids.sort_unstable();
    sorted_ids.dedup();
    // An id with no name stays in scope as an alternative declaring nothing.
    let names: Vec<String> = sorted_ids
        .iter()
        .map(|id| {
            uni_schema
                .edge_type_name_by_id_unified(*id)
                .unwrap_or_default()
        })
        .collect();

    let mut merged: HashMap<String, uni_common::core::schema::PropertyMeta> = HashMap::new();
    for name in &names {
        let Some(props) = uni_schema.properties.get(name.as_str()) else {
            continue;
        };
        for (prop_name, meta) in props {
            if merged.contains_key(prop_name) {
                continue;
            }
            let entry = match uni_schema.scoped_property_meta(EntityScope::OneOf(&names), prop_name)
            {
                Some(agreed) => {
                    let mut agreed = agreed.clone();
                    agreed.nullable = names.iter().any(|n| {
                        uni_schema
                            .properties
                            .get(n.as_str())
                            .and_then(|p| p.get(prop_name))
                            .is_some_and(|m| m.nullable)
                    });
                    agreed
                }
                None => {
                    let mut dynamic = meta.clone();
                    dynamic.r#type = UniDataType::CypherValue;
                    dynamic.nullable = true;
                    dynamic
                }
            };
            merged.insert(prop_name.clone(), entry);
        }
    }

    merged
}

// ---------------------------------------------------------------------------
// Shared key extraction for Locy operators (Priority, Fold, BestBy, Fixpoint)
// ---------------------------------------------------------------------------

/// A hashable scalar key extracted from an Arrow array row.
///
/// Used across Locy operators for grouping and deduplication.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum ScalarKey {
    Null,
    Bool(bool),
    Int64(i64),
    Utf8(String),
    Binary(Vec<u8>),
}

/// Extract a composite key from a row of a `RecordBatch`.
///
/// For each column index in `key_indices`, reads the scalar value at `row_idx`
/// and converts it to a `ScalarKey`. Float64 values are hashed by their bit
/// representation for exact grouping.
pub(crate) fn extract_scalar_key(
    batch: &RecordBatch,
    key_indices: &[usize],
    row_idx: usize,
) -> Vec<ScalarKey> {
    use arrow::array::Array;
    key_indices
        .iter()
        .map(|&col_idx| {
            let col = batch.column(col_idx);
            if col.is_null(row_idx) {
                return ScalarKey::Null;
            }
            match col.data_type() {
                arrow_schema::DataType::Boolean => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::BooleanArray>()
                        .unwrap();
                    ScalarKey::Bool(arr.value(row_idx))
                }
                arrow_schema::DataType::Int64 => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap();
                    ScalarKey::Int64(arr.value(row_idx))
                }
                arrow_schema::DataType::Utf8 => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>()
                        .unwrap();
                    ScalarKey::Utf8(arr.value(row_idx).to_string())
                }
                arrow_schema::DataType::LargeBinary => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::LargeBinaryArray>()
                        .unwrap();
                    ScalarKey::Binary(arr.value(row_idx).to_vec())
                }
                arrow_schema::DataType::Float64 => {
                    // Hash f64 as bits for grouping
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::Float64Array>()
                        .unwrap();
                    ScalarKey::Int64(arr.value(row_idx).to_bits() as i64)
                }
                arrow_schema::DataType::LargeUtf8 => {
                    let arr = col
                        .as_any()
                        .downcast_ref::<arrow_array::LargeStringArray>()
                        .unwrap();
                    ScalarKey::Utf8(arr.value(row_idx).to_string())
                }
                _ => {
                    // Fallback (including Struct): use arrow display formatter
                    let formatter = arrow::util::display::ArrayFormatter::try_new(
                        col.as_ref(),
                        &arrow::util::display::FormatOptions::default(),
                    );
                    match formatter {
                        Ok(f) => ScalarKey::Utf8(f.value(row_idx).to_string()),
                        // #233 listed this as a silent wrong answer: the key is
                        // distinct per row within a batch (so DISTINCT and
                        // GROUP BY stop deduplicating) and collides across
                        // batches at the same index. Both are true *if* the
                        // formatter can fail. Measured against arrow 58: it
                        // cannot — `make_default_display_index` covers every
                        // `DataType` the crate defines, so there is no array
                        // this can be reached with. Kept as defense in depth
                        // and pinned by `array_formatter_covers_every_key_type`
                        // below, which fails if an arrow upgrade ever
                        // reintroduces an unformattable type. Do not treat
                        // this as a live defect without first making that test
                        // fail.
                        Err(_) => ScalarKey::Utf8(format!("opaque@{row_idx}")),
                    }
                }
            }
        })
        .collect()
}

// `calculate_score` moved to `uni-query-functions::similar_to` (a pure
// leaf module). Re-export for back-compat with code that imports it via
// `df_graph::common::calculate_score`.
pub use uni_query_functions::similar_to::calculate_score;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{LargeBinaryArray, UInt64Array};
    use arrow_schema::Schema;

    /// A null node is no vertex, whatever its placeholder `_vid` child holds.
    ///
    /// The null of an absent entity is on the struct; the child is written as
    /// 0, and read alone it named the vertex 0.
    #[test]
    fn a_null_node_struct_has_no_vid() {
        let vid = Arc::new(Field::new("_vid", DataType::UInt64, false));
        let nodes = arrow_array::StructArray::new(
            vec![vid].into(),
            vec![Arc::new(UInt64Array::from(vec![7, 0, 0])) as arrow_array::ArrayRef],
            Some(vec![true, false, true].into()),
        );
        let vids = column_as_vid_array(&nodes).expect("a node struct has vids");
        assert_eq!(
            vids.iter().collect::<Vec<_>>(),
            vec![Some(7), None, Some(0)]
        );
    }

    /// Every type reaching `extract_scalar_key`'s catch-all is formattable.
    ///
    /// #233 listed the `opaque@{row_idx}` fallback as a silent wrong answer.
    /// It is unreachable in arrow 58: `ArrayFormatter::try_new` succeeds for
    /// every `DataType` the crate defines, so the fallback cannot produce a
    /// grouping key. This pins that, rather than the fallback's behaviour —
    /// if an arrow upgrade introduces an unformattable type, the fallback
    /// becomes live and this test says so.
    #[test]
    fn array_formatter_covers_every_key_type() {
        use arrow::util::display::{ArrayFormatter, FormatOptions};
        use arrow_array::types::Int32Type;
        use arrow_array::{
            Array, ArrayRef, BooleanArray, DictionaryArray, Float64Array, Int64Array, ListArray,
            MapArray, StringArray, StructArray,
        };

        let opts = FormatOptions::default();

        // The arms `extract_scalar_key` handles explicitly, plus the nested
        // and encoded types that fall through to the formatter.
        let mut cases: Vec<(&str, ArrayRef)> = vec![
            ("Boolean", Arc::new(BooleanArray::from(vec![true]))),
            ("Int64", Arc::new(Int64Array::from(vec![1i64]))),
            ("Float64", Arc::new(Float64Array::from(vec![1.0f64]))),
            ("Utf8", Arc::new(StringArray::from(vec!["a"]))),
            (
                "LargeBinary",
                Arc::new(LargeBinaryArray::from(vec![&b"a"[..]])),
            ),
            ("UInt64", Arc::new(UInt64Array::from(vec![1u64]))),
        ];

        cases.push((
            "Struct",
            Arc::new(StructArray::from(vec![(
                Arc::new(Field::new("f", DataType::Int64, true)),
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            )])),
        ));
        cases.push((
            "List",
            Arc::new(ListArray::from_iter_primitive::<
                arrow_array::types::Int64Type,
                _,
                _,
            >(vec![Some(vec![Some(1)])])),
        ));
        let dict: DictionaryArray<Int32Type> = vec!["a"].into_iter().collect();
        cases.push(("Dictionary", Arc::new(dict)));

        // A Map array, which the catch-all also routes to the formatter.
        let map = {
            let keys = StringArray::from(vec!["k"]);
            let vals = Int64Array::from(vec![1i64]);
            let entries = StructArray::from(vec![
                (
                    Arc::new(Field::new("keys", DataType::Utf8, false)),
                    Arc::new(keys) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("values", DataType::Int64, true)),
                    Arc::new(vals) as ArrayRef,
                ),
            ]);
            let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
            let offsets = arrow::buffer::OffsetBuffer::new(vec![0, 1].into());
            MapArray::try_new(field, offsets, entries, None, false)
                .expect("map array should be valid")
        };
        cases.push(("Map", Arc::new(map)));

        for (name, arr) in cases {
            assert!(
                ArrayFormatter::try_new(arr.as_ref(), &opts).is_ok(),
                "{name} ({}) is not formattable, so extract_scalar_key's \
                 fallback is now reachable and produces a per-row grouping \
                 key — see the comment at the fallback site",
                arr.data_type()
            );
        }
    }

    /// An outer column the decoder cannot read fails the subquery's
    /// parameter extraction instead of binding the parameter to `NULL`.
    #[test]
    fn test_extract_row_params_undecodable_column_is_an_error() {
        let arr = arrow_array::Decimal128Array::from(vec![Some(1_i128)]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "d",
            arr.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).expect("batch");
        assert!(extract_row_params(&batch, 0).is_err());
    }

    #[test]
    fn test_extract_row_params_loses_uint64_to_int() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n._vid",
            DataType::UInt64,
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(UInt64Array::from(vec![Some(7)]))])
            .expect("batch should be valid");

        let params = extract_row_params(&batch, 0).unwrap();
        assert_eq!(params.get("n._vid"), Some(&Value::Int(7)));
    }

    #[test]
    fn test_extract_row_params_decodes_largebinary_to_map() {
        let encoded = uni_common::cypher_value_codec::encode(&Value::Map(HashMap::new()));
        let schema = Arc::new(Schema::new(vec![Field::new(
            "m._all_props",
            DataType::LargeBinary,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(LargeBinaryArray::from(vec![Some(
                encoded.as_slice(),
            )]))],
        )
        .expect("batch should be valid");

        let params = extract_row_params(&batch, 0).unwrap();
        assert_eq!(
            params.get("m._all_props"),
            Some(&Value::Map(HashMap::new()))
        );
    }

    /// Batches that share buffers are charged once, not once each.
    ///
    /// This is the defect `BatchFootprint` exists for, pinned directly rather
    /// than only through a query. One 10 000-element string array is sliced into
    /// 10 000 one-row batches — the shape a join emits when it produces a row at
    /// a time — and every one of them points into the same allocation.
    ///
    /// `get_array_memory_size` charges each of them the whole parent, so the sum
    /// is ~10 000x the truth; that is what exhausted a 1 GiB pool on ten
    /// thousand rows. The footprint must land within a small factor of a *single*
    /// batch's own cost, and the assertion is written against the per-batch
    /// figure rather than an absolute byte count so it cannot rot when Arrow's
    /// padding changes.
    #[test]
    fn shared_buffers_are_charged_once() {
        use arrow_array::StringArray;

        const N: usize = 10_000;
        let values: StringArray = (0..N)
            .map(|i| Some(format!("a-value-long-enough-to-allocate-{i}")))
            .collect();
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let whole = RecordBatch::try_new(schema, vec![Arc::new(values)]).unwrap();

        let rows: Vec<RecordBatch> = (0..N).map(|i| whole.slice(i, 1)).collect();
        let naive: usize = rows.iter().map(RecordBatch::get_array_memory_size).sum();
        let mut footprint = BatchFootprint::new();
        let charged: usize = rows.iter().map(|b| footprint.add(b)).sum();
        let one = whole.get_array_memory_size();

        assert!(
            naive > one * 1000,
            "the fixture must actually exhibit the over-count this guards against: \
             {N} shared slices summed to {naive} against a parent of {one}"
        );
        assert!(
            charged <= one * 2,
            "shared buffers were charged more than once: {charged} for slices of a \
             {one}-byte parent"
        );
    }

    /// ...and a batch that shares nothing is still charged for what it holds.
    ///
    /// The control. Without it, `add` returning zero unconditionally would
    /// satisfy the test above.
    #[test]
    fn unshared_batches_are_each_charged() {
        use arrow_array::StringArray;

        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, true)]));
        let mut footprint = BatchFootprint::new();
        let mut total = 0;
        for i in 0..10 {
            let values: StringArray = (0..1000)
                .map(|j| Some(format!("independent-allocation-{i}-{j}")))
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(values)]).unwrap();
            total += footprint.add(&batch);
        }
        assert!(
            total > 10 * 1000 * 20,
            "ten independent 1 000-row arrays were charged only {total} bytes"
        );
    }
}
