// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Physical execution plans that dispatch graph reads against
//! plugin-registered `CatalogTable`s (M5 Batch 2 follow-up #6 — virtual
//! label-id allocation).
//!
//! When the planner encounters a `MATCH (n:External)` whose label is
//! not in the native schema, follow-up #5 consults registered
//! `CatalogProvider` / `ReplacementScanProvider`s for a claim. This
//! file implements the "what happens after the claim succeeds" leg:
//! a virtual `u16` label-id is allocated on `PluginRegistry`, the
//! claiming `CatalogTable` is stashed alongside, and at physical-plan
//! time `CatalogVertexScanExec` adapts that table's rows into the
//! graph-row schema convention every downstream operator expects
//! (`{var}._vid`, `{var}._labels`, `{var}.<prop>` columns).
//!
//! ## Adaptation contract
//!
//! - `_vid` (UInt64) is **synthesized** per row as
//!   `(virtual_label_id as u64) << 48 | row_offset`. The high-16-bit
//!   encoding makes virtual vids unambiguously distinguishable from
//!   native vids (sequentially allocated from 0, well below
//!   `0xFF00_0000_0000_0000`). Row offset increments across batches
//!   within a single `execute()` call via an `AtomicU64`.
//! - A scan reads every row, in the order the table gives them, and the
//!   table is never handed a filter or a limit: with rows left out, a row
//!   would have another offset and so another id than in the reads of
//!   relationship ends. The planner filters the adapted rows.
//! - `_labels` is **synthesized** as a single-element `[label_name]`
//!   `List<Utf8>` per row.
//! - Property columns are projected from the catalog table's columns
//!   by name match (`prop` ↔ table column named `prop`), then renamed
//!   to the `{var}.{prop}` convention. Properties the table does not
//!   expose materialize as null columns of `Utf8` type (loose typing
//!   for now; tighten when the planner gains a property-type oracle
//!   for virtual labels).
//! - As one label of `(n:A|B)` the scan has the columns of a scan of the main
//!   table instead (`CatalogVertexScanExec::try_new_untyped`), which the other
//!   labels are read from.
//! - Reserved system column names (`_vid`, `_labels`, etc., and any
//!   name starting with `_`) on the catalog table are rejected at
//!   constructor time — they would collide with our synthesized
//!   columns and silently produce wrong results.
//!
//! ## Edges
//!
//! `CatalogEdgeScanExec` follows the same pattern but synthesizes
//! `_eid`, `_src_vid`, `_dst_vid` columns. The catalog table MUST
//! declare `src_id` and `dst_id` columns (Int64 or UInt64) so the
//! exec can populate `_src_vid`/`_dst_vid`. Without them the
//! constructor errors immediately.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

use arrow_array::builder::{LargeBinaryBuilder, ListBuilder};
use arrow_array::{ArrayRef, RecordBatch, StringArray, UInt64Array, new_null_array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{Stream, StreamExt};
use uni_common::Properties;
use uni_common::arrow_value::{CellType, cell_to_value};
use uni_common::core::id::{Eid, Vid};
use uni_common::{Value, cypher_value_codec};
use uni_plugin::metered::OperatorMeter;
use uni_plugin::traits::catalog::CatalogTable;

use crate::query::df_graph::GraphExecutionContext;
use crate::query::df_graph::common::{
    column_as_vid_array, compute_plan_properties, exec_err, labels_data_type,
};
use crate::query::df_graph::scan::GraphScanExec;

/// Per-row virtual-vid base. Encodes the label id in the high 16 bits.
#[inline]
fn virtual_vid_base(virtual_label_id: u16) -> u64 {
    (virtual_label_id as u64) << 48
}

/// Verify the catalog table's schema has no reserved column names.
///
/// A column has the type the table gives it, so of one called `a._vid` neither
/// the name nor the type would tell that it is no identity.
/// Returns the offending name on failure so the caller can surface it.
fn check_no_reserved_columns(schema: &SchemaRef) -> Result<(), String> {
    for field in schema.fields() {
        if field.name().starts_with('_') || field.name().contains("._") {
            return Err(field.name().clone());
        }
    }
    Ok(())
}

/// Build the `{variable}.{prop}` property fields of an adapted output schema.
///
/// Property types are resolved by name against the catalog table's schema;
/// properties the table does not expose materialize as nullable `Utf8`.
/// Names listed in `skip` are surfaced via synthesized system columns instead
/// and must not be double-projected.
fn property_fields(
    variable: &str,
    properties: &[String],
    table_schema: &SchemaRef,
    skip: &[&str],
) -> Vec<Field> {
    let table_by_name: HashMap<&str, &Field> = table_schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.as_ref()))
        .collect();
    let mut fields = Vec::with_capacity(properties.len());
    for prop in properties {
        if skip.contains(&prop.as_str()) {
            continue;
        }
        let col_name = format!("{variable}.{prop}");
        let (dtype, nullable) = match table_by_name.get(prop.as_str()) {
            Some(f) => (f.data_type().clone(), true),
            None => (DataType::Utf8, true),
        };
        fields.push(Field::new(&col_name, dtype, nullable));
    }
    fields
}

/// Open a catalog table scan, mapping an empty projection to "all columns".
///
/// The table is asked for every row, without a filter or a limit: the position
/// of a row gives its node or relationship an id, and a scan that leaves rows
/// out moves the others up. Whoever filters does it on the adapted rows.
fn scan_table(
    table: &dyn CatalogTable,
    projection: &[usize],
) -> DFResult<SendableRecordBatchStream> {
    let projection_opt = if projection.is_empty() {
        None
    } else {
        Some(projection)
    };
    table.scan(projection_opt, &[], None).map_err(|e| {
        crate::typed_error::df_error_with(format!("CatalogTable::scan failed: {e}"), e)
    })
}

/// Opens a scan of every row of the label `entry`, with all its columns.
///
/// The position of a row is the offset in the id of its node.
///
/// # Errors
///
/// Returns an error if the table declares a reserved column, or if the plugin
/// refuses the scan.
fn scan_vertices(
    entry: &uni_plugin::registry::VirtualEntry,
) -> DFResult<SendableRecordBatchStream> {
    check_no_reserved_columns(&entry.table.schema()).map_err(|bad| {
        datafusion::error::DataFusionError::Execution(format!(
            "CatalogTable for label `{}` declares reserved column `{bad}`",
            entry.name
        ))
    })?;
    scan_table(entry.table.as_ref(), &[])
}

// ── Single nodes and relationships ───────────────────────────────────

/// The plugin's label that the node `vid` has, or `None` for a stored node.
pub(super) fn virtual_label_of(
    graph_ctx: &GraphExecutionContext,
    vid: Vid,
) -> Option<uni_plugin::registry::VirtualEntry> {
    let id = u16::try_from(vid.as_u64() >> 48).ok()?;
    uni_common::core::schema::is_virtual_label_id(id)
        .then(|| {
            graph_ctx
                .planner_env()
                .plugin_registry
                .virtual_label_by_id(id)
        })
        .flatten()
}

/// The non-null values of `row` in `columns`, each under its property's name.
fn virtual_properties(
    columns: &[(String, CellType<'_>, &ArrayRef)],
    row: usize,
) -> DFResult<Properties> {
    let mut props = Properties::new();
    for (name, cell, column) in columns {
        let value = cell_to_value(column.as_ref(), row, *cell).map_err(exec_err)?;
        if !value.is_null() {
            props.insert(name.clone(), value);
        }
    }
    Ok(props)
}

/// The properties of the nodes `vids`, which plugins serve.
///
/// A node the plugin has no row for is left out. `properties` are those to
/// read, where `_all_props` stands for every one.
///
/// # Errors
///
/// Returns an error if a plugin's scan fails, if a value has no counterpart, or
/// if the statement runs out of time.
pub(super) async fn read_virtual_vertices(
    graph_ctx: &GraphExecutionContext,
    vids: &HashSet<Vid>,
    properties: &[String],
) -> DFResult<HashMap<Vid, Properties>> {
    let every = properties.iter().any(|p| p == "_all_props");
    let label_ids: BTreeSet<u64> = vids.iter().map(|vid| vid.as_u64() >> 48).collect();
    let mut found = HashMap::with_capacity(vids.len());
    for label_id in label_ids {
        let mut next = label_id << 48;
        let Some(entry) = virtual_label_of(graph_ctx, Vid::from(next)) else {
            continue;
        };
        let mut rows = scan_vertices(&entry)?;
        while let Some(batch) = rows.next().await {
            let batch = batch?;
            graph_ctx.check_timeout().map_err(exec_err)?;
            let schema = batch.schema();
            let columns: Vec<_> = schema
                .fields()
                .iter()
                .zip(batch.columns())
                .filter(|(field, _)| every || properties.contains(field.name()))
                .map(|(field, column)| {
                    (field.name().clone(), CellType::plugin(field, false), column)
                })
                .collect();
            for row in 0..batch.num_rows() {
                let vid = Vid::from(next + row as u64);
                if vids.contains(&vid) {
                    found.insert(vid, virtual_properties(&columns, row)?);
                }
            }
            next += batch.num_rows() as u64;
        }
    }
    Ok(found)
}

/// The names of the properties that the relationships in `table` have.
pub(crate) fn edge_properties(table: &dyn CatalogTable) -> Vec<String> {
    let schema = table.schema();
    let names = schema.fields().iter().map(|field| field.name());
    names
        .filter(|name| !matches!(name.as_str(), "src_id" | "dst_id"))
        .cloned()
        .collect()
}

/// The rows of a [`CatalogEdgeScanExec`] over a type, read as relationships.
pub(super) struct VirtualEdgeRows<'b> {
    eids: Cow<'b, UInt64Array>,
    starts: Cow<'b, UInt64Array>,
    ends: Cow<'b, UInt64Array>,
    columns: Vec<(String, CellType<'b>, &'b ArrayRef)>,
}

impl<'b> VirtualEdgeRows<'b> {
    /// Reads `batch`, whose columns are named after the variable `variable`.
    pub(super) fn new(batch: &'b RecordBatch, variable: &str) -> DFResult<Self> {
        let ids = |i: usize| column_as_vid_array(batch.column(i).as_ref());
        let columns = batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .skip(3)
            .map(|(field, column)| {
                let name = field
                    .name()
                    .strip_prefix(variable)
                    .and_then(|rest| rest.strip_prefix('.'))
                    .unwrap_or(field.name());
                (name.to_string(), CellType::plugin(field, false), column)
            })
            .collect();
        Ok(Self {
            eids: ids(0)?,
            starts: ids(1)?,
            ends: ids(2)?,
            columns,
        })
    }

    /// The relationship of `row`, its start and its end.
    pub(super) fn ids(&self, row: usize) -> (Eid, Vid, Vid) {
        (
            Eid::from(self.eids.value(row)),
            Vid::from(self.starts.value(row)),
            Vid::from(self.ends.value(row)),
        )
    }

    /// The properties of `row` that are not null.
    pub(super) fn properties(&self, row: usize) -> DFResult<Properties> {
        virtual_properties(&self.columns, row)
    }
}

/// A relationship that a plugin serves, as a path holds it.
#[derive(Debug)]
pub(crate) struct VirtualEdge {
    pub(crate) type_name: String,
    pub(crate) start: Vid,
    pub(crate) end: Vid,
    pub(crate) properties: Properties,
}

/// Whether a plugin serves the relationship `eid`.
pub(super) fn is_virtual_edge(eid: Eid) -> bool {
    u32::try_from(eid.as_u64() >> 32).is_ok_and(uni_common::core::edge_type::is_virtual_edge_type)
}

/// The relationships `eids`, which plugins serve.
///
/// # Errors
///
/// Returns an error if a plugin's scan fails, if a value has no counterpart, or
/// if the statement runs out of time.
pub(super) async fn read_virtual_edges(
    graph_ctx: &GraphExecutionContext,
    eids: &HashSet<Eid>,
) -> DFResult<HashMap<Eid, VirtualEdge>> {
    let type_ids: BTreeSet<u32> = eids
        .iter()
        .filter_map(|eid| u32::try_from(eid.as_u64() >> 32).ok())
        .collect();
    let registry = &graph_ctx.planner_env().plugin_registry;
    let mut found = HashMap::with_capacity(eids.len());
    for id in type_ids {
        let Some(entry) = registry.virtual_edge_type_by_id(id) else {
            continue;
        };
        let name = entry.name.as_str();
        let scan = CatalogEdgeScanExec::every_property(&entry, id).map_err(exec_err)?;
        let mut rows = scan.open()?;
        while let Some(batch) = rows.next().await {
            let batch = batch?;
            graph_ctx.check_timeout().map_err(exec_err)?;
            let rows = VirtualEdgeRows::new(&batch, name)?;
            for row in 0..batch.num_rows() {
                let (eid, start, end) = rows.ids(row);
                if eids.contains(&eid) {
                    let edge = VirtualEdge {
                        type_name: name.to_string(),
                        start,
                        end,
                        properties: rows.properties(row)?,
                    };
                    found.insert(eid, edge);
                }
            }
        }
    }
    Ok(found)
}

// ── Vertex scan ──────────────────────────────────────────────────────

/// Adapts a virtual-label `CatalogTable` into a graph-row-shaped
/// vertex scan. See module docs for the adaptation contract.
pub struct CatalogVertexScanExec {
    table: Arc<dyn CatalogTable>,
    virtual_label_id: u16,
    label_name: String,
    variable: String,
    /// Properties to project, in output order. Each must either match
    /// a catalog-table column name (case-sensitive) or be served as a
    /// nullable `Utf8` column of nulls.
    properties: Vec<String>,
    /// Whether the property columns are those of a scan of the main table: one
    /// tagged value per cell, and `_all_props` with all of a row's properties.
    untyped: bool,
    /// Output schema with graph-row convention.
    schema: SchemaRef,
    properties_plan: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for CatalogVertexScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogVertexScanExec")
            .field("label_name", &self.label_name)
            .field(
                "virtual_label_id",
                &format_args!("{:#x}", self.virtual_label_id),
            )
            .field("variable", &self.variable)
            .field("properties", &self.properties)
            .finish()
    }
}

impl CatalogVertexScanExec {
    /// Construct a new catalog-backed vertex scan.
    ///
    /// # Errors
    ///
    /// Returns an error if the catalog table's schema contains a column
    /// whose name starts with `_` (reserved for synthesized graph-row
    /// system columns).
    pub fn try_new(
        table: Arc<dyn CatalogTable>,
        virtual_label_id: u16,
        label_name: impl Into<String>,
        variable: impl Into<String>,
        properties: Vec<String>,
    ) -> anyhow::Result<Self> {
        let label_name = label_name.into();
        let variable = variable.into();
        let table_schema = table.schema();
        if let Err(bad) = check_no_reserved_columns(&table_schema) {
            return Err(anyhow::anyhow!(
                "CatalogTable for label `{label_name}` declares reserved column \
                 `{bad}` (names that start with `_` or contain `._` are synthesized by \
                 the graph-row adapter — rename it in the underlying table)"
            ));
        }
        let schema = Self::build_output_schema(&variable, &properties, &table_schema);
        let properties_plan = compute_plan_properties(schema.clone());
        Ok(Self {
            table,
            virtual_label_id,
            label_name,
            variable,
            properties,
            untyped: false,
            schema,
            properties_plan,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// A scan with the columns that a scan of an undeclared label has, so that
    /// a union can hold both.
    ///
    /// `properties` may name `_all_props`.
    ///
    /// # Errors
    ///
    /// As [`Self::try_new`].
    pub(crate) fn try_new_untyped(
        table: Arc<dyn CatalogTable>,
        virtual_label_id: u16,
        label_name: &str,
        variable: &str,
        properties: &[String],
    ) -> anyhow::Result<Self> {
        // Both have a column of their own.
        let properties: Vec<String> = properties
            .iter()
            .filter(|name| !matches!(name.as_str(), "_vid" | "_labels"))
            .cloned()
            .collect();
        // No label is declared in an empty catalog.
        let schema = GraphScanExec::build_schemaless_vertex_schema(
            variable,
            &[label_name],
            &properties,
            &uni_common::core::schema::Schema::default(),
        );
        let typed = Self::try_new(table, virtual_label_id, label_name, variable, properties)?;
        Ok(Self {
            untyped: true,
            properties_plan: compute_plan_properties(schema.clone()),
            schema,
            ..typed
        })
    }

    fn build_output_schema(
        variable: &str,
        properties: &[String],
        table_schema: &SchemaRef,
    ) -> SchemaRef {
        let mut fields = vec![
            Field::new(format!("{variable}._vid"), DataType::UInt64, false),
            Field::new(format!("{variable}._labels"), labels_data_type(), false),
        ];
        fields.extend(property_fields(variable, properties, table_schema, &[]));
        Arc::new(Schema::new(fields))
    }
}

impl DisplayAs for CatalogVertexScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CatalogVertexScanExec: label={}, virtual_id={:#x}, variable={}, props={:?}",
            self.label_name, self.virtual_label_id, self.variable, self.properties
        )
    }
}

impl ExecutionPlan for CatalogVertexScanExec {
    fn name(&self) -> &str {
        "CatalogVertexScanExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties_plan
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(datafusion::error::DataFusionError::Plan(
                "CatalogVertexScanExec has no children".into(),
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
        // Build projection: indices into the catalog table's schema for
        // every property name we actually want. Properties the table
        // doesn't expose are populated as null columns by the adapter
        // (no projection index).
        let table_schema = self.table.schema();
        let every = self.untyped && self.properties.iter().any(|p| p == "_all_props");
        let projection: Vec<usize> = if every {
            Vec::new()
        } else {
            self.properties
                .iter()
                .filter_map(|p| table_schema.index_of(p).ok())
                .collect()
        };
        let stream = scan_table(self.table.as_ref(), &projection)?;
        Ok(meter.output(Box::pin(VertexAdapterStream {
            inner: stream,
            output_schema: self.schema.clone(),
            virtual_label_id: self.virtual_label_id,
            label_name: self.label_name.clone(),
            variable: self.variable.clone(),
            properties: self.properties.clone(),
            untyped: self.untyped,
            next_offset: AtomicU64::new(0),
        })))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct VertexAdapterStream {
    inner: SendableRecordBatchStream,
    output_schema: SchemaRef,
    virtual_label_id: u16,
    label_name: String,
    variable: String,
    properties: Vec<String>,
    /// As in [`CatalogVertexScanExec`].
    untyped: bool,
    next_offset: AtomicU64,
}

impl RecordBatchStream for VertexAdapterStream {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }
}

impl Stream for VertexAdapterStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Some(Ok(batch))) => {
                let row_count = batch.num_rows();
                let base = virtual_vid_base(self.virtual_label_id)
                    | self
                        .next_offset
                        .fetch_add(row_count as u64, Ordering::SeqCst);
                let adapted = adapt_vertex_batch(
                    &batch,
                    &self.output_schema,
                    base,
                    &self.label_name,
                    &self.variable,
                    &self.properties,
                    self.untyped,
                );
                Poll::Ready(Some(adapted))
            }
        }
    }
}

/// The columns of `properties` as a scan of the main table gives them, whose
/// fields are those of `output_schema` after the id and the labels.
fn untyped_columns(
    in_batch: &RecordBatch,
    output_schema: &SchemaRef,
    properties: &[String],
) -> DFResult<Vec<ArrayRef>> {
    let in_schema = in_batch.schema();
    let cells: Vec<_> = in_schema
        .fields()
        .iter()
        .zip(in_batch.columns())
        .map(|(field, column)| (field.name().clone(), CellType::plugin(field, false), column))
        .collect();
    let rows: Vec<Properties> = (0..in_batch.num_rows())
        .map(|row| virtual_properties(&cells, row))
        .collect::<DFResult<_>>()?;
    let fields = output_schema.fields().iter().skip(2);
    properties
        .iter()
        .zip(fields)
        .map(|(name, field)| {
            // A plugin's node has no time of creation or of its last change.
            if field.data_type() != &DataType::LargeBinary {
                return Ok(new_null_array(field.data_type(), rows.len()));
            }
            let mut column = LargeBinaryBuilder::new();
            for row in &rows {
                if name == "_all_props" {
                    let every = (!row.is_empty()).then(|| Value::Map(row.clone()));
                    column.append_option(every.as_ref().map(cypher_value_codec::encode));
                } else {
                    column.append_option(row.get(name).map(cypher_value_codec::encode));
                }
            }
            Ok(Arc::new(column.finish()) as ArrayRef)
        })
        .collect()
}

/// Build a graph-row-shaped batch from the catalog table's batch. The
/// `vid_start` is the value of `_vid` for the first row.
fn adapt_vertex_batch(
    in_batch: &RecordBatch,
    output_schema: &SchemaRef,
    vid_start: u64,
    label_name: &str,
    variable: &str,
    properties: &[String],
    untyped: bool,
) -> DFResult<RecordBatch> {
    let n = in_batch.num_rows();
    let vid_array: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        (0..n as u64).map(|i| vid_start + i),
    ));
    let labels_array: ArrayRef = {
        let mut b = ListBuilder::new(arrow_array::builder::StringBuilder::new());
        for _ in 0..n {
            b.values().append_value(label_name);
            b.append(true);
        }
        Arc::new(b.finish())
    };
    let in_schema = in_batch.schema();
    let in_by_name: HashMap<&str, ArrayRef> = in_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), in_batch.column(i).clone()))
        .collect();
    let _ = variable; // already embedded in output_schema field names
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(output_schema.fields().len());
    columns.push(vid_array);
    columns.push(labels_array);
    if untyped {
        columns.extend(untyped_columns(in_batch, output_schema, properties)?);
    } else {
        for prop in properties {
            let col = in_by_name
                .get(prop.as_str())
                .cloned()
                .unwrap_or_else(|| Arc::new(StringArray::new_null(n)));
            columns.push(col);
        }
    }
    RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| {
        crate::typed_error::df_error_with(
            format!("CatalogVertexScanExec: failed to assemble adapted batch: {e}"),
            e,
        )
    })
}

// ── Edge scan ────────────────────────────────────────────────────────

/// Adapts a virtual-edge-type `CatalogTable` into a graph-row-shaped
/// edge scan. The table MUST declare `src_id` and `dst_id` columns;
/// `_eid` is synthesized per row from the virtual edge-type id.
pub struct CatalogEdgeScanExec {
    table: Arc<dyn CatalogTable>,
    virtual_type_id: u32,
    type_name: String,
    variable: String,
    properties: Vec<String>,
    schema: SchemaRef,
    properties_plan: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for CatalogEdgeScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogEdgeScanExec")
            .field("type_name", &self.type_name)
            .field(
                "virtual_type_id",
                &format_args!("{:#x}", self.virtual_type_id),
            )
            .field("variable", &self.variable)
            .field("properties", &self.properties)
            .finish()
    }
}

impl CatalogEdgeScanExec {
    /// # Errors
    /// Returns an error if the table's schema lacks `src_id`/`dst_id`,
    /// or if it declares a column whose name starts with `_`.
    pub fn try_new(
        table: Arc<dyn CatalogTable>,
        virtual_type_id: u32,
        type_name: impl Into<String>,
        variable: impl Into<String>,
        properties: Vec<String>,
    ) -> anyhow::Result<Self> {
        let type_name = type_name.into();
        let variable = variable.into();
        let table_schema = table.schema();
        if let Err(bad) = check_no_reserved_columns(&table_schema) {
            return Err(anyhow::anyhow!(
                "CatalogTable for edge type `{type_name}` declares reserved column \
                 `{bad}` (names that start with `_` or contain `._` are synthesized by the \
                 graph-row adapter)"
            ));
        }
        for required in ["src_id", "dst_id"] {
            if table_schema.index_of(required).is_err() {
                return Err(anyhow::anyhow!(
                    "CatalogTable for edge type `{type_name}` must declare a \
                     `{required}` column (mapped to `_{}_vid` in the graph-row \
                     adapter)",
                    if required == "src_id" { "src" } else { "dst" }
                ));
            }
        }
        let schema = Self::build_output_schema(&variable, &properties, &table_schema);
        let properties_plan = compute_plan_properties(schema.clone());
        Ok(Self {
            table,
            virtual_type_id,
            type_name,
            variable,
            properties,
            schema,
            properties_plan,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }

    /// The scan of all rows of the type `entry` with all its properties, under
    /// the name of the type.
    ///
    /// # Errors
    ///
    /// As [`Self::try_new`].
    fn every_property(entry: &uni_plugin::registry::VirtualEntry, id: u32) -> anyhow::Result<Self> {
        let name = entry.name.as_str();
        let properties = edge_properties(entry.table.as_ref());
        Self::try_new(Arc::clone(&entry.table), id, name, name, properties)
    }

    fn build_output_schema(
        variable: &str,
        properties: &[String],
        table_schema: &SchemaRef,
    ) -> SchemaRef {
        let mut fields = vec![
            Field::new(format!("{variable}._eid"), DataType::UInt64, false),
            Field::new(format!("{variable}._src_vid"), DataType::UInt64, false),
            Field::new(format!("{variable}._dst_vid"), DataType::UInt64, false),
        ];
        // `src_id` / `dst_id` are surfaced via the synthesized `_src_vid` /
        // `_dst_vid` system columns; don't double-project them.
        fields.extend(property_fields(
            variable,
            properties,
            table_schema,
            &["src_id", "dst_id"],
        ));
        Arc::new(Schema::new(fields))
    }

    /// Opens the scan of the table, its rows adapted to relationships.
    fn open(&self) -> DFResult<SendableRecordBatchStream> {
        let table_schema = self.table.schema();
        // The projection must include src_id/dst_id (so the adapter
        // can populate _src_vid/_dst_vid) plus the requested
        // properties. Build the projection list deterministically.
        let mut wanted: Vec<&str> = vec!["src_id", "dst_id"];
        for p in &self.properties {
            if p != "src_id" && p != "dst_id" {
                wanted.push(p.as_str());
            }
        }
        let projection: Vec<usize> = wanted
            .iter()
            .filter_map(|p| table_schema.index_of(p).ok())
            .collect();
        let stream = scan_table(self.table.as_ref(), &projection)?;
        Ok(Box::pin(EdgeAdapterStream {
            inner: stream,
            output_schema: self.schema.clone(),
            virtual_type_id: self.virtual_type_id,
            variable: self.variable.clone(),
            properties: self.properties.clone(),
            next_offset: AtomicU64::new(0),
        }))
    }
}

impl DisplayAs for CatalogEdgeScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "CatalogEdgeScanExec: type={}, virtual_id={:#x}, variable={}, props={:?}",
            self.type_name, self.virtual_type_id, self.variable, self.properties
        )
    }
}

impl ExecutionPlan for CatalogEdgeScanExec {
    fn name(&self) -> &str {
        "CatalogEdgeScanExec"
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties_plan
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(datafusion::error::DataFusionError::Plan(
                "CatalogEdgeScanExec has no children".into(),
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
        Ok(meter.output(self.open()?))
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct EdgeAdapterStream {
    inner: SendableRecordBatchStream,
    output_schema: SchemaRef,
    virtual_type_id: u32,
    variable: String,
    properties: Vec<String>,
    next_offset: AtomicU64,
}

impl RecordBatchStream for EdgeAdapterStream {
    fn schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }
}

impl Stream for EdgeAdapterStream {
    type Item = DFResult<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e))),
            Poll::Ready(Some(Ok(batch))) => {
                let row_count = batch.num_rows();
                let base = ((self.virtual_type_id as u64) << 32)
                    | self
                        .next_offset
                        .fetch_add(row_count as u64, Ordering::SeqCst);
                let adapted = adapt_edge_batch(
                    &batch,
                    &self.output_schema,
                    base,
                    &self.variable,
                    &self.properties,
                );
                Poll::Ready(Some(adapted))
            }
        }
    }
}

fn adapt_edge_batch(
    in_batch: &RecordBatch,
    output_schema: &SchemaRef,
    eid_start: u64,
    variable: &str,
    properties: &[String],
) -> DFResult<RecordBatch> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;
    let n = in_batch.num_rows();
    let eid: ArrayRef = Arc::new(UInt64Array::from_iter_values(
        (0..n as u64).map(|i| eid_start + i),
    ));
    let in_schema = in_batch.schema();
    let in_by_name: HashMap<&str, ArrayRef> = in_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.name().as_str(), in_batch.column(i).clone()))
        .collect();
    let to_u64 = |arr: &ArrayRef, name: &str| -> DFResult<ArrayRef> {
        let refused = |why: String| {
            datafusion::error::DataFusionError::Execution(format!(
                "CatalogEdgeScanExec: relationship type `{variable}`: {name} {why}"
            ))
        };
        if arr.null_count() > 0 {
            return Err(refused(
                "is null in a row; a relationship has two ends".into(),
            ));
        }
        match arr.data_type() {
            DataType::UInt64 => Ok(arr.clone()),
            DataType::Int64 => {
                let ids = arr.as_primitive::<Int64Type>().values().iter();
                let ids = ids
                    .map(|&id| u64::try_from(id).map_err(|_| refused(format!("is {id}, no id"))))
                    .collect::<DFResult<Vec<u64>>>()?;
                Ok(Arc::new(UInt64Array::from(ids)))
            }
            DataType::UInt32 => {
                let a = arr.as_primitive::<arrow_array::types::UInt32Type>();
                Ok(Arc::new(UInt64Array::from_iter_values(
                    a.values().iter().map(|&id| u64::from(id)),
                )))
            }
            other => Err(refused(format!(
                "must be Int64/UInt64/UInt32, got {other:?}"
            ))),
        }
    };
    let src_arr = in_by_name.get("src_id").ok_or_else(|| {
        datafusion::error::DataFusionError::Execution("missing src_id column".into())
    })?;
    let dst_arr = in_by_name.get("dst_id").ok_or_else(|| {
        datafusion::error::DataFusionError::Execution("missing dst_id column".into())
    })?;
    let src_vid = to_u64(src_arr, "src_id")?;
    let dst_vid = to_u64(dst_arr, "dst_id")?;

    let _ = variable;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(output_schema.fields().len());
    columns.push(eid);
    columns.push(src_vid);
    columns.push(dst_vid);
    for prop in properties {
        if prop == "src_id" || prop == "dst_id" {
            continue;
        }
        let col = in_by_name
            .get(prop.as_str())
            .cloned()
            .unwrap_or_else(|| Arc::new(StringArray::new_null(n)));
        columns.push(col);
    }
    RecordBatch::try_new(output_schema.clone(), columns).map_err(|e| {
        crate::typed_error::df_error_with(
            format!("CatalogEdgeScanExec: failed to assemble adapted batch: {e}"),
            e,
        )
    })
}
