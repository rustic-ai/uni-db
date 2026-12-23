// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Common infrastructure for DataFusion mutation operators (CREATE, SET, REMOVE, DELETE).
//!
//! Provides:
//! - [`MutationContext`]: Shared context for mutation operators containing executor, writer, etc.
//! - [`batches_to_rows`]: Convert RecordBatches to row-based HashMaps (batch→row direction).
//! - [`rows_to_batches`]: Convert row-based HashMaps back to RecordBatches (row→batch direction).
//! - [`MutationExec`]: Eager-barrier RecordBatchStream that collects all input, applies
//!   mutations via Writer, and yields output batches.

use crate::query::df_graph::common::{collect_accounted, operator_reservation};
use anyhow::Result;
use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::TryStreamExt;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use uni_common::core::id::{Eid, Vid};
use uni_common::{Path, Properties, Value};
use uni_cypher::ast::{Expr, Pattern, PatternElement, RemoveItem, SetClause, SetItem};
use uni_plugin::metered::OperatorMeter;
use uni_store::QueryContext;
use uni_store::runtime::columnar_scan::BlobEncoding;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::runtime::writer::Writer;
use uni_store::storage::arrow_convert;

use super::common::compute_plan_properties;
use crate::query::executor::core::Executor;

/// Shared context for mutation operators.
///
/// Contains all resources needed to execute write operations from within
/// DataFusion ExecutionPlan operators. The Executor is `Clone` with all
/// Arc-wrapped fields, so cloning it is cheap.
#[derive(Clone)]
pub struct MutationContext {
    /// The query executor (cheap clone, all Arc fields).
    pub executor: Executor,

    /// Writer for graph mutations (vertices, edges, properties).
    pub writer: Arc<Writer>,

    /// Property manager for lazy-loading vertex/edge properties.
    pub prop_manager: Arc<PropertyManager>,

    /// Query parameters (e.g., `$param` references in Cypher).
    pub params: uni_common::Params,

    /// Query context for L0 buffer visibility.
    pub query_ctx: Option<uni_store::QueryContext>,

    /// When set, mutations are routed to this private L0 buffer instead of
    /// the global L0. Passed explicitly to Writer methods during mutation execution.
    pub tx_l0_override: Option<Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,

    /// The plugin registries and principal of the statement, which its
    /// mutations run with on whatever task polls them.
    pub plugins: crate::PluginContext,
}

impl std::fmt::Debug for MutationContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutationContext")
            .field("has_writer", &true)
            .field("has_prop_manager", &true)
            .field("params_count", &self.params.len())
            .field("has_query_ctx", &self.query_ctx.is_some())
            .finish()
    }
}

/// The kind of mutation to apply per row.
#[derive(Debug, Clone)]
pub enum MutationKind {
    /// CREATE clause: create nodes/edges per the pattern.
    Create { pattern: Pattern },

    /// CREATE with multiple patterns (batched CREATE).
    CreateBatch { patterns: Vec<Pattern> },

    /// SET clause: update properties/labels.
    Set { items: Vec<SetItem> },

    /// REMOVE clause: remove properties/labels.
    Remove { items: Vec<RemoveItem> },

    /// DELETE clause: delete nodes/edges.
    Delete { items: Vec<Expr>, detach: bool },

    /// MERGE clause: match-or-create with optional ON MATCH/ON CREATE actions.
    Merge {
        pattern: Pattern,
        on_match: Option<SetClause>,
        on_create: Option<SetClause>,
    },
}

/// Pre-fetched property maps for SET/REMOVE mutation rows.
///
/// Built once at the top of `apply_mutations` for `MutationKind::Set` and
/// `MutationKind::Remove` (see `prefetch_set_targets`, `prefetch_remove_targets`).
/// Replaces N per-row `get_all_vertex_props_with_ctx` calls (each ~716 µs of
/// DataFusion+Lance setup) with a single `_vid IN (...)` scan amortized
/// across all rows.
///
/// Per-row read sites in `execute_set_items_locked`,
/// `apply_properties_to_entity`, `flush_pending_var`, and
/// `execute_remove_items_locked` look up the VID/EID here first and fall
/// back to the per-row call if absent — preserving correctness for newly
/// created VIDs, schemaless rows, and non-Mutation callers.
#[derive(Default, Debug)]
pub(crate) struct Prefetch {
    pub vertex: HashMap<Vid, Properties>,
    pub edge: HashMap<Eid, Properties>,
}

/// Extract `(label, vid)` pairs and `(type_name, eid)` pairs that a SET
/// clause will touch, batch-fetch them, return a [`Prefetch`] map.
///
/// Walks `rows` once to dedupe by VID/EID per label/type. Issues one
/// `get_batch_vertex_props_for_label` per distinct vertex label. Edge
/// prefetch is a no-op for now (Phase A.1 only covers vertices; the
/// fallback path in execute_set_items_locked keeps edge SET correct).
pub(crate) async fn prefetch_set_targets(
    items: &[SetItem],
    rows: &[HashMap<String, Value>],
    pm: &PropertyManager,
    ctx: Option<&QueryContext>,
) -> Result<Prefetch> {
    // 1. Collect vertex-targeted variable names from SET items.
    let touched_vars: HashSet<&str> = items
        .iter()
        .filter_map(|item| match item {
            SetItem::Property { expr, .. } => extract_var_from_property_expr(expr),
            SetItem::Variable { variable, .. } | SetItem::VariablePlus { variable, .. } => {
                Some(variable.as_str())
            }
            SetItem::Labels { .. } => None,
        })
        .collect();
    if touched_vars.is_empty() {
        return Ok(Prefetch::default());
    }

    collect_and_fetch_vertex_prefetch(&touched_vars, rows, pm, ctx).await
}

/// Same shape as [`prefetch_set_targets`] for REMOVE clauses.
pub(crate) async fn prefetch_remove_targets(
    items: &[RemoveItem],
    rows: &[HashMap<String, Value>],
    pm: &PropertyManager,
    ctx: Option<&QueryContext>,
) -> Result<Prefetch> {
    let touched_vars: HashSet<&str> = items
        .iter()
        .filter_map(|item| match item {
            RemoveItem::Property(expr) => extract_var_from_property_expr(expr),
            RemoveItem::Labels { .. } => None,
        })
        .collect();
    if touched_vars.is_empty() {
        return Ok(Prefetch::default());
    }

    collect_and_fetch_vertex_prefetch(&touched_vars, rows, pm, ctx).await
}

/// Hand the writer what the per-row updates that follow would otherwise read
/// from storage one by one: the `created_at` of the prefetched vertices, read
/// here in one batch ([`Writer::carry_stored_created_at`]), and the CRDT state
/// of the prefetched edges ([`Writer::carry_stored_edge_crdts`]).
async fn carry_stored_state(
    prefetch: &Prefetch,
    writer: &Writer,
    tx_l0: Option<&Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
) -> DFResult<()> {
    writer.carry_stored_edge_crdts(&prefetch.edge, tx_l0);
    if prefetch.vertex.is_empty() {
        return Ok(());
    }
    let vids: Vec<Vid> = prefetch.vertex.keys().copied().collect();
    writer
        .carry_stored_created_at(&vids, tx_l0)
        .await
        .map_err(|e| crate::typed_error::df_error_with(format!("created_at read failed: {e}"), e))
}

/// Inspect a property-access expr (e.g. `n.prop` or `n[expr]`) and return
/// the root variable name if it's a plain `Variable("n").Property("prop")`.
fn extract_var_from_property_expr(expr: &Expr) -> Option<&str> {
    if let Expr::Property(inner, _) = expr
        && let Expr::Variable(name) = inner.as_ref()
    {
        return Some(name.as_str());
    }
    None
}

/// Group VIDs/EIDs by their primary label / edge type across `rows`,
/// issue one batched fetch per group, merge results into a [`Prefetch`].
///
/// Schemaless rows / rows without a label or type fall through to the
/// per-row fallback at the fetch site. Per-row bindings are inspected
/// once; a variable bound to a vertex in some rows and an edge in
/// others (rare; e.g., from union) is grouped under each kind it
/// appears as.
async fn collect_and_fetch_vertex_prefetch(
    touched_vars: &HashSet<&str>,
    rows: &[HashMap<String, Value>],
    pm: &PropertyManager,
    ctx: Option<&QueryContext>,
) -> Result<Prefetch> {
    let mut by_label: HashMap<String, HashSet<Vid>> = HashMap::new();
    let mut by_type: HashMap<String, HashSet<Eid>> = HashMap::new();

    for row in rows {
        for &var in touched_vars {
            let Some(bound) = row.get(var) else { continue };
            if let Some((vid, labels)) = vertex_vid_and_labels(bound) {
                if let Some(label) = labels.first() {
                    by_label.entry(label.clone()).or_default().insert(vid);
                }
            } else if let Some((eid, type_name)) = edge_eid_and_type(bound)
                && !type_name.is_empty()
            {
                by_type.entry(type_name).or_default().insert(eid);
            }
        }
    }

    let mut prefetch = Prefetch::default();
    for (label, vid_set) in by_label {
        let vids: Vec<Vid> = vid_set.into_iter().collect();
        if vids.is_empty() {
            continue;
        }
        match pm
            .get_batch_vertex_props_for_label(&vids, &label, ctx)
            .await
        {
            Ok(label_results) => {
                for (vid, props) in label_results {
                    prefetch.vertex.entry(vid).or_insert(props);
                }
            }
            // The per-row fallback keeps the answer right, at one storage
            // read per row; say so rather than degrade silently.
            Err(e) => tracing::warn!(
                label = %label,
                vids = vids.len(),
                error = %e,
                "batched property prefetch failed; falling back to per-row reads"
            ),
        }
    }
    for (type_name, eid_set) in by_type {
        let eids: Vec<Eid> = eid_set.into_iter().collect();
        if eids.is_empty() {
            continue;
        }
        match pm
            .get_batch_edge_props_for_type(&eids, &type_name, ctx)
            .await
        {
            Ok(type_results) => {
                for (eid, props) in type_results {
                    prefetch.edge.entry(eid).or_insert(props);
                }
            }
            // As above: each row then reads its own properties.
            Err(e) => tracing::warn!(
                edge_type = %type_name,
                eids = eids.len(),
                error = %e,
                "batched property prefetch failed; falling back to per-row reads"
            ),
        }
    }
    Ok(prefetch)
}

/// Extract (vid, labels) from a bound vertex value (`Value::Node` or a
/// `Value::Map` that has the `_vid`/`_labels` shape produced by the
/// planner). Returns `None` for edges, paths, scalars, or untyped maps.
fn vertex_vid_and_labels(val: &Value) -> Option<(Vid, Vec<String>)> {
    match val {
        Value::Node(node) => Some((node.vid, node.labels.clone())),
        Value::Map(map) => {
            // Requiring `_vid` to be a `Value::Int` meant every other spelling
            // of the same id resolved to `None`, and `None` here is not an
            // error — the row is dropped, so the SET or DELETE reports success
            // having touched nothing. `entity_ref_from_map` accepts every
            // spelling and still refuses an edge, which is what the `_eid`
            // guard here used to do by hand.
            let vid = match uni_common::value::entity_ref_from_map(map) {
                Some(uni_common::value::EntityRef::Vertex(vid)) => vid,
                _ => return None,
            };
            let labels = map
                .get("_labels")
                .and_then(|v| match v {
                    Value::List(items) => Some(
                        items
                            .iter()
                            .filter_map(|x| {
                                if let Value::String(s) = x {
                                    Some(s.clone())
                                } else {
                                    None
                                }
                            })
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .unwrap_or_default();
            Some((vid, labels))
        }
        _ => None,
    }
}

/// Extract (eid, type_name) from a bound edge value. Mirrors
/// [`vertex_vid_and_labels`] for the edge case. The type name is
/// resolved from `_type_name` (string) or `_type` (string) on map-encoded
/// edges, and from `Value::Edge::edge_type` on typed edges.
fn edge_eid_and_type(val: &Value) -> Option<(Eid, String)> {
    match val {
        Value::Edge(edge) => Some((edge.eid, edge.edge_type.clone())),
        Value::Map(map) => {
            // Must be edge-shaped, and the id may be spelled several ways —
            // see the vertex twin above for why a silent `None` is costly here.
            let eid = match uni_common::value::entity_ref_from_map(map) {
                Some(uni_common::value::EntityRef::Edge(eid)) => eid,
                _ => return None,
            };
            // Through the accessor, so every spelling of the type resolves
            // here and not just the two this knew. An id cannot become a name
            // without the schema, and the empty string is what this reported
            // for an unreadable type before.
            let type_name = val
                .edge_type_ref()
                .and_then(|t| t.name().map(str::to_string))
                .unwrap_or_default();
            Some((eid, type_name))
        }
        _ => None,
    }
}

/// Convert RecordBatches to row-based HashMaps for mutation processing.
///
/// A field's marker or struct layout selects the decoding
/// ([`arrow_convert::field_type_hint`]). A decoded string is that string: a
/// second pass that parsed it as JSON made `UNWIND ['123'] AS c CREATE (:A
/// {code: c})` store the integer 123.
///
/// NOTE: This does NOT merge system fields (like `n._vid`) into bare variable
/// maps. The raw column names are preserved so that `rows_to_batches` can
/// reconstruct the RecordBatch with the same schema. System field merging
/// happens later in `Executor::record_batches_to_rows()` for user-facing output.
pub fn batches_to_rows(batches: &[RecordBatch]) -> Result<Vec<HashMap<String, Value>>> {
    let mut rows = Vec::new();

    for batch in batches {
        let num_rows = batch.num_rows();
        let schema = batch.schema();

        for row_idx in 0..num_rows {
            let mut row = HashMap::new();

            for (col_idx, field) in schema.fields().iter().enumerate() {
                let column = batch.column(col_idx);
                let value = arrow_convert::arrow_to_value(
                    column.as_ref(),
                    row_idx,
                    arrow_convert::field_type_hint(field),
                )?
                .canonical_entity();

                row.insert(field.name().clone(), value);
            }

            // Also merge system fields into bare variable maps for the write helpers.
            // The write helpers (execute_set_items_locked, etc.) expect variables
            // as bare Maps with _vid/_labels inside. We do this AFTER preserving
            // the raw keys so rows_to_batches can reconstruct the schema.
            merge_system_fields_for_write(&mut row);

            rows.push(row);
        }
    }

    Ok(rows)
}

/// After mutations, sync `_all_props` within bare variable Maps from their direct property keys.
///
/// SET/REMOVE modify direct property keys in the bare Map (e.g., `row["n"]["name"] = "Bob"`)
/// but the `_all_props` sub-map retains its stale pre-mutation values. The result normalizer
/// and property UDFs (keys(), properties()) read from `_all_props`, so it must be kept in sync.
///
/// This must be called BEFORE `sync_dotted_columns` so that the dotted `n._all_props` column
/// also gets the updated value.
fn sync_all_props_in_maps(rows: &mut [HashMap<String, Value>]) {
    for row in rows {
        let map_keys: Vec<String> = row
            .keys()
            .filter(|k| !k.contains('.') && matches!(row.get(*k), Some(Value::Map(_))))
            .cloned()
            .collect();

        for key in map_keys {
            if let Some(Value::Map(map)) = row.get_mut(&key)
                && map.contains_key("_all_props")
            {
                // Collect non-internal property keys and their values
                let updates: Vec<(String, Value)> = map
                    .iter()
                    .filter(|(k, _)| {
                        !uni_common::core::schema::is_reserved_property_name(k)
                            && k.as_str() != "ext_id"
                    })
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();

                if !updates.is_empty()
                    && let Some(Value::Map(all_props)) = map.get_mut("_all_props")
                {
                    for (k, v) in updates {
                        all_props.insert(k, v);
                    }
                }
            }
        }
    }
}

/// After mutations, sync dotted property columns from bare variable Maps.
///
/// SET/REMOVE modify the bare Map (e.g., `row["n"]["name"] = "Bob"`) but the
/// dotted column (`row["n.name"]`) retains its stale pre-mutation value.
/// This step overwrites dotted columns from the Map so `rows_to_batches()`
/// produces correct output. Also handles newly created variables from CREATE/MERGE
/// by inserting dotted columns that didn't exist in the input.
fn sync_dotted_columns(rows: &mut [HashMap<String, Value>], schema: &SchemaRef) {
    for row in rows {
        for field in schema.fields() {
            let name = field.name();
            if let Some(dot_pos) = name.find('.') {
                let var_name = &name[..dot_pos];
                let prop_name = &name[dot_pos + 1..];
                // Syncing only from a `Value::Map` left every dotted column of a
                // natively-encoded entity unwritten, and a non-nullable
                // `{var}._vid` then failed batch reconstruction outright (#234).
                let synced = match row.get(var_name) {
                    Some(v @ (Value::Map(_) | Value::Node(_) | Value::Edge(_))) => {
                        Some(v.entity_property(prop_name))
                    }
                    _ => None,
                };
                if let Some(val) = synced {
                    row.insert(name.clone(), val);
                }
            }
        }
    }
}

/// Normalize edge system field names in a map: `_src_vid` -> `_src`, `_dst_vid` -> `_dst`.
///
/// The write executor expects `_src`/`_dst` but DataFusion traverse emits `_src_vid`/`_dst_vid`.
fn normalize_edge_field_names(map: &mut HashMap<String, Value>) {
    if let Some(val) = map.remove("_src_vid") {
        map.entry("_src".to_string()).or_insert(val);
    }
    if let Some(val) = map.remove("_dst_vid") {
        map.entry("_dst".to_string()).or_insert(val);
    }
}

/// Merge system fields into bare variable maps for write helper consumption.
///
/// The write helpers expect variables like `n` to be a Map containing `_vid`, `_labels`, etc.
/// This merges dotted columns (like `n._vid`, `n._labels`) into the variable Map,
/// while KEEPING the dotted columns in the row so `rows_to_batches` still works.
fn merge_system_fields_for_write(row: &mut HashMap<String, Value>) {
    // Vertex system fields (overwrite into the bare map) and edge system fields
    // (insert only if absent) that should be copied from dotted columns.
    const VERTEX_FIELDS: &[&str] = &["_vid", "_labels"];
    const EDGE_FIELDS: &[&str] = &["_eid", "_type", "_src_vid", "_dst_vid"];

    // Collect all variable names that have dotted columns (var.field).
    let dotted_vars: HashSet<String> = row
        .keys()
        .filter_map(|key| key.find('.').map(|pos| key[..pos].to_string()))
        .collect();

    // For each variable with dotted columns, ensure a bare Map exists.
    // If the variable is only represented via dotted columns (e.g., edge from
    // TraverseMainByType), assemble a Map from those columns.
    for var in &dotted_vars {
        if !row.contains_key(var) {
            let prefix = format!("{var}.");
            let mut map: HashMap<String, Value> = row
                .iter()
                .filter_map(|(k, v)| {
                    k.strip_prefix(prefix.as_str())
                        .map(|field| (field.to_string(), v.clone()))
                })
                .collect();
            normalize_edge_field_names(&mut map);
            if !map.is_empty() {
                row.insert(var.clone(), Value::Map(map));
            }
        }
    }

    // Merge system fields from dotted columns into bare Maps and normalize edge names.
    // Single pass: vertex fields overwrite, edge fields insert-if-absent, then normalize.
    let bare_vars: Vec<String> = row
        .keys()
        .filter(|k| !k.contains('.') && matches!(row.get(*k), Some(Value::Map(_))))
        .cloned()
        .collect();

    for var in &bare_vars {
        // Collect dotted values to merge (avoids borrowing row mutably while reading)
        let vertex_vals: Vec<(&str, Value)> = VERTEX_FIELDS
            .iter()
            .filter_map(|&field| {
                row.get(&format!("{var}.{field}"))
                    .cloned()
                    .map(|v| (field, v))
            })
            .collect();
        let edge_vals: Vec<(&str, Value)> = EDGE_FIELDS
            .iter()
            .filter_map(|&field| {
                row.get(&format!("{var}.{field}"))
                    .cloned()
                    .map(|v| (field, v))
            })
            .collect();

        if let Some(Value::Map(map)) = row.get_mut(var) {
            for (field, v) in vertex_vals {
                map.insert(field.to_string(), v);
            }
            for (field, v) in edge_vals {
                map.entry(field.to_string()).or_insert(v);
            }
            normalize_edge_field_names(map);
        }
    }
}

/// Convert row-based HashMaps back to RecordBatches.
///
/// This is the inverse of `batches_to_rows`. Schema-driven: iterates over the
/// output schema fields and extracts named values from each row HashMap.
///
/// - Entity columns (LargeBinary with `cv_encoded=true`): serialize Map/Node/Edge values
///   to CypherValue binary encoding.
/// - Scalar columns: use `arrow_convert::values_to_array()` for type-appropriate conversion.
pub fn rows_to_batches(
    rows: &[HashMap<String, Value>],
    schema: &SchemaRef,
) -> Result<Vec<RecordBatch>> {
    if rows.is_empty() {
        // Handle empty schema case (no fields)
        let batch = if schema.fields().is_empty() {
            let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(0));
            RecordBatch::try_new_with_options(schema.clone(), vec![], &options)?
        } else {
            RecordBatch::new_empty(schema.clone())
        };
        return Ok(vec![batch]);
    }

    if schema.fields().is_empty() {
        // Schema has no fields but there ARE rows. Preserve the row count so that
        // downstream operators (chained mutations, aggregations) see the correct
        // number of rows. A RecordBatch with 0 columns can still carry a row count.
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(rows.len()));
        let batch = RecordBatch::try_new_with_options(schema.clone(), vec![], &options)?;
        return Ok(vec![batch]);
    }

    // Build columns from rows using schema
    let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        let name = field.name();
        let values: Vec<Value> = rows
            .iter()
            .map(|row| row.get(name).cloned().unwrap_or(Value::Null))
            .collect();

        let array = value_column_to_arrow(&values, field.data_type(), field)?;
        columns.push(array);
    }

    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    Ok(vec![batch])
}

/// Convert a column of Values to an Arrow array, handling entity-encoded columns.
fn value_column_to_arrow(
    values: &[Value],
    arrow_type: &DataType,
    field: &arrow_schema::Field,
) -> Result<arrow_array::ArrayRef> {
    let is_cv_encoded = field
        .metadata()
        .get("cv_encoded")
        .is_some_and(|v| v == "true");

    if BlobEncoding::of_field(field) == BlobEncoding::Raw {
        // A declared `Bytes` column, whose readers take the cells verbatim.
        Ok(encode_as_raw_binary(values))
    } else if *arrow_type == DataType::LargeBinary || is_cv_encoded {
        Ok(encode_as_large_binary(values))
    } else if *arrow_type == DataType::Binary {
        // A `Binary` column is a CRDT column (the only declared type stored as
        // `Binary`), which every reader decodes as CRDT MessagePack. Encoded
        // with the CypherValue codec instead, a mutation that returned a node
        // with a CRDT property failed: "CRDT MessagePack decode failed".
        Ok(encode_as_crdt_binary(values))
    } else {
        // Use arrow_convert for scalar types, falling back to CypherValue encoding
        arrow_convert::values_to_array(values, arrow_type)
            .or_else(|_| Ok(encode_as_large_binary(values)))
    }
}

/// Encode values as CypherValue blobs using the given builder type.
macro_rules! encode_as_cv {
    ($builder_ty:ty, $values:expr) => {{
        let values = $values;
        let mut builder = <$builder_ty>::with_capacity(values.len(), values.len() * 64);
        for v in values {
            if v.is_null() {
                builder.append_null();
            } else {
                let bytes = uni_common::cypher_value_codec::encode(v);
                builder.append_value(&bytes);
            }
        }
        Arc::new(builder.finish()) as arrow_array::ArrayRef
    }};
}

/// Encode CRDT values as the MessagePack a CRDT column stores.
///
/// Shares the flush's encoder, so a value that fails validation is
/// quarantined the same way and a read reports it under the configured
/// decode mode.
fn encode_as_crdt_binary(values: &[Value]) -> arrow_array::ArrayRef {
    let mut builder =
        arrow_array::builder::BinaryBuilder::with_capacity(values.len(), values.len() * 64);
    for v in values {
        match uni_store::storage::arrow_convert::crdt_value_to_msgpack(v) {
            Some(bytes) => builder.append_value(&bytes),
            None => builder.append_null(),
        }
    }
    Arc::new(builder.finish())
}

/// Encode the values of a raw-bytes column.
///
/// Such a column is declared `Bytes`, and a write to it accepts nothing but
/// bytes and null; anything else falls back to the tagged encoding, which a
/// raw reader returns as bytes rather than losing.
fn encode_as_raw_binary(values: &[Value]) -> arrow_array::ArrayRef {
    let mut builder =
        arrow_array::builder::LargeBinaryBuilder::with_capacity(values.len(), values.len() * 64);
    for v in values {
        match v {
            Value::Null => builder.append_null(),
            Value::Bytes(b) => builder.append_value(b),
            other => builder.append_value(uni_common::cypher_value_codec::encode(other)),
        }
    }
    Arc::new(builder.finish())
}

/// Encode values as CypherValue LargeBinary blobs.
fn encode_as_large_binary(values: &[Value]) -> arrow_array::ArrayRef {
    encode_as_cv!(arrow_array::builder::LargeBinaryBuilder, values)
}

/// Execute a mutation stream: collect all input batches, apply mutations, yield output.
///
/// This is the core logic shared by all mutation operators. It implements the
/// "eager barrier" pattern:
/// 1. Pull ALL input batches to completion
/// 2. Convert to rows
/// 3. Acquire writer lock once for the entire clause
/// 4. Apply mutations per row
/// 5. Convert back to batches
/// 6. Yield output
pub fn execute_mutation_stream(
    input: Arc<dyn ExecutionPlan>,
    output_schema: SchemaRef,
    mutation_ctx: Arc<MutationContext>,
    mutation_kind: MutationKind,
    partition: usize,
    task_ctx: Arc<datafusion::execution::TaskContext>,
    meter: OperatorMeter,
) -> DFResult<SendableRecordBatchStream> {
    if mutation_ctx.query_ctx.is_none() {
        tracing::warn!(
            "MutationContext.query_ctx is None — mutations may not see latest L0 buffer state"
        );
    }

    let plugins = mutation_ctx.plugins.clone();
    // One operator polls the next: on the heap, and scoped per poll, a level
    // takes a fraction of the stack a future moved through scopes takes, which
    // the budget of `deep_stack` does not cover.
    let mut mutation = Box::pin(execute_mutation_inner(
        input,
        output_schema.clone(),
        mutation_ctx,
        mutation_kind,
        partition,
        task_ctx,
        meter.clone(),
    ));
    let scoped = std::future::poll_fn(move |cx| plugins.sync_scope(|| mutation.as_mut().poll(cx)));
    let stream = futures::stream::once(scoped).try_flatten();

    Ok(meter.output(Box::pin(RecordBatchStreamAdapter::new(
        output_schema,
        stream,
    ))))
}

/// Inner async function for mutation execution.
///
/// Separated from the stream combinator to provide explicit return type
/// annotation, avoiding type inference issues with multiple From<DataFusionError> impls.
///
/// Mutations are applied as storage-level side effects via Writer/L0 buffer.
/// After mutations, output batches are reconstructed from the modified rows
/// so downstream operators (RETURN, WITH, subsequent mutations) see the
/// created/updated variables and properties.
async fn execute_mutation_inner(
    input: Arc<dyn ExecutionPlan>,
    output_schema: SchemaRef,
    mutation_ctx: Arc<MutationContext>,
    mutation_kind: MutationKind,
    partition: usize,
    task_ctx: Arc<datafusion::execution::TaskContext>,
    meter: OperatorMeter,
) -> DFResult<futures::stream::Iter<std::vec::IntoIter<DFResult<RecordBatch>>>> {
    let mutation_label = mutation_kind_label(&mutation_kind);

    // 1. Collect all input batches (eager barrier)
    //
    // #261. Two things are held at once here and neither was counted: the whole
    // Arrow input, and the row-oriented `Vec<HashMap<String, Value>>` built from
    // it below -- which is *larger* than the Arrow original, because a columnar
    // batch amortises what a per-row map repeats.
    let mut reservation = operator_reservation("MutationExec", partition, &task_ctx);
    let input_stream = meter.input(input.execute(partition, task_ctx)?);
    let input_batches = collect_accounted(input_stream, &mut reservation).await?;

    let input_row_count: usize = input_batches.iter().map(|b| b.num_rows()).sum();
    tracing::debug!(
        mutation = mutation_label,
        batches = input_batches.len(),
        rows = input_row_count,
        "Executing mutation"
    );

    // 2. Convert to rows for mutation helpers (they operate on HashMap rows)
    // Charged before it is built, not after, and at the Arrow size as a floor:
    // a `HashMap<String, Value>` per row costs more than the columns it came
    // from, so this under-charges rather than estimating a multiplier it cannot
    // justify. Held alongside `input_batches` for the rest of the call.
    let mut footprint = crate::query::df_graph::common::BatchFootprint::new();
    reservation.try_grow(input_batches.iter().map(|b| footprint.add(b)).sum())?;
    let mut rows = batches_to_rows(&input_batches).map_err(|e| {
        crate::typed_error::df_error_with(format!("Failed to convert batches to rows: {e}"), e)
    })?;

    // 3. Apply mutations.
    // MERGE manages its own writer lock internally (acquires/releases per-row because
    // execute_merge_match needs to run a read subplan between lock acquisitions).
    // All other mutations acquire the writer lock once for the entire clause.
    if let MutationKind::Merge {
        ref pattern,
        ref on_match,
        ref on_create,
    } = mutation_kind
    {
        let exec = &mutation_ctx.executor;
        let pm = &mutation_ctx.prop_manager;
        let params = &mutation_ctx.params;
        let ctx = mutation_ctx.query_ctx.as_ref();

        let mark = WriteMark::take(&mutation_ctx.writer, mutation_ctx.tx_l0_override.as_ref());
        let mut result_rows = exec
            .execute_merge(
                rows,
                pattern,
                on_match.as_ref(),
                on_create.as_ref(),
                pm,
                params,
                ctx,
                mutation_ctx.tx_l0_override.as_ref(),
            )
            .await
            .map_err(|e| crate::typed_error::df_error_with(format!("MERGE failed: {e}"), e))?;

        tracing::debug!(
            mutation = mutation_label,
            input_rows = input_row_count,
            output_rows = result_rows.len(),
            "MERGE mutation complete"
        );

        // An earlier row's binding misses the ON MATCH / ON CREATE writes of
        // the rows after it (see the non-MERGE arm below).
        refresh_after_write(&mark, &mut result_rows, &mutation_ctx).await?;

        // Reconstruct output batches from modified rows so downstream operators
        // (RETURN, WITH, subsequent mutations) see the merged/created variables.
        sync_all_props_in_maps(&mut result_rows);
        sync_dotted_columns(&mut result_rows, &output_schema);
        let result_batches = rows_to_batches(&result_rows, &output_schema).map_err(|e| {
            crate::typed_error::df_error_with(
                format!("Failed to reconstruct MERGE batches: {e}"),
                e,
            )
        })?;
        let results: Vec<DFResult<RecordBatch>> = result_batches.into_iter().map(Ok).collect();
        return Ok(futures::stream::iter(results));
    }

    let tx_l0 = mutation_ctx.tx_l0_override.as_ref();
    let mark = WriteMark::take(&mutation_ctx.writer, tx_l0);
    apply_mutations(
        &mutation_ctx,
        &mutation_kind,
        &mut rows,
        &mutation_ctx.writer,
        tx_l0,
    )
    .await?;
    // A row ran before the rows after it wrote, so its bindings miss their
    // writes; the clauses after this one must see them all. CREATE writes
    // only the entities it binds, each in its one row, and DELETE changes no
    // property, so neither leaves a binding behind.
    if matches!(
        mutation_kind,
        MutationKind::Set { .. } | MutationKind::Remove { .. }
    ) {
        refresh_after_write(&mark, &mut rows, &mutation_ctx).await?;
    }

    tracing::debug!(
        mutation = mutation_label,
        rows = input_row_count,
        "Mutation complete"
    );

    // 4. Reconstruct output batches from modified rows.
    // Mutations modify the row HashMaps in place (CREATE adds new variable keys,
    // SET updates property values). Reconstruct batches so downstream operators
    // (RETURN, WITH, subsequent mutations) see these modifications.
    sync_all_props_in_maps(&mut rows);
    sync_dotted_columns(&mut rows, &output_schema);
    let result_batches = rows_to_batches(&rows, &output_schema).map_err(|e| {
        crate::typed_error::df_error_with(format!("Failed to reconstruct batches: {e}"), e)
    })?;
    let results: Vec<DFResult<RecordBatch>> = result_batches.into_iter().map(Ok).collect();
    Ok(futures::stream::iter(results))
}

/// Refreshes the bindings `rows` hold of entities written since `mark`, after
/// a SET, REMOVE or MERGE has run every row.
///
/// Those operators write through the binding they change, which the write
/// itself refreshes, so only an entity bound more than once (in two rows, or
/// under two variables) can be left stale.
async fn refresh_after_write(
    mark: &WriteMark,
    rows: &mut [HashMap<String, Value>],
    mutation_ctx: &MutationContext,
) -> DFResult<()> {
    mark.refresh_rows(
        rows,
        2,
        &mutation_ctx.writer,
        &mutation_ctx.prop_manager,
        mutation_ctx.query_ctx.as_ref(),
    )
    .await
    .map_err(|e| crate::typed_error::df_error_with(format!("refreshing written entities: {e}"), e))
}

/// Collects and classifies DELETE targets into nodes and edges.
///
/// Handles `Value::Path`, `Value::Node`, `Value::Edge`, map-encoded paths
/// (from Arrow round-trip), and raw VID values. When `dedup` is true,
/// uses HashSets to skip duplicates (needed for non-DETACH DELETE to
/// handle shared nodes across paths).
struct DeleteCollector {
    /// Collected node entries: (vid, labels) pairs.
    node_entries: Vec<(Vid, Option<Vec<String>>)>,
    /// Collected edge values to delete.
    edge_vals: Vec<Value>,
    /// Deduplication sets (only used when dedup=true).
    seen_vids: HashSet<u64>,
    seen_eids: HashSet<u64>,
    dedup: bool,
}

impl DeleteCollector {
    fn new(dedup: bool) -> Self {
        Self {
            node_entries: Vec::new(),
            edge_vals: Vec::new(),
            seen_vids: HashSet::new(),
            seen_eids: HashSet::new(),
            dedup,
        }
    }

    fn add(&mut self, val: Value) {
        if val.is_null() {
            return;
        }

        // Try to resolve value as a Path (native or map-encoded).
        let path = match &val {
            Value::Path(p) => Some(p.clone()),
            _ => Path::try_from(&val).ok(),
        };

        if let Some(path) = path {
            for edge in &path.edges {
                if !self.dedup || self.seen_eids.insert(edge.eid.as_u64()) {
                    self.edge_vals.push(Value::Edge(edge.clone()));
                }
            }
            for node in &path.nodes {
                self.add_node(node.vid, Some(node.labels.clone()));
            }
            return;
        }

        // Not a path -- try as a node (by VID).
        if let Ok(vid) = Executor::vid_from_value(&val) {
            let labels = Executor::extract_labels_from_node(&val);
            self.add_node(vid, labels);
            return;
        }

        // Otherwise treat as an edge value.
        if matches!(&val, Value::Map(_) | Value::Edge(_)) {
            self.edge_vals.push(val);
        }
    }

    fn add_node(&mut self, vid: Vid, labels: Option<Vec<String>>) {
        if self.dedup && !self.seen_vids.insert(vid.as_u64()) {
            return;
        }
        self.node_entries.push((vid, labels));
    }
}

/// The identity of the entity `val` binds, if it binds one, through the one
/// identity accessor ([`Value::entity_ref`]).
pub(crate) fn entity_id(val: &Value) -> Option<EntityId> {
    val.entity_ref()
}

/// The identity of a bound node or relationship.
pub(crate) type EntityId = uni_common::value::EntityRef;

/// The variable a `SET` item writes through, when it names one.
pub(crate) fn set_item_variable(item: &SetItem) -> Option<&str> {
    match item {
        SetItem::Property { expr, .. } => match expr {
            Expr::Property(base, _) => match base.as_ref() {
                Expr::Variable(v) => Some(v.as_str()),
                _ => None,
            },
            _ => None,
        },
        SetItem::Labels { variable, .. }
        | SetItem::Variable { variable, .. }
        | SetItem::VariablePlus { variable, .. } => Some(variable.as_str()),
    }
}

/// The variables a `SET` clause writes through.
fn set_target_variables(items: &[SetItem]) -> Vec<String> {
    let mut vars: Vec<String> = Vec::new();
    for var in items.iter().filter_map(set_item_variable) {
        if !vars.iter().any(|v| v == var) {
            vars.push(var.to_string());
        }
    }
    vars
}

/// Replaces each target binding of `row` whose entity an earlier row already
/// wrote with that row's post-write binding, and refreshes the row's flat
/// `var.prop` columns from it.
pub(crate) fn refresh_entity_bindings(
    row: &mut HashMap<String, Value>,
    targets: &[String],
    latest: &HashMap<EntityId, Value>,
) {
    for var in targets {
        let Some(fresh) = row
            .get(var)
            .and_then(entity_id)
            .and_then(|id| latest.get(&id))
            .cloned()
        else {
            continue;
        };
        row.insert(var.clone(), fresh);
        sync_flat_properties(row, var);
    }
}

/// Copies the user properties of the entity bound to `var` into the row's
/// flat `var.prop` columns.
///
/// The expression evaluator reads `n.p` from the flat column before the
/// binding, and a write updates only the binding. Called between clauses (a
/// FOREACH body's clauses and iterations, rows of one SET), never between the
/// items of one SET clause, whose right-hand sides read the row as it entered
/// the clause.
pub(crate) fn sync_flat_properties(row: &mut HashMap<String, Value>, var: &str) {
    let Some(binding) = row.get(var).cloned() else {
        return;
    };
    let prefix = format!("{var}.");
    let flat: Vec<String> = row
        .keys()
        .filter(|k| {
            k.strip_prefix(prefix.as_str())
                .is_some_and(|prop| !prop.starts_with('_'))
        })
        .cloned()
        .collect();
    for key in flat {
        let prop = &key[prefix.len()..];
        row.insert(key.clone(), binding.entity_property(prop));
    }
}

/// The variables of `row` that bind a node or relationship.
pub(crate) fn entity_variables(row: &HashMap<String, Value>) -> Vec<String> {
    row.iter()
        .filter(|(name, value)| !name.contains('.') && entity_id(value).is_some())
        .map(|(name, _)| name.clone())
        .collect()
}

/// How far the buffer a write operator writes to had got when it started.
///
/// An operator that runs its writes once per input row hands every row the
/// entities its input bound, each as it was when the input read it. A row
/// must see the writes of the rows before it, and the operators after it
/// must see the writes of every row, as running the statement one clause at
/// a time does: `MATCH (n) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p =
/// n.p + x } RETURN n.p` leaves `p = 3` and returns 3 twice.
///
/// The write helpers update a row's binding when they write *through* it,
/// which covers neither a write made through another variable bound to the
/// same entity nor one made inside a sub-plan (a `CALL` body, a `FOREACH`
/// body's `MERGE`). Every write of the statement lands in one buffer,
/// though, stamped with that buffer's next version, so the entities written
/// since the mark are exactly those whose stamp is past it. Those are read
/// back whole and handed to [`refresh_entity_bindings`], the same
/// replacement a SET uses for the rows of its own input.
#[derive(Debug)]
pub(crate) struct WriteMark {
    /// The buffer the operator's writes land in.
    l0: Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>,
    /// Its version when the mark was taken.
    version: u64,
    /// Whether `l0` is the main buffer, which a flush can rotate away.
    main: bool,
}

impl WriteMark {
    /// Marks the buffer writes go to: the transaction's own when there is
    /// one, the writer's current main buffer otherwise.
    pub(crate) fn take(
        writer: &Writer,
        tx_l0: Option<&Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
    ) -> Self {
        let (l0, main) = match tx_l0 {
            Some(l0) => (Arc::clone(l0), false),
            None => (writer.l0_manager.get_current(), true),
        };
        let version = l0.read().current_version;
        Self { l0, version, main }
    }

    /// The current form of every entity among `bindings` written since the
    /// mark and bound at least `min_occurrences` times.
    ///
    /// Each is built from the first binding seen, so it keeps that binding's
    /// encoding, with its properties (and a vertex's labels) as stored now.
    /// A deleted entity is left out: its binding stays as it was.
    ///
    /// `min_occurrences` lets an operator whose writes always go through the
    /// binding they change (SET, REMOVE, MERGE) skip the read for an entity
    /// bound once, which that write already refreshed.
    ///
    /// # Errors
    ///
    /// Returns an error when reading an entity's properties fails.
    pub(crate) async fn fresh_bindings<'a>(
        &self,
        bindings: &[&'a Value],
        min_occurrences: usize,
        writer: &Writer,
        pm: &PropertyManager,
        ctx: Option<&QueryContext>,
    ) -> Result<HashMap<EntityId, Value>> {
        let mut seen: HashMap<EntityId, (usize, &'a Value)> = HashMap::new();
        for &binding in bindings {
            if let Some(id) = entity_id(binding) {
                seen.entry(id).or_insert((0, binding)).0 += 1;
            }
        }
        seen.retain(|_, (n, _)| *n >= min_occurrences);
        if seen.is_empty() {
            return Ok(HashMap::new());
        }
        // A rotated main buffer took the stamps with it: every entity is
        // then a candidate.
        let rotated = self.main && !Arc::ptr_eq(&writer.l0_manager.get_current(), &self.l0);
        let written: Vec<(EntityId, &Value)> = {
            let l0 = self.l0.read();
            seen.into_iter()
                .filter(|(id, _)| {
                    rotated
                        || match id {
                            EntityId::Vertex(vid) => l0.vertex_write_version(*vid) > self.version,
                            EntityId::Edge(eid) => {
                                l0.edge_versions.get(eid).is_some_and(|v| *v > self.version)
                            }
                        }
                })
                .map(|(id, (_, binding))| (id, binding))
                .collect()
        };
        let mut fresh = HashMap::with_capacity(written.len());
        for (id, binding) in written {
            let stored = match id {
                EntityId::Vertex(vid) => pm.get_all_vertex_props_with_ctx(vid, ctx).await?,
                EntityId::Edge(eid) => pm.get_all_edge_props_with_ctx(eid, ctx).await?,
            };
            let Some(stored) = stored else {
                continue;
            };
            let props: HashMap<String, Value> = stored
                .into_iter()
                .filter(|(k, v)| {
                    !v.is_null() && !uni_common::core::schema::is_reserved_property_name(k)
                })
                .collect();
            let removed: Vec<String> = binding
                .property_names()
                .unwrap_or_default()
                .into_iter()
                .filter(|k| !props.contains_key(k))
                .collect();
            let mut value = binding.clone();
            // A map binding spells its properties as top-level keys as well
            // as in its container; a native one ignores the per-key writes
            // after the whole-map replacement below.
            for name in &removed {
                value.set_entity_property(name, Value::Null);
            }
            for (name, v) in &props {
                value.set_entity_property(name, v.clone());
            }
            value.set_entity_properties(props, &removed);
            if let (EntityId::Vertex(vid), Some(ctx)) = (id, ctx)
                && let Some(labels) =
                    uni_store::runtime::l0_visibility::get_vertex_labels_optional(vid, ctx)
            {
                value.set_entity_labels(labels);
            }
            fresh.insert(id, value);
        }
        Ok(fresh)
    }

    /// Refreshes, in every row, each binding of an entity written since the
    /// mark (see [`WriteMark::fresh_bindings`]).
    ///
    /// # Errors
    ///
    /// Returns an error when reading an entity's properties fails.
    pub(crate) async fn refresh_rows(
        &self,
        rows: &mut [HashMap<String, Value>],
        min_occurrences: usize,
        writer: &Writer,
        pm: &PropertyManager,
        ctx: Option<&QueryContext>,
    ) -> Result<()> {
        let vars: Vec<Vec<String>> = rows.iter().map(entity_variables).collect();
        let bindings: Vec<&Value> = rows
            .iter()
            .zip(&vars)
            .flat_map(|(row, vars)| vars.iter().filter_map(|v| row.get(v)))
            .collect();
        let fresh = self
            .fresh_bindings(&bindings, min_occurrences, writer, pm, ctx)
            .await?;
        if fresh.is_empty() {
            return Ok(());
        }
        for (row, vars) in rows.iter_mut().zip(&vars) {
            refresh_entity_bindings(row, vars, &fresh);
            sync_label_columns(row, vars);
        }
        Ok(())
    }

    /// [`WriteMark::refresh_rows`] over an Arrow batch: the cells that change
    /// are re-encoded in their column's type, every other cell is kept.
    ///
    /// # Errors
    ///
    /// Returns an error when reading an entity's properties or re-encoding a
    /// cell fails.
    pub(crate) async fn refresh_batch(
        &self,
        batch: &RecordBatch,
        writer: &Writer,
        pm: &PropertyManager,
        ctx: Option<&QueryContext>,
    ) -> DFResult<RecordBatch> {
        let df_err = |e: anyhow::Error| {
            crate::typed_error::df_error_with(format!("refreshing written entities: {e}"), e)
        };
        if batch.num_rows() == 0 {
            return Ok(batch.clone());
        }
        let before = batches_to_rows(std::slice::from_ref(batch)).map_err(df_err)?;
        let mut after = before.clone();
        self.refresh_rows(&mut after, 1, writer, pm, ctx)
            .await
            .map_err(df_err)?;
        let schema = batch.schema();
        let mut columns: Vec<arrow_array::ArrayRef> = Vec::with_capacity(batch.num_columns());
        let mut any_changed = false;
        for (idx, field) in schema.fields().iter().enumerate() {
            let name = field.name();
            let changed = |r: usize| cell_changed(before[r].get(name), after[r].get(name));
            if !(0..batch.num_rows()).any(changed) {
                columns.push(Arc::clone(batch.column(idx)));
                continue;
            }
            any_changed = true;
            let cells = (0..batch.num_rows())
                .map(|r| {
                    if changed(r) {
                        super::apply::value_to_single_row_array(
                            after[r].get(name).unwrap_or(&Value::Null),
                            field,
                        )
                    } else {
                        Ok(batch.column(idx).slice(r, 1))
                    }
                })
                .collect::<DFResult<Vec<_>>>()?;
            let refs: Vec<&dyn arrow_array::Array> = cells.iter().map(|a| a.as_ref()).collect();
            columns.push(arrow::compute::concat(&refs)?);
        }
        if !any_changed {
            // Also the only way through for a batch with no columns, which
            // `RecordBatch::try_new` cannot rebuild without a row count.
            return Ok(batch.clone());
        }
        Ok(RecordBatch::try_new(schema, columns)?)
    }
}

/// Whether a refresh changed a cell. Entities compare by identity
/// (`Value`'s `PartialEq`), so their properties and labels are compared too.
fn cell_changed(before: Option<&Value>, after: Option<&Value>) -> bool {
    match (before, after) {
        (Some(b), Some(a)) if entity_id(b).is_some() => {
            b != a
                || b.entity_properties() != a.entity_properties()
                || b.entity_labels() != a.entity_labels()
        }
        (b, a) => b != a,
    }
}

/// Copies the labels of each vertex bound to one of `vars` into the row's
/// `var._labels` column, where it has one.
fn sync_label_columns(row: &mut HashMap<String, Value>, vars: &[String]) {
    for var in vars {
        let key = format!("{var}._labels");
        if !row.contains_key(&key) {
            continue;
        }
        if let Some(labels) = row.get(var).and_then(Value::entity_labels) {
            row.insert(
                key,
                Value::List(labels.into_iter().map(Value::String).collect()),
            );
        }
    }
}

/// Apply mutations to rows using the appropriate executor helper.
async fn apply_mutations(
    mutation_ctx: &MutationContext,
    mutation_kind: &MutationKind,
    rows: &mut [HashMap<String, Value>],
    writer: &Writer,
    tx_l0: Option<&Arc<parking_lot::RwLock<uni_store::runtime::l0::L0Buffer>>>,
) -> DFResult<()> {
    tracing::trace!(
        mutation = mutation_kind_label(mutation_kind),
        rows = rows.len(),
        "Applying mutations"
    );

    let exec = &mutation_ctx.executor;
    let pm = &mutation_ctx.prop_manager;
    let params = &mutation_ctx.params;
    let ctx = mutation_ctx.query_ctx.as_ref();

    let df_err =
        |msg: &str, e: anyhow::Error| crate::typed_error::df_error_with(format!("{msg}: {e}"), e);

    match mutation_kind {
        MutationKind::Create { pattern } => {
            let (prepared, temp_vars) = Executor::prepare_pattern_for_path_binding(pattern);
            for row in rows.iter_mut() {
                exec.execute_create_binding_paths(
                    &prepared, &temp_vars, row, writer, pm, params, ctx, tx_l0,
                )
                .await
                .map_err(|e| df_err("CREATE failed", e))?;
            }
        }
        MutationKind::CreateBatch { patterns } => {
            let prepared: Vec<_> = patterns
                .iter()
                .map(Executor::prepare_pattern_for_path_binding)
                .collect();
            for row in rows.iter_mut() {
                for (pattern, temp_vars) in &prepared {
                    exec.execute_create_binding_paths(
                        pattern, temp_vars, row, writer, pm, params, ctx, tx_l0,
                    )
                    .await
                    .map_err(|e| df_err("CREATE failed", e))?;
                }
            }
        }
        MutationKind::Set { items } => {
            let prefetch = prefetch_set_targets(items, rows, pm, ctx)
                .await
                .map_err(|e| df_err("SET prefetch failed", e))?;
            carry_stored_state(&prefetch, writer, tx_l0).await?;
            // Rows run in order, and a row sees the writes of the rows before
            // it: `MATCH (n) UNWIND [1, 1, 2] AS x SET n.v = coalesce(n.v, 0)
            // + x` leaves 4, as running the SET once per row does. Each row
            // carries its own copy of `n` from the MATCH, so the latest
            // post-SET binding of every entity is kept and copied into a
            // later row that binds the same entity before it runs -- under
            // every variable of that row that binds it, not only the SET's
            // targets: `MATCH (n), (m) ... SET n.p = m.p + x` with `m` and `n`
            // one node reads the earlier rows' writes through `m`.
            let targets = set_target_variables(items);
            let mut latest: HashMap<EntityId, Value> = HashMap::new();
            for row in rows.iter_mut() {
                let bound = entity_variables(row);
                refresh_entity_bindings(row, &bound, &latest);
                exec.execute_set_items_locked(
                    items, row, writer, pm, params, ctx, tx_l0, &prefetch,
                )
                .await
                .map_err(|e| df_err("SET failed", e))?;
                for var in &targets {
                    if let Some(binding) = row.get(var)
                        && let Some(id) = entity_id(binding)
                    {
                        latest.insert(id, binding.clone());
                    }
                }
            }
        }
        MutationKind::Remove { items } => {
            let prefetch = prefetch_remove_targets(items, rows, pm, ctx)
                .await
                .map_err(|e| df_err("REMOVE prefetch failed", e))?;
            carry_stored_state(&prefetch, writer, tx_l0).await?;
            for row in rows.iter_mut() {
                exec.execute_remove_items_locked(items, row, writer, pm, ctx, tx_l0, &prefetch)
                    .await
                    .map_err(|e| df_err("REMOVE failed", e))?;
            }
        }
        MutationKind::Delete { items, detach } => {
            // Evaluate all DELETE targets and classify into nodes vs edges.
            let mut collector = DeleteCollector::new(!*detach);
            for row in rows.iter() {
                for expr in items {
                    let val = exec
                        .evaluate_expr(expr, row, pm, params, ctx)
                        .await
                        .map_err(|e| df_err("DELETE eval failed", e))?;
                    collector.add(val);
                }
            }

            // Delete edges before nodes so non-detach DELETE satisfies constraints.
            for val in &collector.edge_vals {
                exec.execute_delete_item_locked(val, false, writer, tx_l0)
                    .await
                    .map_err(|e| df_err("DELETE edge failed", e))?;
            }

            if *detach {
                let (vids, labels): (Vec<Vid>, Vec<Option<Vec<String>>>) =
                    collector.node_entries.into_iter().unzip();
                exec.batch_detach_delete_vertices(&vids, labels, writer, tx_l0)
                    .await
                    .map_err(|e| df_err("DETACH DELETE failed", e))?;
            } else {
                // Non-detach: one batched edge-dependency check across all
                // targets (Phase C — collapses N per-VID subgraph loads to
                // one), then the per-VID writer.delete_vertex calls
                // (cheap; no scan).
                let vids: Vec<Vid> = collector.node_entries.iter().map(|(v, _)| *v).collect();
                exec.batch_check_vertices_have_no_edges(&vids, writer, tx_l0)
                    .await
                    .map_err(|e| df_err("DELETE check failed", e))?;
                for (vid, labels) in &collector.node_entries {
                    writer
                        .delete_vertex(*vid, labels.clone(), tx_l0)
                        .await
                        .map_err(|e| df_err("DELETE node failed", e))?;
                }
            }
        }
        MutationKind::Merge { .. } => {
            // MERGE is handled before the writer lock in execute_mutation_inner.
            // This branch is unreachable but required for exhaustive matching.
            unreachable!("MERGE mutations are handled before apply_mutations is called");
        }
    }

    Ok(())
}

/// Extract variable names introduced by a CREATE/MERGE pattern.
///
/// Walks the pattern tree and collects all node and relationship variable names.
/// Used to compute extended output schemas for CREATE/MERGE operators.
pub fn pattern_variable_names(pattern: &Pattern) -> Vec<String> {
    let mut vars = Vec::new();
    for path in &pattern.paths {
        if let Some(ref v) = path.variable {
            vars.push(v.clone());
        }
        for element in &path.elements {
            match element {
                PatternElement::Node(n) => {
                    if let Some(ref v) = n.variable {
                        vars.push(v.clone());
                    }
                }
                PatternElement::Relationship(r) => {
                    if let Some(ref v) = r.variable {
                        vars.push(v.clone());
                    }
                }
                PatternElement::Parenthesized { pattern, .. } => {
                    // Recurse into parenthesized sub-patterns
                    let sub = Pattern {
                        paths: vec![pattern.as_ref().clone()],
                    };
                    vars.extend(pattern_variable_names(&sub));
                }
            }
        }
    }
    vars
}

/// Normalize a schema for mutation output.
///
/// After mutation processing, entity values (nodes/edges) are stored as
/// `Value::Map` in row HashMaps. The input schema may have Struct columns
/// for these entities, but `rows_to_batches()` encodes Map values as
/// cv_encoded LargeBinary. This function converts Struct and Binary entity
/// columns to cv_encoded LargeBinary to match the actual output format.
fn normalize_mutation_schema(schema: &SchemaRef) -> SchemaRef {
    use arrow_schema::{Field, Schema};

    // Detect any field whose type round-trips through `rows_to_batches` as
    // CV-encoded LargeBinary, so the declared schema must match or
    // `RecordBatch::try_new` rejects the batch with "column types must
    // match schema types".
    //   * `Struct(_)` — bare graph entities (Node/Edge).
    //   * `List<Struct>` / `LargeList<Struct>` — the VLP-bound edge-list
    //     `r` from `MATCH (a)-[r*1..2]->(b)`.
    //   * `List<T>` for any T that `arrow_convert::values_to_array` doesn't
    //     know how to construct from `Value::List` (today: everything
    //     except `List<Utf8>`). RecursiveCTE-side WHERE-IN aggregations
    //     emit `List<Int64>` here, for example.
    fn needs_norm(dt: &DataType) -> bool {
        match dt {
            DataType::Struct(_) => true,
            DataType::List(inner) | DataType::LargeList(inner) => {
                !matches!(inner.data_type(), DataType::Utf8)
            }
            _ => false,
        }
    }

    if !schema.fields().iter().any(|f| needs_norm(f.data_type())) {
        return schema.clone();
    }

    let fields: Vec<Arc<Field>> = schema
        .fields()
        .iter()
        .map(|field| {
            if needs_norm(field.data_type()) {
                let mut metadata = field.metadata().clone();
                metadata.insert("cv_encoded".to_string(), "true".to_string());
                Arc::new(
                    Field::new(field.name(), DataType::LargeBinary, true).with_metadata(metadata),
                )
            } else {
                field.clone()
            }
        })
        .collect();

    Arc::new(Schema::new(fields))
}

/// Compute an extended output schema that includes columns for newly created variables.
///
/// Extracts variables from CREATE/MERGE patterns and adds:
/// - Bare cv_encoded LargeBinary column for each variable
/// - System dotted columns based on element type:
///   - Node → `{var}._vid` (UInt64), `{var}._labels` (LargeBinary cv_encoded)
///   - Edge → `{var}._eid` (UInt64), `{var}._type` (LargeBinary cv_encoded)
///   - Path → bare column only (no system columns)
///
/// Property access on mutation variables uses dynamic `index()` UDF extraction,
/// so property columns are NOT added here.
///
/// Also normalizes existing Struct entity columns to cv_encoded LargeBinary,
/// since after mutation processing, entities are stored as Maps in row HashMaps.
pub fn extended_schema_for_new_vars(input_schema: &SchemaRef, patterns: &[Pattern]) -> SchemaRef {
    use arrow_schema::{Field, Schema};

    // First normalize existing columns
    let normalized = normalize_mutation_schema(input_schema);

    let existing_names: HashSet<&str> = normalized
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();

    let mut fields: Vec<Arc<arrow_schema::Field>> = normalized.fields().to_vec();
    let mut added: HashSet<String> = HashSet::new();

    fn cv_metadata() -> std::collections::HashMap<String, String> {
        let mut m = std::collections::HashMap::new();
        m.insert("cv_encoded".to_string(), "true".to_string());
        m
    }

    fn add_bare_column(
        var: &str,
        fields: &mut Vec<Arc<arrow_schema::Field>>,
        existing: &HashSet<&str>,
        added: &mut HashSet<String>,
    ) -> bool {
        if existing.contains(var) || added.contains(var) {
            return false;
        }
        added.insert(var.to_string());
        fields.push(Arc::new(
            Field::new(var, DataType::LargeBinary, true).with_metadata(cv_metadata()),
        ));
        true
    }

    for pattern in patterns {
        for path in &pattern.paths {
            // Path variable (e.g., `p` in `MERGE p = (a)-[r]->(b)`)
            if let Some(ref var) = path.variable {
                add_bare_column(var, &mut fields, &existing_names, &mut added);
            }
            for element in &path.elements {
                match element {
                    PatternElement::Node(n) => {
                        if let Some(ref var) = n.variable
                            && add_bare_column(var, &mut fields, &existing_names, &mut added)
                        {
                            // Node system columns for id()/labels()
                            fields.push(Arc::new(Field::new(
                                format!("{var}._vid"),
                                DataType::UInt64,
                                true,
                            )));
                            fields.push(Arc::new(
                                Field::new(format!("{var}._labels"), DataType::LargeBinary, true)
                                    .with_metadata(cv_metadata()),
                            ));
                        }
                    }
                    PatternElement::Relationship(r) => {
                        if let Some(ref var) = r.variable
                            && add_bare_column(var, &mut fields, &existing_names, &mut added)
                        {
                            // Edge system columns for id()/type()
                            fields.push(Arc::new(Field::new(
                                format!("{var}._eid"),
                                DataType::UInt64,
                                true,
                            )));
                            fields.push(Arc::new(
                                Field::new(format!("{var}._type"), DataType::LargeBinary, true)
                                    .with_metadata(cv_metadata()),
                            ));
                        }
                    }
                    PatternElement::Parenthesized { pattern, .. } => {
                        // Recurse into sub-patterns. Pass current fields as
                        // input so the recursive call's `existing_names` check
                        // prevents duplicates for variables already added.
                        let sub = Pattern {
                            paths: vec![pattern.as_ref().clone()],
                        };
                        let sub_schema = extended_schema_for_new_vars(
                            &Arc::new(Schema::new(fields.clone())),
                            &[sub],
                        );
                        // Sync `added` from new fields to prevent duplicates
                        // if a later pattern element reuses a variable.
                        for field in sub_schema.fields() {
                            added.insert(field.name().clone());
                        }
                        fields = sub_schema.fields().to_vec();
                    }
                }
            }
        }
    }

    Arc::new(Schema::new(fields))
}

/// Human-readable label for a MutationKind (used in tracing spans).
fn mutation_kind_label(kind: &MutationKind) -> &'static str {
    match kind {
        MutationKind::Create { .. } => "CREATE",
        MutationKind::CreateBatch { .. } => "CREATE_BATCH",
        MutationKind::Set { .. } => "SET",
        MutationKind::Remove { .. } => "REMOVE",
        MutationKind::Delete { .. } => "DELETE",
        MutationKind::Merge { .. } => "MERGE",
    }
}

// ============================================================================
// Unified MutationExec: single ExecutionPlan for all mutation kinds
// ============================================================================

/// Unified DataFusion `ExecutionPlan` for all Cypher mutation clauses
/// (CREATE, SET, REMOVE, DELETE).
///
/// Instead of four near-identical ExecutionPlan structs, this single struct
/// holds a [`MutationKind`] discriminant and delegates to the shared
/// [`execute_mutation_stream`] implementation. Typed constructors in
/// `mutation_create`, `mutation_set`, `mutation_remove`, and `mutation_delete`
/// provide ergonomic construction with the correct kind.
#[derive(Debug)]
pub struct MutationExec {
    /// Child plan producing input rows.
    input: Arc<dyn ExecutionPlan>,

    /// The kind of mutation to apply.
    kind: MutationKind,

    /// Display name for EXPLAIN output.
    display_name: &'static str,

    /// Shared mutation context with executor and writer.
    mutation_ctx: Arc<MutationContext>,

    /// Output schema (input schema, mutations are side effects).
    schema: SchemaRef,

    /// Plan properties for DataFusion optimizer.
    properties: Arc<PlanProperties>,

    /// Metrics.
    metrics: ExecutionPlanMetricsSet,
}

impl MutationExec {
    /// Create a new `MutationExec` with the given kind.
    ///
    /// The output schema is derived from the input schema with Struct entity
    /// columns normalized to cv_encoded LargeBinary. For mutations that
    /// introduce new variables (CREATE, MERGE), use [`Self::new_with_schema`] instead.
    pub fn new(
        input: Arc<dyn ExecutionPlan>,
        kind: MutationKind,
        display_name: &'static str,
        mutation_ctx: Arc<MutationContext>,
    ) -> Self {
        let schema = normalize_mutation_schema(&input.schema());
        let properties = compute_plan_properties(schema.clone());
        Self {
            input,
            kind,
            display_name,
            mutation_ctx,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    /// Create a new `MutationExec` with an explicit output schema.
    ///
    /// Used by CREATE and MERGE operators whose output includes newly created
    /// variables not present in the input schema.
    pub fn new_with_schema(
        input: Arc<dyn ExecutionPlan>,
        kind: MutationKind,
        display_name: &'static str,
        mutation_ctx: Arc<MutationContext>,
        output_schema: SchemaRef,
    ) -> Self {
        let properties = compute_plan_properties(output_schema.clone());
        Self {
            input,
            kind,
            display_name,
            mutation_ctx,
            schema: output_schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for MutationExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        if matches!(&self.kind, MutationKind::Delete { detach: true, .. }) {
            write!(f, "{} [DETACH]", self.display_name)
        } else {
            write!(f, "{}", self.display_name)
        }
    }
}

impl ExecutionPlan for MutationExec {
    fn name(&self) -> &str {
        self.display_name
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
            return Err(datafusion::error::DataFusionError::Plan(format!(
                "{} requires exactly one child",
                self.display_name,
            )));
        }
        Ok(Arc::new(MutationExec::new_with_schema(
            children[0].clone(),
            self.kind.clone(),
            self.display_name,
            self.mutation_ctx.clone(),
            self.schema.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);
        execute_mutation_stream(
            self.input.clone(),
            self.schema.clone(),
            self.mutation_ctx.clone(),
            self.kind.clone(),
            partition,
            context,
            meter,
        )
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

/// Create a new `MutationExec` configured for a CREATE clause.
///
/// Computes an extended output schema that includes LargeBinary cv_encoded
/// columns for any variables introduced by the pattern that are not already
/// in the input schema.
pub fn new_create_exec(
    input: Arc<dyn ExecutionPlan>,
    pattern: Pattern,
    mutation_ctx: Arc<MutationContext>,
) -> MutationExec {
    let output_schema =
        extended_schema_for_new_vars(&input.schema(), std::slice::from_ref(&pattern));
    MutationExec::new_with_schema(
        input,
        MutationKind::Create { pattern },
        "MutationCreateExec",
        mutation_ctx,
        output_schema,
    )
}

/// Create a new `MutationExec` configured for a MERGE clause.
///
/// Computes an extended output schema that includes LargeBinary cv_encoded
/// columns for any variables introduced by the pattern that are not already
/// in the input schema.
pub fn new_merge_exec(
    input: Arc<dyn ExecutionPlan>,
    pattern: Pattern,
    on_match: Option<SetClause>,
    on_create: Option<SetClause>,
    mutation_ctx: Arc<MutationContext>,
) -> MutationExec {
    let output_schema =
        extended_schema_for_new_vars(&input.schema(), std::slice::from_ref(&pattern));
    MutationExec::new_with_schema(
        input,
        MutationKind::Merge {
            pattern,
            on_match,
            on_create,
        },
        "MutationMergeExec",
        mutation_ctx,
        output_schema,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{Field, Schema};

    #[test]
    fn test_batches_to_rows_basic() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int64, true),
        ]));

        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob")])),
                Arc::new(Int64Array::from(vec![Some(30), Some(25)])),
            ],
        )
        .unwrap();

        let rows = batches_to_rows(&[batch]).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("name"), Some(&Value::String("Alice".into())));
        assert_eq!(rows[0].get("age"), Some(&Value::Int(30)));
        assert_eq!(rows[1].get("name"), Some(&Value::String("Bob".into())));
        assert_eq!(rows[1].get("age"), Some(&Value::Int(25)));
    }

    #[test]
    fn test_rows_to_batches_basic() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int64, true),
        ]));

        let rows = vec![
            {
                let mut m = HashMap::new();
                m.insert("name".to_string(), Value::String("Alice".into()));
                m.insert("age".to_string(), Value::Int(30));
                m
            },
            {
                let mut m = HashMap::new();
                m.insert("name".to_string(), Value::String("Bob".into()));
                m.insert("age".to_string(), Value::Int(25));
                m
            },
        ];

        let batches = rows_to_batches(&rows, &schema).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 2);
        assert_eq!(batches[0].schema(), schema);
    }

    #[test]
    fn test_roundtrip_scalar_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("i", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("b", DataType::Boolean, true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![Some("hello")])),
                Arc::new(Int64Array::from(vec![Some(42)])),
                Arc::new(arrow_array::Float64Array::from(vec![Some(3.125)])),
                Arc::new(arrow_array::BooleanArray::from(vec![Some(true)])),
            ],
        )
        .unwrap();

        // Roundtrip: batches → rows → batches
        let rows = batches_to_rows(&[batch]).unwrap();
        let output_batches = rows_to_batches(&rows, &schema).unwrap();

        assert_eq!(output_batches.len(), 1);
        assert_eq!(output_batches[0].num_rows(), 1);

        // Verify roundtrip fidelity
        let roundtrip_rows = batches_to_rows(&output_batches).unwrap();
        assert_eq!(roundtrip_rows.len(), 1);
        assert_eq!(
            roundtrip_rows[0].get("s"),
            Some(&Value::String("hello".into()))
        );
        assert_eq!(roundtrip_rows[0].get("i"), Some(&Value::Int(42)));
        assert_eq!(roundtrip_rows[0].get("b"), Some(&Value::Bool(true)));
        // Float comparison
        if let Some(Value::Float(f)) = roundtrip_rows[0].get("f") {
            assert!((*f - 3.125).abs() < 1e-10);
        } else {
            panic!("Expected float value");
        }
    }

    #[test]
    fn test_roundtrip_cypher_value_encoded() {
        use std::collections::HashMap as StdHashMap;

        // Create a schema with a cv_encoded LargeBinary column (entity column)
        let mut metadata = StdHashMap::new();
        metadata.insert("cv_encoded".to_string(), "true".to_string());
        let field = Field::new("n", DataType::LargeBinary, true).with_metadata(metadata);
        let schema = Arc::new(Schema::new(vec![field]));

        // A node's entity map, as the engine encodes one (`_vid` and `_labels`).
        let mut node_map = HashMap::new();
        node_map.insert("name".to_string(), Value::String("Alice".into()));
        node_map.insert("_vid".to_string(), Value::Int(1));
        node_map.insert("_labels".to_string(), Value::List(vec![]));
        let map_val = Value::Map(node_map);

        // Encode to CypherValue bytes
        let encoded = uni_common::cypher_value_codec::encode(&map_val);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::LargeBinaryArray::from(vec![Some(
                encoded.as_slice(),
            )]))],
        )
        .unwrap();

        // Roundtrip
        let rows = batches_to_rows(&[batch]).unwrap();
        assert_eq!(rows.len(), 1);

        // The decoded value is the entity itself, in its native form: the
        // decoder canonicalises an entity map so one entity has one encoding
        // (#234). Asserting identity and properties rather than the variant is
        // the stronger check — it is what the round-trip has to preserve, and it
        // holds whichever encoding the decoder settles on.
        let val = rows[0].get("n").unwrap();
        assert_eq!(
            val.entity_vid(),
            Some(uni_common::Vid::from(1)),
            "the entity's identity must survive the round-trip"
        );
        assert_eq!(val.entity_property("name"), Value::String("Alice".into()));

        let output_batches = rows_to_batches(&rows, &schema).unwrap();
        assert_eq!(output_batches[0].num_rows(), 1);

        // Verify we can decode it back
        let roundtrip_rows = batches_to_rows(&output_batches).unwrap();
        assert_eq!(roundtrip_rows.len(), 1);
    }

    #[test]
    fn test_empty_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));

        let batches = rows_to_batches(&[], &schema).unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 0);
    }
}
