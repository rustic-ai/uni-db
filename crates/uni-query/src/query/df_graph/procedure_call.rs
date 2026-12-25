// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Procedure call execution plan for DataFusion.
//!
//! This module provides [`GraphProcedureCallExec`], a DataFusion [`ExecutionPlan`] that
//! executes Cypher `CALL` procedures natively within the DataFusion engine.
//!
//! Used for composite queries where a `CALL` is followed by `MATCH`, e.g.:
//! ```text
//! CALL uni.schema.labels() YIELD label
//! MATCH (n:Person) WHERE label = 'Person'
//! RETURN n.name, label
//! ```

use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result as DFResult;
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::Stream;
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use uni_common::Value;
use uni_cypher::ast::Expr;
use uni_plugin::metered::OperatorMeter;

use crate::query::df_graph::GraphExecutionContext;
use crate::query::df_graph::common::{
    arrow_err, compute_plan_properties, concat_accounted, evaluate_simple_expr, exec_err,
    labels_data_type,
};
use crate::query::df_graph::scan::{property_field, resolve_property_type};
use crate::query::executor::procedure_host::{judge_call, judge_for};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};

/// Maps a user-provided yield name to a canonical name.
///
/// - `vid`, `_vid` → `vid`
/// - `distance`, `dist`, `_distance` → `distance`
/// - `score`, `_score` → `score`
/// - `vector_score`, `fts_score`, `raw_score`, `rerank_score`,
///   `_rerank_score` → matching canonical
/// - anything else → `node` (treated as a node-variable yield, which
///   the planner expands into `<name>._vid + <name> + <name>._labels +
///   <name>.<prop>` columns when the target procedure has opted into
///   node-shaped yields via the `_yield_kind = node_vid_source` field
///   metadata tag on its signature).
pub(crate) fn map_yield_to_canonical(yield_name: &str) -> &'static str {
    match yield_name.to_lowercase().as_str() {
        "vid" | "_vid" => "vid",
        "distance" | "dist" | "_distance" => "distance",
        "score" | "_score" => "score",
        "vector_score" => "vector_score",
        "fts_score" => "fts_score",
        "sparse_score" => "sparse_score",
        "raw_score" => "raw_score",
        "rerank_score" | "_rerank_score" => "rerank_score",
        _ => "node",
    }
}

/// Built-in procedure names that produce node-shaped yields. Mirrors
/// the runtime convention encoded via signature metadata
/// (`_yield_kind = node_vid_source`) — kept synchronized so planning
/// paths without a `PluginRegistry` in scope (variable-kind collection,
/// the simplified schema inferrer in `common.rs`) can still detect
/// node-yield procedures.
///
/// The authoritative source for new plugins is the field-metadata tag;
/// this list is only consulted by paths that can't reach the registry.
pub(crate) const NODE_YIELD_PROCEDURE_NAMES: &[&str] = &[
    "uni.vector.query",
    "uni.fts.query",
    "uni.sparse.query",
    "uni.search",
    // M5g — `uni.create.vNode` yields a typed Node column via the
    // same `_yield_kind = node_vid_source` mechanism, expanded by
    // `expand_node_yield_fields` into the canonical
    // `<n>._vid + <n> + <n>._labels + <n>.<prop>` tuple.
    "uni.create.vNode",
];

/// Returns `true` if `name` identifies a procedure whose plugin
/// signature declares a node-shaped yield (canonically the `vid` field
/// tagged with `_yield_kind = node_vid_source`).
pub(crate) fn is_node_yield_procedure_static(name: &str) -> bool {
    NODE_YIELD_PROCEDURE_NAMES.contains(&name)
}

/// Arrow type to assign a search-canonical yield name when the
/// procedure's signature doesn't declare it explicitly (e.g.
/// `YIELD distance` against `uni.fts.query`, which has no distance
/// metric — runtime emits null, planner still needs a type).
pub(crate) fn canonical_search_type(canonical: &str) -> DataType {
    match canonical {
        "distance" => DataType::Float64,
        "score" | "vector_score" | "fts_score" | "sparse_score" | "raw_score" | "rerank_score" => {
            DataType::Float32
        }
        "vid" => DataType::Int64,
        _ => DataType::Utf8,
    }
}

/// Expand a node-shaped yield into the canonical column tuple:
/// `<name>._vid + <name> + <name>._labels + <name>.<prop>...`. The
/// property columns come from the planner-supplied `target_properties`
/// map (the set of properties accessed downstream of the procedure
/// call); property types are resolved from any matching label in the
/// schema since the procedure may emit vertices of any label.
fn expand_node_yield_fields(
    output_name: &str,
    target_properties: &HashMap<String, Vec<String>>,
    graph_ctx: &GraphExecutionContext,
    fields: &mut Vec<Field>,
) {
    fields.push(Field::new(
        format!("{}._vid", output_name),
        DataType::UInt64,
        false,
    ));
    fields.push(Field::new(output_name, DataType::Utf8, false));
    fields.push(Field::new(
        format!("{}._labels", output_name),
        labels_data_type(),
        true,
    ));

    if let Some(props) = target_properties.get(output_name) {
        let uni_schema = graph_ctx.storage().schema_manager().schema();
        for prop_name in props {
            let col_name = format!("{}.{}", output_name, prop_name);
            let arrow_type = resolve_property_type(prop_name, None);
            let resolved_type = uni_schema
                .properties
                .values()
                .find_map(|label_props| {
                    label_props
                        .get(prop_name.as_str())
                        .map(|_| resolve_property_type(prop_name, Some(label_props)))
                })
                .unwrap_or(arrow_type);
            let uni_type = uni_schema
                .properties
                .values()
                .find_map(|label_props| label_props.get(prop_name.as_str()).map(|m| &m.r#type));
            fields.push(property_field(&col_name, resolved_type, uni_type));
        }
    }
}

/// Build an output `Field` for a yield based on a signature field, using
/// the user's output name (alias or yield name) and preserving the
/// signature field's data type, nullability, and metadata.
/// Whether a procedure output field carries an entity's identity (a vid or an
/// eid) rather than a value: node-shaped yield metadata, or an id column name.
pub(crate) fn is_identity_field(field: &Field) -> bool {
    let name = field.name();
    field.metadata().contains_key("_yield_kind")
        || matches!(name.as_str(), "_vid" | "_eid")
        || name.ends_with("._vid")
        || name.ends_with("._eid")
}

/// The planned field for a declared procedure output.
///
/// A plain `UInt64` *value* yield is planned as a Cypher value
/// (`LargeBinary`), and [`widen_unsigned_yields`] converts its column: Cypher
/// has one, signed, integer type, so an unsigned value past `i64::MAX` is the
/// float it is. Read with `as i64` it wrapped, and `u64::MAX` came back as
/// `-1`. An identity field keeps `UInt64` (see [`is_identity_field`]).
fn field_from_signature(col_name: &str, sig_field: &Field) -> Field {
    let data_type = match sig_field.data_type() {
        DataType::UInt64 if !is_identity_field(sig_field) => DataType::LargeBinary,
        other => other.clone(),
    };
    let mut new_field = Field::new(col_name, data_type, sig_field.is_nullable());
    if !sig_field.metadata().is_empty() {
        new_field = new_field.with_metadata(sig_field.metadata().clone());
    }
    new_field
}

/// Converts each `UInt64` column the plan types as a Cypher value (a plain
/// unsigned yield, see [`field_from_signature`]) into that Cypher value: an
/// integer while it fits, the float it is past `i64::MAX`.
fn widen_unsigned_yields(batch: RecordBatch, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let planned_as_value = |col: &ArrayRef, planned: &Field| {
        col.data_type() == &DataType::UInt64 && planned.data_type() == &DataType::LargeBinary
    };
    if batch.num_columns() != schema.fields().len()
        || !batch
            .columns()
            .iter()
            .zip(schema.fields())
            .any(|(col, planned)| planned_as_value(col, planned))
    {
        return Ok(batch);
    }
    let batch_schema = batch.schema();
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for ((col, field), planned) in batch
        .columns()
        .iter()
        .zip(batch_schema.fields())
        .zip(schema.fields())
    {
        if !planned_as_value(col, planned) {
            fields.push(field.as_ref().clone());
            columns.push(Arc::clone(col));
            continue;
        }
        let unsigned = col
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| exec_err("UInt64 column is not a UInt64Array"))?;
        let values: arrow_array::LargeBinaryArray = unsigned
            .iter()
            .map(|v| v.map(|v| uni_common::cypher_value_codec::encode(&Value::from(v))))
            .collect();
        fields.push(
            Field::new(field.name(), DataType::LargeBinary, true)
                .with_metadata(field.metadata().clone()),
        );
        columns.push(Arc::new(values));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow_err)
}

/// Procedure call execution plan for DataFusion.
///
/// Executes Cypher CALL procedures (schema introspection, vector search, FTS, etc.)
/// and emits results as Arrow RecordBatches.
pub struct GraphProcedureCallExec {
    /// Graph execution context for storage access.
    graph_ctx: Arc<GraphExecutionContext>,

    /// Fully qualified procedure name (e.g. "uni.schema.labels").
    procedure_name: String,

    /// Argument expressions from the CALL clause.
    arguments: Vec<Expr>,

    /// What of the call was authorized with the statement; the rest is judged
    /// when it runs.
    judged: crate::authz::CallJudged,

    /// Yield items: (original_name, optional_alias).
    yield_items: Vec<(String, Option<String>)>,

    /// Query parameters for expression evaluation.
    params: uni_common::Params,

    /// Outer values from correlated context (e.g. MATCH variables).
    outer_values: HashMap<String, Value>,

    /// Target properties per variable (for node-like yields).
    target_properties: HashMap<String, Vec<String>>,

    /// Output schema.
    schema: SchemaRef,

    /// Plan properties.
    properties: Arc<PlanProperties>,

    /// Execution metrics.
    metrics: ExecutionPlanMetricsSet,

    /// The physical form of each argument the constant evaluator does not
    /// cover (`None` for one it does); empty when every argument is covered.
    compiled_arguments: Vec<Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>>>,
}

impl fmt::Debug for GraphProcedureCallExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphProcedureCallExec")
            .field("procedure_name", &self.procedure_name)
            .field("yield_items", &self.yield_items)
            .finish()
    }
}

impl GraphProcedureCallExec {
    /// Create a new procedure call execution plan.
    pub fn new(
        graph_ctx: Arc<GraphExecutionContext>,
        procedure_name: String,
        arguments: Vec<Expr>,
        yield_items: Vec<(String, Option<String>)>,
        params: uni_common::Params,
        outer_values: HashMap<String, Value>,
        target_properties: HashMap<String, Vec<String>>,
    ) -> Self {
        let schema = Self::build_schema(
            &procedure_name,
            &yield_items,
            &target_properties,
            &graph_ctx,
        );
        let properties = compute_plan_properties(schema.clone());

        Self {
            graph_ctx,
            procedure_name,
            arguments,
            yield_items,
            params,
            outer_values,
            target_properties,
            schema,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            compiled_arguments: Vec::new(),
            judged: crate::authz::CallJudged::WithStatement {
                constant: Vec::new(),
            },
        }
    }

    /// Attach the physical form of the arguments the constant evaluator does
    /// not cover (`None` for one it does), compiled by the physical planner.
    #[must_use]
    pub fn with_compiled_arguments(
        mut self,
        compiled: Vec<Option<Arc<dyn datafusion::physical_expr::PhysicalExpr>>>,
    ) -> Self {
        self.compiled_arguments = compiled;
        self
    }

    /// Say what of the call was judged with the statement. Without it no
    /// argument was, and each is judged when the call runs.
    #[must_use]
    pub fn with_judged(mut self, judged: crate::authz::CallJudged) -> Self {
        self.judged = judged;
        self
    }

    /// Build the output schema based on the procedure's plugin signature
    /// and the user's YIELD clause.
    ///
    /// Lookup order:
    /// 1. Plugin path — `ProcedureRegistry::resolve_user_procedure`. When
    ///    the plugin opts into node-shaped yields by tagging a signature
    ///    field with `_yield_kind = node_vid_source` (canonically the
    ///    `vid` field on search procs), unknown yield names are canonical-
    ///    aliased via [`map_yield_to_canonical`] and the canonical `node`
    ///    case expands into the property-bearing column tuple.
    /// 2. Legacy TCK mock-registry path — for procedure shells whose
    ///    output types still come from the `proc_def.outputs` table.
    /// 3. Unknown / void — empty schema or Utf8 fallback columns.
    fn build_schema(
        procedure_name: &str,
        yield_items: &[(String, Option<String>)],
        target_properties: &HashMap<String, Vec<String>>,
        graph_ctx: &GraphExecutionContext,
    ) -> SchemaRef {
        let mut fields = Vec::new();

        if let Some(registry) = graph_ctx.procedure_registry()
            && let Some(entry) = registry.resolve_user_procedure(procedure_name)
        {
            let supports_node_yield = entry.signature.yields.iter().any(|f| {
                f.metadata()
                    .get("_yield_kind")
                    .is_some_and(|v| v == "node_vid_source")
            });

            for (yield_name, alias) in yield_items {
                let col_name = alias.as_ref().unwrap_or(yield_name);

                if supports_node_yield {
                    let canonical = map_yield_to_canonical(yield_name);
                    if canonical == "node" {
                        expand_node_yield_fields(
                            col_name,
                            target_properties,
                            graph_ctx,
                            &mut fields,
                        );
                        continue;
                    }
                    // Canonical aliasing (e.g. `_vid` → `vid`): look up the
                    // canonical name in the signature first, then fall back
                    // to the standard search-canonical type table for
                    // yields the proc doesn't declare (e.g. `distance`
                    // against `uni.fts.query`).
                    if let Some(sig_field) = entry
                        .signature
                        .yields
                        .iter()
                        .find(|f| f.name() == canonical)
                    {
                        fields.push(field_from_signature(col_name, sig_field));
                    } else {
                        fields.push(Field::new(col_name, canonical_search_type(canonical), true));
                    }
                    continue;
                }

                // Non-node-yield procedures: exact-name match against the
                // signature; Utf8 fallback if the user requested a yield
                // not declared by the plugin.
                let field = declared_yield_field(registry, procedure_name, yield_name, col_name)
                    .unwrap_or_else(|| Field::new(col_name, DataType::Utf8, true));
                fields.push(field);
            }
        } else if let Some(registry) = graph_ctx.procedure_registry()
            && (registry.resolve_user_algorithm(procedure_name).is_some()
                || registry.get(procedure_name).is_some())
        {
            for (name, alias) in yield_items {
                let col_name = alias.as_ref().unwrap_or(name);
                let field = declared_yield_field(registry, procedure_name, name, col_name)
                    .unwrap_or_else(|| Field::new(col_name, DataType::Utf8, true));
                fields.push(field);
            }
        } else if yield_items.is_empty() {
            // Void procedure (no YIELD) — no output columns.
        } else {
            for (name, alias) in yield_items {
                let col_name = alias.as_ref().unwrap_or(name);
                fields.push(Field::new(col_name, DataType::Utf8, true));
            }
        }

        Arc::new(Schema::new(fields))
    }
}

/// The output field a procedure declares for `yield_name`, renamed to
/// `col_name`; `None` when no registered procedure declares it.
///
/// Looks in the order dispatch resolves a name: a plugin signature, an
/// algorithm provider's output fields (registered without a procedure
/// signature), then a legacy registered procedure's outputs. Both the
/// standalone call and the per-row call under `Apply` type their columns
/// from this, so a yield has the same type in either position.
pub(crate) fn declared_yield_field(
    registry: &crate::query::executor::procedure::ProcedureRegistry,
    procedure_name: &str,
    yield_name: &str,
    col_name: &str,
) -> Option<Field> {
    if let Some(entry) = registry.resolve_user_procedure(procedure_name) {
        return entry
            .signature
            .yields
            .iter()
            .find(|f| f.name() == yield_name)
            .map(|f| field_from_signature(col_name, f));
    }
    if let Some(entry) = registry.resolve_user_algorithm(procedure_name) {
        return entry
            .provider
            .signature()
            .output_fields
            .iter()
            .find(|f| f.name() == yield_name)
            .map(|f| field_from_signature(col_name, f));
    }
    registry.get(procedure_name).and_then(|proc_def| {
        proc_def
            .outputs
            .iter()
            .find(|o| o.name == yield_name)
            .map(|o| {
                Field::new(
                    col_name,
                    procedure_value_type_to_arrow(&o.output_type),
                    true,
                )
            })
    })
}

/// Convert an algorithm `ValueType` to an Arrow `DataType`.
pub(crate) fn value_type_to_arrow(vt: &uni_algo::algo::procedures::ValueType) -> DataType {
    use uni_algo::algo::procedures::ValueType;
    match vt {
        ValueType::Int => DataType::Int64,
        ValueType::Float => DataType::Float64,
        ValueType::String => DataType::Utf8,
        ValueType::Bool => DataType::Boolean,
        ValueType::List
        | ValueType::Map
        | ValueType::Node
        | ValueType::Relationship
        | ValueType::Path
        | ValueType::Any => DataType::Utf8,
    }
}

/// The output field for an algorithm yield named `name` of type `vt`.
///
/// A list, map or path yield is a `LargeBinary` CypherValue column tagged
/// `cv_encoded`, the engine's representation of a dynamic value, so every
/// consumer (`size()`, `UNWIND`, indexing, `IN`, comparison) sees the value
/// itself. A node or relationship yield carries the entity's id and is an
/// `Int64` column, comparable with `id(n)`. Both used to be `Utf8` columns of
/// the value's text, parsed back only when rows were returned, so inside the
/// query `size(nodeIds)` counted characters and `id(n) = node` never matched.
pub(crate) fn algo_yield_field(name: &str, vt: &uni_algo::algo::procedures::ValueType) -> Field {
    use uni_algo::algo::procedures::ValueType;
    match vt {
        ValueType::List | ValueType::Map | ValueType::Path => {
            Field::new(name.to_owned(), DataType::LargeBinary, true).with_metadata(HashMap::from([
                ("cv_encoded".to_owned(), "true".to_owned()),
            ]))
        }
        ValueType::Node | ValueType::Relationship => {
            Field::new(name.to_owned(), DataType::Int64, true)
        }
        other => Field::new(name.to_owned(), value_type_to_arrow(other), true),
    }
}

/// Convert a `ProcedureValueType` to an Arrow `DataType`.
fn procedure_value_type_to_arrow(
    vt: &crate::query::executor::procedure::ProcedureValueType,
) -> DataType {
    use crate::query::executor::procedure::ProcedureValueType;
    match vt {
        ProcedureValueType::Integer => DataType::Int64,
        ProcedureValueType::Float | ProcedureValueType::Number => DataType::Float64,
        ProcedureValueType::Boolean => DataType::Boolean,
        ProcedureValueType::String => DataType::Utf8,
        // An untyped output keeps each value as it is, tagged.
        ProcedureValueType::Any => DataType::LargeBinary,
    }
}

impl DisplayAs for GraphProcedureCallExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "GraphProcedureCallExec: procedure={}",
            self.procedure_name
        )
    }
}

impl ExecutionPlan for GraphProcedureCallExec {
    fn name(&self) -> &str {
        "GraphProcedureCallExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(datafusion::error::DataFusionError::Internal(
                "GraphProcedureCallExec has no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let meter = OperatorMeter::new(&self.metrics, partition);

        // Evaluate arguments upfront (outer_values provides MATCH-bound
        // variables). A function call resolves as in the row evaluator: a
        // built-in, then a plugin scalar (the session registry in scope, then
        // the instance registry), then a custom function.
        let instance = self.graph_ctx.plugin_registry().cloned();
        let custom = self
            .graph_ctx
            .parent_executor()
            .and_then(|e| e.custom_function_registry.clone());
        let functions = |name: &str, args: &[&Value]| {
            crate::query::df_udfs_plugin::find_plugin_scalar(instance.as_ref(), name)
                .map(|entry| {
                    crate::query::df_udfs_plugin::invoke_plugin_scalar_row(&entry, name, args)
                })
                .or_else(|| {
                    custom.as_ref().and_then(|r| r.get(name)).map(|f| {
                        let args: Vec<Value> = args.iter().map(|&arg| arg.clone()).collect();
                        f(&args).map_err(anyhow::Error::new)
                    })
                })
        };
        let mut evaluated_args = Vec::with_capacity(self.arguments.len());
        for (i, arg) in self.arguments.iter().enumerate() {
            let value = match self.compiled_arguments.get(i).and_then(Option::as_ref) {
                // Compiled as a `RETURN` expression: evaluate it over one row
                // with no columns.
                Some(expr) => {
                    let one_row = RecordBatch::try_new_with_options(
                        Arc::new(Schema::empty()),
                        Vec::new(),
                        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
                    )
                    .map_err(arrow_err)?;
                    let column = expr.evaluate(&one_row)?.into_array(1)?;
                    uni_store::storage::arrow_convert::arrow_to_value(column.as_ref(), 0, None)
                        .map_err(|e| {
                            datafusion::error::DataFusionError::Execution(format!(
                                "Procedure '{}': argument {}: {e}",
                                self.procedure_name,
                                i + 1
                            ))
                        })?
                }
                None => evaluate_simple_expr(arg, &self.params, &self.outer_values, &functions)?,
            };
            evaluated_args.push(value);
        }

        Ok(meter.output(Box::pin(ProcedureCallStream::new(
            self.graph_ctx.clone(),
            self.procedure_name.clone(),
            (evaluated_args, self.judged.clone()),
            self.yield_items.clone(),
            self.target_properties.clone(),
            self.schema.clone(),
            // #261. The buffered path holds every batch a plugin yields and
            // then concatenates them, so the parts and the whole are live at
            // once -- and a procedure's output size is the plugin's business,
            // not this operator's, which is exactly the case for counting it.
            Arc::clone(context.memory_pool()),
        ))))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

// ---------------------------------------------------------------------------
// Stream implementation
// ---------------------------------------------------------------------------

/// The outcome of dispatching a procedure: either a single materialized batch
/// (the buffered path used by every non-algorithm procedure) or a live provider
/// stream forwarded incrementally (the DF-4 streaming lift for algorithm
/// providers).
enum ProcStep {
    /// A single (already-projected) result batch, or `None` for no rows.
    Single(Option<RecordBatch>),
    /// A live, per-batch-projected provider stream to drain incrementally.
    Stream(SendableRecordBatchStream),
}

/// State machine for procedure call stream.
enum ProcedureCallState {
    /// Initial state, ready to start execution.
    Init,
    /// Executing the async dispatch, resolving to a [`ProcStep`].
    Executing(Pin<Box<dyn std::future::Future<Output = DFResult<ProcStep>> + Send>>),
    /// Draining a provider stream one batch at a time (DF-4).
    Draining(SendableRecordBatchStream),
    /// Stream is done.
    Done,
}

/// Stream that executes a procedure call.
struct ProcedureCallStream {
    graph_ctx: Arc<GraphExecutionContext>,
    procedure_name: String,
    evaluated_args: Vec<Value>,
    judged: crate::authz::CallJudged,
    yield_items: Vec<(String, Option<String>)>,
    target_properties: HashMap<String, Vec<String>>,
    schema: SchemaRef,
    state: ProcedureCallState,
    /// Pool the per-dispatch reservation is registered against (#261). Held as
    /// the pool rather than a reservation because the dispatch future is
    /// `'static` and cannot borrow one from the stream.
    pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
}

/// Warns of the names a reading procedure is given that the catalog has only in
/// another case.
///
/// Such a procedure answers for an unknown label with no rows.
fn warn_of_unknown_names(graph_ctx: &GraphExecutionContext, procedure: &str, args: &[Value]) {
    let storage = graph_ctx.storage();
    let names = judge_for(graph_ctx.procedure_registry(), storage).read_by_call(procedure, args);
    let schema = storage.schema_manager().schema();
    for name in names.labels() {
        graph_ctx.warn_of_unknown_label(&schema, name);
    }
    for name in names.rel_types() {
        graph_ctx.warn_of_unknown_edge_type(&schema, name);
    }
}

impl ProcedureCallStream {
    fn new(
        graph_ctx: Arc<GraphExecutionContext>,
        procedure_name: String,
        (evaluated_args, judged): (Vec<Value>, crate::authz::CallJudged),
        yield_items: Vec<(String, Option<String>)>,
        target_properties: HashMap<String, Vec<String>>,
        schema: SchemaRef,
        pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    ) -> Self {
        Self {
            graph_ctx,
            procedure_name,
            evaluated_args,
            judged,
            yield_items,
            target_properties,
            schema,
            state: ProcedureCallState::Init,
            pool,
        }
    }
}

impl Stream for ProcedureCallStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let plugins = self.graph_ctx.plugin_context().clone();
        plugins.sync_scope(|| self.poll_call(cx))
    }
}

impl ProcedureCallStream {
    fn poll_call(&mut self, cx: &mut Context<'_>) -> Poll<Option<DFResult<RecordBatch>>> {
        loop {
            let state = std::mem::replace(&mut self.state, ProcedureCallState::Done);

            match state {
                ProcedureCallState::Init => {
                    let graph_ctx = self.graph_ctx.clone();
                    let procedure_name = self.procedure_name.clone();
                    let evaluated_args = self.evaluated_args.clone();
                    let judged = self.judged.clone();
                    let yield_items = self.yield_items.clone();
                    let target_properties = self.target_properties.clone();
                    let schema = self.schema.clone();
                    let pool = Arc::clone(&self.pool);

                    let fut = async move {
                        let reservation =
                            MemoryConsumer::new("GraphProcedureCallExec").register(&pool);
                        graph_ctx.check_timeout().map_err(exec_err)?;
                        judge_call(
                            graph_ctx.procedure_registry(),
                            graph_ctx.storage(),
                            &procedure_name,
                            &judged,
                            &evaluated_args,
                        )
                        .map_err(|e| {
                            crate::typed_error::df_error_with(
                                format!("Procedure '{procedure_name}': {e}"),
                                e,
                            )
                        })?;
                        warn_of_unknown_names(&graph_ctx, &procedure_name, &evaluated_args);

                        // DF-4 streaming lift: an algorithm provider (procedure-
                        // table miss + algorithm-registry hit) is forwarded
                        // incrementally; every other procedure keeps the buffered
                        // single-batch path unchanged.
                        if let Some(reg) = graph_ctx.procedure_registry()
                            && reg.resolve_user_procedure(&procedure_name).is_none()
                            && let Some(entry) = reg.resolve_user_algorithm(&procedure_name)
                        {
                            let stream = execute_algorithm_provider_streaming(
                                &graph_ctx,
                                &procedure_name,
                                &entry,
                                &evaluated_args,
                                &yield_items,
                                &schema,
                            )?;
                            return Ok(ProcStep::Stream(stream));
                        }

                        execute_procedure(
                            &graph_ctx,
                            &procedure_name,
                            &evaluated_args,
                            &yield_items,
                            &target_properties,
                            &schema,
                            reservation,
                        )
                        .await
                        .map(ProcStep::Single)
                    };

                    self.state = ProcedureCallState::Executing(Box::pin(fut));
                }
                ProcedureCallState::Executing(mut fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(ProcStep::Single(batch))) => {
                        self.state = ProcedureCallState::Done;
                        return Poll::Ready(batch.map(Ok));
                    }
                    Poll::Ready(Ok(ProcStep::Stream(stream))) => {
                        self.state = ProcedureCallState::Draining(stream);
                    }
                    Poll::Ready(Err(e)) => {
                        self.state = ProcedureCallState::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Pending => {
                        self.state = ProcedureCallState::Executing(fut);
                        return Poll::Pending;
                    }
                },
                ProcedureCallState::Draining(mut stream) => match stream.as_mut().poll_next(cx) {
                    Poll::Ready(Some(Ok(batch))) => {
                        self.state = ProcedureCallState::Draining(stream);
                        return Poll::Ready(Some(Ok(batch)));
                    }
                    Poll::Ready(Some(Err(e))) => {
                        self.state = ProcedureCallState::Done;
                        return Poll::Ready(Some(Err(e)));
                    }
                    Poll::Ready(None) => {
                        self.state = ProcedureCallState::Done;
                        return Poll::Ready(None);
                    }
                    Poll::Pending => {
                        self.state = ProcedureCallState::Draining(stream);
                        return Poll::Pending;
                    }
                },
                ProcedureCallState::Done => {
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl RecordBatchStream for ProcedureCallStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

// ---------------------------------------------------------------------------
// Procedure execution dispatch
// ---------------------------------------------------------------------------

/// Execute a procedure and build a RecordBatch result.
///
/// **M4 dispatch order:**
/// 1. **Plugin path first** — consult the framework `PluginRegistry`
///    (via `ProcedureRegistry::resolve_user_procedure`). Procedures
///    registered through `BuiltinPlugin` / `ApocCorePlugin` / user
///    plugins are reachable here.
/// 2. **Legacy hardcoded dispatch** — for procedures not yet ported to
///    the plugin framework (`uni.schema.*`, `uni.vector.query`,
///    `uni.fts.query`, `uni.search`, `uni.algo.*`).
/// 3. **Legacy registered fallback** — the TCK's mock procedure
///    registry, kept until every test moves to the plugin path.
///
/// As procedures port to the plugin framework, the hardcoded dispatch
/// arms are deleted one namespace at a time. The legacy fallback
/// retires when the TCK migrates.
async fn execute_procedure(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
    reservation: MemoryReservation,
) -> DFResult<Option<RecordBatch>> {
    // Plugin path — every built-in (`uni.schema.*`, `uni.algo.*`,
    // `uni.vector.query`, `uni.fts.query`, `uni.search`, APOC, …) is
    // registered through `PluginRegistry`. The only fallthrough is the
    // legacy TCK mock-procedure registry, kept until every test moves
    // to the plugin path.
    if let Some(registry) = graph_ctx.procedure_registry()
        && let Some(entry) = registry.resolve_user_procedure(procedure_name)
    {
        return execute_plugin_procedure(
            graph_ctx,
            procedure_name,
            &entry,
            args,
            yield_items,
            target_properties,
            schema,
            reservation,
        )
        .await;
    }

    // Algorithm-provider fallthrough (procedure-miss only). Catches
    // `uni.algo.*`-namespaced providers registered purely via
    // `PluginRegistrar::algorithm` (the built-in `uni.algo.*` set is
    // registered as procedures and resolves above). Third-party
    // providers under their own namespace are DF-ineligible and land on
    // the simple-executor path instead.
    if let Some(registry) = graph_ctx.procedure_registry()
        && let Some(entry) = registry.resolve_user_algorithm(procedure_name)
    {
        return execute_algorithm_provider(
            graph_ctx,
            procedure_name,
            &entry,
            args,
            yield_items,
            schema,
            reservation,
        )
        .await;
    }

    // The TCK mock-procedure path builds its batch from the registry's own
    // static rows rather than draining a plugin stream, so there is nothing here
    // for the reservation to cover; it is released instead of threaded.
    drop(reservation);
    execute_registered_procedure(graph_ctx, procedure_name, args, yield_items, schema).await
}

/// Execute a graph algorithm registered as an [`AlgorithmProvider`].
///
/// Serializes `args` into the provider's positional JSON `config_json`
/// contract, builds a host bridge over `graph_ctx`'s storage and L0
/// snapshot (so the algorithm observes read-your-writes state), runs the
/// provider, and finalizes the stream through
/// [`finalize_procedure_stream`].
///
/// # Errors
///
/// Returns a `DataFusionError` if the provider cannot start (e.g. the
/// owning plugin lacks `HostQuery`) or its output stream fails.
async fn execute_algorithm_provider(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    entry: &uni_plugin::registry::AlgorithmEntry,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    schema: &SchemaRef,
    reservation: MemoryReservation,
) -> DFResult<Option<RecordBatch>> {
    let stream = run_algorithm_provider_raw(graph_ctx, procedure_name, entry, args)?;
    finalize_procedure_stream(stream, procedure_name, yield_items, schema, reservation).await
}

/// Runs an [`AlgorithmProvider`] and returns its **raw** `RecordBatch` stream.
///
/// Shared by the buffered path ([`execute_algorithm_provider`]) and the
/// streaming path ([`execute_algorithm_provider_streaming`], proposal §6 DF-4):
/// builds the positional `config_json`, snapshots L0 for read-your-writes
/// visibility, and starts the provider. Neither finalization nor projection is
/// applied here.
fn run_algorithm_provider_raw(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    entry: &uni_plugin::registry::AlgorithmEntry,
    args: &[Value],
) -> DFResult<SendableRecordBatchStream> {
    // Positional JSON array — the provider `config_json` contract.
    let json_args: Vec<serde_json::Value> = args
        .iter()
        .map(|v| serde_json::Value::from(v.clone()))
        .collect();
    let config_json = serde_json::Value::Array(json_args).to_string();

    // L0 snapshot for read-your-writes visibility, mirroring the
    // `uni.algo.*` procedure adapter's host L0 construction.
    let l0_mgr = graph_ctx.l0_context().read_view();

    // Guest Cypher/Named projections (issue #151 P3) resolve through a query
    // host snapshot of this execution context.
    let resolver = Some(crate::procedures_plugin::algo::guest_graph_resolver(
        crate::query::executor::procedure_host::QueryProcedureHost::from_graph_ctx(graph_ctx),
    ));
    crate::procedures_plugin::algo::run_algorithm_provider(
        entry,
        Arc::clone(graph_ctx.storage()),
        l0_mgr,
        Arc::clone(graph_ctx.property_manager()),
        &config_json,
        resolver,
    )
    .map_err(|e| crate::typed_error::df_error_with(format!("Algorithm '{procedure_name}': {e}"), e))
}

/// Streams an [`AlgorithmProvider`]'s batches **incrementally** (proposal §6,
/// DF-4), applying the per-batch `YIELD` projection without buffering the whole
/// result into one `RecordBatch`.
///
/// The peak buffered batches stay bounded (« the total the provider emits),
/// replacing the `concat_batches`-to-one materialization on the algorithm-
/// provider path. Provider `Err` items are forwarded verbatim so their tagged
/// `GraphComputeIncomplete` messages survive (the row/DF paths stay correctness
/// twins, DF-2). This is the lift the Mode B-vec iteration driver builds on.
fn execute_algorithm_provider_streaming(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    entry: &uni_plugin::registry::AlgorithmEntry,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    schema: &SchemaRef,
) -> DFResult<SendableRecordBatchStream> {
    use futures::StreamExt;

    let raw = run_algorithm_provider_raw(graph_ctx, procedure_name, entry, args)?;
    let yield_items = yield_items.to_vec();
    let procedure_name = procedure_name.to_string();
    let planned = schema.clone();
    let projected = raw.map(move |item| {
        item.and_then(|batch| project_procedure_batch(batch, &yield_items, &procedure_name))
            .and_then(|batch| widen_unsigned_yields(batch, &planned))
    });
    Ok(Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema.clone(), projected),
    ))
}

/// Execute a procedure via the plugin framework.
///
/// Drives the plugin's `invoke()` stream to completion and concatenates
/// the result into a single RecordBatch. Most procedures return a
/// single batch; multi-batch streams are concatenated. The schema of the
/// returned batch is whatever the plugin declared in its
/// [`uni_plugin::traits::procedure::ProcedureSignature::yields`]; the
/// caller-supplied `schema` is informational here since the plugin's
/// output schema is authoritative.
#[expect(
    clippy::too_many_arguments,
    reason = "threading the reservation for #261"
)]
async fn execute_plugin_procedure(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    entry: &uni_plugin::registry::ProcedureEntry,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    target_properties: &HashMap<String, Vec<String>>,
    schema: &SchemaRef,
    reservation: MemoryReservation,
) -> DFResult<Option<RecordBatch>> {
    let columnar_args = procedure_args_to_columnar(&entry.signature, args, procedure_name)?;

    let mut host =
        crate::query::executor::procedure_host::QueryProcedureHost::from_graph_ctx_with_request(
            graph_ctx,
            target_properties.clone(),
            yield_items.to_vec(),
            Some(schema.clone()),
        );
    // FU-1 / M11 #6: attach the outer transaction's writer handle so
    // declared `WRITE`-mode procedures (synthesized by
    // `CypherProcedureSynthesizer`) can mutate via the write-enabled
    // inner-query host.
    if let Some(writer) = graph_ctx.writer() {
        host = host.with_writer(std::sync::Arc::clone(writer));
    }
    // FU-1: propagate the in-flight principal from the
    // `CURRENT_PRINCIPAL` task-local so capability gates can see the
    // authenticated user. Set by `Session` / `Transaction` execute
    // boundaries; `None` outside a scoped scope (low-level tests).
    // The host + principal -> ProcedureContext construction is
    // consolidated in `uni_plugin::host::build_procedure_context`.
    let principal = crate::current_principal();
    let ctx = caller_procedure_context(
        uni_plugin::host::build_procedure_context(&host, principal.as_deref()),
        graph_ctx.deadline_for_host(),
    );
    let stream = entry.procedure.invoke(ctx, &columnar_args).map_err(|e| {
        crate::typed_error::df_error_with(format!("Procedure '{procedure_name}': {e}"), e)
    })?;
    let stream = convert_procedure_stream(stream, &entry.signature, procedure_name);

    finalize_procedure_stream(stream, procedure_name, yield_items, schema, reservation).await
}

/// Completes a procedure's context with the rest of the caller's session
/// context: its session-scoped plugin registry and the time left before
/// `deadline`.
///
/// A procedure that runs Cypher on the caller's behalf (`uni.periodic.*`)
/// passes these on with the principal, so those statements resolve the
/// caller's plugins and finish within the caller's deadline.
pub(crate) fn caller_procedure_context(
    mut ctx: uni_plugin::traits::procedure::ProcedureContext<'_>,
    deadline: Option<std::time::Instant>,
) -> uni_plugin::traits::procedure::ProcedureContext<'_> {
    if let Some(registry) = crate::PluginContext::current().session {
        ctx = ctx.with_session_registry(registry);
    }
    if let Some(deadline) = deadline {
        ctx = ctx.with_deadline(deadline.saturating_duration_since(std::time::Instant::now()));
    }
    ctx
}

/// Convert every column of a plugin procedure's output `batch` named by one
/// of its declared yields to the yield's declared type, under the
/// plugin-boundary contract ([`uni_plugin::convert`]).
///
/// A narrower integer is widened, an integral float converted to a declared
/// integer; a value the declared type cannot represent exactly (a fractional
/// float under a declared `Int64`) or of a type that never converts is a
/// `TypeError` naming the procedure and the output, never truncated or turned
/// into NULL. Columns the signature does not declare (a search procedure's
/// expanded entity columns) and yields declared `LargeBinary` (a dynamic
/// value) pass through.
///
/// # Errors
///
/// The conversion error of the first output that does not convert.
pub(crate) fn convert_procedure_batch(
    batch: RecordBatch,
    signature: &uni_plugin::traits::procedure::ProcedureSignature,
    procedure_name: &str,
) -> DFResult<RecordBatch> {
    use uni_plugin::convert::{Callee, CalleeKind, convert_output_array};

    let callee = Callee::new(CalleeKind::Procedure, procedure_name);
    let schema = batch.schema();
    let mut changed = false;
    let mut fields: Vec<Field> = Vec::with_capacity(schema.fields().len());
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        let declared = signature
            .yields
            .iter()
            .find(|y| y.name() == field.name())
            .map(|y| y.data_type())
            .filter(|t| *t != field.data_type() && **t != DataType::LargeBinary);
        match declared {
            Some(target) => {
                let converted = convert_output_array(column, target, field.name(), &callee)?;
                fields.push(field.as_ref().clone().with_data_type(target.clone()));
                columns.push(converted);
                changed = true;
            }
            None => {
                fields.push(field.as_ref().clone());
                columns.push(Arc::clone(column));
            }
        }
    }
    if !changed {
        return Ok(batch);
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
    )
    .map_err(arrow_err)
}

/// [`convert_procedure_batch`] over every batch of a plugin procedure's
/// result stream.
pub(crate) fn convert_procedure_stream(
    stream: SendableRecordBatchStream,
    signature: &uni_plugin::traits::procedure::ProcedureSignature,
    procedure_name: &str,
) -> SendableRecordBatchStream {
    use futures::StreamExt;

    let signature = signature.clone();
    let procedure_name = procedure_name.to_owned();
    let input_schema = stream.schema();
    // The stream's schema with every declared yield at its declared type.
    let fields: Vec<Field> = input_schema
        .fields()
        .iter()
        .map(|f| {
            match signature
                .yields
                .iter()
                .find(|y| y.name() == f.name())
                .map(|y| y.data_type())
                .filter(|t| **t != DataType::LargeBinary)
            {
                Some(t) => f.as_ref().clone().with_data_type(t.clone()),
                None => f.as_ref().clone(),
            }
        })
        .collect();
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        input_schema.metadata().clone(),
    ));
    let converted = stream.map(move |item| {
        item.and_then(|batch| convert_procedure_batch(batch, &signature, &procedure_name))
    });
    Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, converted))
}

/// Drain a plugin's result stream into a single, yield-projected batch.
///
/// Concatenates every batch the stream yields, passes it through when it
/// already matches the planner-expected `schema` (or the requested
/// `yield_items` order), and otherwise reprojects onto the requested
/// columns. An empty stream yields an empty batch carrying `schema` so
/// downstream operators stay schema-coherent. Shared by the procedure and
/// algorithm-provider CALL branches, whose upstream stream construction
/// differs but whose output handling is identical.
///
/// # Errors
///
/// Returns a `DataFusionError` on a stream error, a concat failure, or a
/// `YIELD` column absent from the plugin's output schema.
async fn finalize_procedure_stream(
    mut stream: SendableRecordBatchStream,
    procedure_name: &str,
    yield_items: &[(String, Option<String>)],
    schema: &SchemaRef,
    // Taken by value and dropped here: everything it covers is either released
    // with the parts below or folded into the single batch this returns, which
    // belongs to the consumer from that point.
    mut reservation: MemoryReservation,
) -> DFResult<Option<RecordBatch>> {
    use futures::StreamExt;

    // Collect every batch the plugin yields. For most procedures the
    // stream produces a single batch; this works for multi-batch streams
    // by concatenating.
    let mut batches: Vec<RecordBatch> = Vec::new();
    let mut footprint = crate::query::df_graph::common::BatchFootprint::new();
    while let Some(item) = stream.next().await {
        let batch = item.map_err(|e| {
            crate::typed_error::df_error_with(
                format!("Procedure '{procedure_name}' stream error: {e}"),
                e,
            )
        })?;
        reservation.try_grow(footprint.add(&batch))?;
        batches.push(batch);
    }

    if batches.is_empty() {
        // Procedure yielded no rows — return an empty batch with the
        // expected schema so downstream operators stay schema-coherent.
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    // If the plugin yielded multiple batches, concatenate them under the
    // first batch's schema. For now, single-batch is the common case.
    let plugin_schema = batches[0].schema();
    let combined = if batches.len() == 1 {
        batches.pop().unwrap()
    } else {
        concat_accounted(
            &plugin_schema,
            std::mem::take(&mut batches),
            &mut reservation,
        )?
    };

    // Pass-through when the plugin already produced columns matching the
    // planner-expected schema (search procedures do this — they expand `node`
    // yields into `{alias}._vid` / `{alias}` etc.).
    if combined.schema().fields() == schema.fields() {
        return Ok(Some(combined));
    }

    let projected = project_procedure_batch(combined, yield_items, procedure_name)?;
    widen_unsigned_yields(projected, schema).map(Some)
}

/// Projects one procedure-output batch onto the requested `YIELD` columns,
/// each under the name the `YIELD` gives it.
///
/// A caller that reads columns by name finds an aliased one only under its
/// alias: `CALL uni.schema.labels() YIELD label AS l` after another clause read
/// NULL for every `l` while the column was still called `label`.
///
/// Deterministic per-batch (the provider's output schema is constant), so it is
/// reused by both the buffered [`finalize_procedure_stream`] and the streaming
/// path (proposal §6, DF-4): a passthrough when the batch already matches the
/// planner schema or the yields are the identity, otherwise a by-name column
/// reprojection. Factoring it out lets the streaming path apply the same
/// projection to each batch without buffering the whole result.
///
/// Each column takes its output name, the alias when there is one: a per-row
/// call (`Apply`) reads the batch by column name, so `YIELD type AS t` left
/// under the name `type` was NULL there.
fn project_procedure_batch(
    batch: RecordBatch,
    yield_items: &[(String, Option<String>)],
    procedure_name: &str,
) -> DFResult<RecordBatch> {
    // Identity passthrough: the yields already name the batch's columns in order.
    if yield_items.is_empty()
        || (yield_items.len() == batch.num_columns()
            && yield_items.iter().zip(batch.schema().fields().iter()).all(
                |((name, alias), field)| {
                    name == field.name() && alias.as_ref().is_none_or(|a| a == name)
                },
            ))
    {
        return Ok(batch);
    }

    let mut projected_cols: Vec<ArrayRef> = Vec::with_capacity(yield_items.len());
    let mut projected_fields: Vec<Field> = Vec::with_capacity(yield_items.len());
    for (name, alias) in yield_items {
        let idx = batch.schema().index_of(name).map_err(|_| {
            datafusion::error::DataFusionError::Execution(format!(
                "Procedure '{procedure_name}': YIELD column `{name}` not in plugin output schema"
            ))
        })?;
        projected_cols.push(batch.column(idx).clone());
        let field = batch.schema().field(idx).clone();
        projected_fields.push(match alias {
            Some(alias) => field.with_name(alias),
            None => field,
        });
    }
    let projected_schema = Arc::new(Schema::new(projected_fields));
    RecordBatch::try_new(projected_schema, projected_cols).map_err(arrow_err)
}

/// Convert evaluated procedure arguments to the scalars the procedure's
/// `invoke()` receives, under the plugin-boundary contract
/// ([`uni_plugin::convert`]).
///
/// An argument declared `Primitive(T)` arrives as a `T` scalar: an integer
/// where a float is declared is widened, an integral float where an integer is
/// declared is converted, and a value `T` cannot represent exactly (2.5 for an
/// integer, an integer past 2^53 for a float) or of a type that never converts
/// (a string, a list) is a `TypeError` naming the procedure and the argument.
/// An argument declared `CypherValue` (or `Vector`, or past the declared list)
/// travels as [`value_to_columnar`] encodes it. Both the vectorized and the
/// row engine call this, so a procedure sees the same scalars from either.
///
/// # Errors
///
/// The conversion error of the first argument that does not convert.
pub(crate) fn procedure_args_to_columnar(
    signature: &uni_plugin::traits::procedure::ProcedureSignature,
    args: &[Value],
    procedure_name: &str,
) -> DFResult<Vec<datafusion::logical_expr::ColumnarValue>> {
    use datafusion::logical_expr::ColumnarValue;
    use uni_plugin::convert::{Callee, CalleeKind, Slot, value_to_declared};
    use uni_plugin::traits::scalar::ArgType;

    let callee = Callee::new(CalleeKind::Procedure, procedure_name);
    args.iter()
        .enumerate()
        .map(|(i, v)| {
            // A trailing variadic argument declares every argument past it.
            let declared = signature.args.get(i).or_else(|| {
                signature
                    .args
                    .last()
                    .filter(|a| matches!(a.ty, ArgType::Variadic(_)))
            });
            let ty = declared.map(|a| match &a.ty {
                ArgType::Variadic(inner) => inner.as_ref(),
                other => other,
            });
            match (declared, ty) {
                (Some(a), Some(ArgType::Primitive(target))) => {
                    value_to_declared(v, target, &callee, Slot::NamedArg(i, a.name.as_str()))
                        .map(ColumnarValue::Scalar)
                }
                _ => value_to_columnar(v).map_err(|e| {
                    crate::typed_error::df_error_with(
                        format!("Procedure '{procedure_name}': argument conversion failed: {e}"),
                        e,
                    )
                }),
            }
        })
        .collect()
}

/// Convert a [`uni_common::Value`] into a DataFusion
/// [`datafusion::logical_expr::ColumnarValue`] scalar, suitable for
/// passing to a plugin procedure's `invoke()`.
pub(crate) fn value_to_columnar(
    v: &Value,
) -> Result<datafusion::logical_expr::ColumnarValue, String> {
    use datafusion::logical_expr::ColumnarValue;
    use datafusion::scalar::ScalarValue;

    let scalar = match v {
        Value::Null => ScalarValue::Null,
        Value::Bool(b) => ScalarValue::Boolean(Some(*b)),
        Value::Int(i) => ScalarValue::Int64(Some(*i)),
        Value::Float(f) => ScalarValue::Float64(Some(*f)),
        Value::String(s) => ScalarValue::Utf8(Some(s.clone())),
        Value::Bytes(b) => ScalarValue::Binary(Some(b.clone())),
        other => {
            // Encode complex Cypher values (List, Map, Vector, Node,
            // Edge, …) as LargeBinary JSON bytes so the plugin path can
            // forward them losslessly. Plugins that need to consume
            // these (e.g., the `uni.algo.*` adapter) deserialize back
            // to `serde_json::Value`. Scalars take the direct path
            // above so primitive-typed plugins stay zero-copy.
            let json = serde_json::to_vec(other)
                .map_err(|e| format!("plugin arg encoding failed for {other:?}: {e}"))?;
            ScalarValue::LargeBinary(Some(json))
        }
    };
    Ok(ColumnarValue::Scalar(scalar))
}

/// Build a typed Arrow column from an iterator of optional `Value`s.
///
/// Dispatches on `data_type` to build the appropriate Arrow array. For types
/// not explicitly handled (Utf8 fallback), values are stringified.
///
/// **M5g — Node/Edge logical types.** A `Value::Node` input encodes
/// into the planner's canonical Node-column tuple by way of the
/// procedure-call dispatcher's `expand_node_yield_fields` (plugins
/// drive that path directly — the dispatcher never funnels
/// `Value::Node` through this builder). Top-level `Struct(...)` outputs
/// (the canonical Edge struct) are emitted as `StructArray` rows by
/// decoding `Value::Edge` against the requested field set; foreign
/// struct shapes fall through to the Utf8 stringification.
pub(crate) fn build_typed_column<'a>(
    procedure: &str,
    output: &str,
    values: impl Iterator<Item = Option<&'a Value>>,
    num_rows: usize,
    data_type: &DataType,
) -> DFResult<ArrayRef> {
    match data_type {
        // A number or boolean crosses into its declared column under the
        // plugin-boundary contract (`uni_plugin::convert`): exactly, or a
        // `TypeError` naming the procedure and the output. A value of another
        // kind used to become NULL (a float under `Int64`, a negative integer
        // under `UInt64`, a string under `Float64`).
        DataType::UInt64 | DataType::Int64 | DataType::Float64 | DataType::Boolean => {
            let callee = uni_plugin::convert::Callee::new(
                uni_plugin::convert::CalleeKind::Procedure,
                procedure,
            );
            let typed_null = datafusion::scalar::ScalarValue::try_from(data_type)?;
            let scalars = values
                .map(|v| match v {
                    None | Some(Value::Null) => Ok(typed_null.clone()),
                    Some(v) => uni_plugin::convert::value_to_declared(
                        v,
                        data_type,
                        &callee,
                        uni_plugin::convert::Slot::Output(output),
                    ),
                })
                .collect::<DFResult<Vec<_>>>()?;
            if scalars.is_empty() {
                return Ok(arrow_array::new_empty_array(data_type));
            }
            debug_assert_eq!(scalars.len(), num_rows);
            datafusion::scalar::ScalarValue::iter_to_array(scalars)
        }
        DataType::Struct(fields) if is_edge_struct_shape(fields) => {
            Ok(build_edge_struct_column(values, num_rows, fields))
        }
        DataType::LargeBinary => {
            // A dynamic value: the CypherValue encoding every consumer decodes.
            let mut builder =
                arrow_array::builder::LargeBinaryBuilder::with_capacity(num_rows, num_rows * 16);
            for val in values {
                match val {
                    Some(Value::Null) | None => builder.append_null(),
                    Some(v) => builder.append_value(uni_common::cypher_value_codec::encode(v)),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
        _ => {
            // Utf8 fallback: stringify values
            let mut builder = StringBuilder::with_capacity(num_rows, num_rows * 32);
            for val in values {
                match val {
                    Some(Value::String(s)) => builder.append_value(s),
                    Some(v) => builder.append_value(format!("{v}")),
                    None => builder.append_null(),
                }
            }
            Ok(Arc::new(builder.finish()))
        }
    }
}

/// Returns `true` if `fields` matches the canonical edge-struct shape
/// declared by `df_graph::common::edge_struct_fields()` — i.e. the
/// `(_eid, _type_name, _src, _dst, properties)` tuple emitted by
/// `uni.create.vEdge`. Recognised by field-name set so older callers
/// that pass the fields in a different order still match.
fn is_edge_struct_shape(fields: &arrow_schema::Fields) -> bool {
    let names: std::collections::HashSet<&str> = fields.iter().map(|f| f.name().as_str()).collect();
    names.contains("_eid")
        && names.contains("_type_name")
        && names.contains("_src")
        && names.contains("_dst")
        && names.contains("properties")
}

/// Build a `StructArray` column matching the canonical edge struct
/// shape from an iterator of `Option<&Value>`. Each input `Value::Edge`
/// supplies one row; non-Edge or null inputs become null rows in every
/// child field.
fn build_edge_struct_column<'a>(
    values: impl Iterator<Item = Option<&'a Value>>,
    _num_rows: usize,
    fields: &arrow_schema::Fields,
) -> ArrayRef {
    use arrow_array::builder::{LargeBinaryBuilder, StringBuilder, UInt64Builder};
    use uni_common::Value as V;

    let mut eid_b = UInt64Builder::new();
    let mut type_b = StringBuilder::new();
    let mut src_b = UInt64Builder::new();
    let mut dst_b = UInt64Builder::new();
    let mut props_b = LargeBinaryBuilder::new();
    let mut validity: Vec<bool> = Vec::new();

    for val in values {
        match val {
            Some(V::Edge(e)) => {
                eid_b.append_value(e.eid.as_u64());
                type_b.append_value(&e.edge_type);
                src_b.append_value(e.src.as_u64());
                dst_b.append_value(e.dst.as_u64());
                let props_value = V::Map(e.properties.clone());
                let bytes = uni_common::cypher_value_codec::encode(&props_value);
                props_b.append_value(&bytes);
                validity.push(true);
            }
            _ => {
                eid_b.append_null();
                type_b.append_null();
                src_b.append_null();
                dst_b.append_null();
                props_b.append_null();
                validity.push(false);
            }
        }
    }

    let arrays: Vec<ArrayRef> = vec![
        Arc::new(eid_b.finish()),
        Arc::new(type_b.finish()),
        Arc::new(src_b.finish()),
        Arc::new(dst_b.finish()),
        Arc::new(props_b.finish()),
    ];
    // Reorder arrays to match the field order declared by the caller.
    // The canonical order is (_eid, _type_name, _src, _dst, properties);
    // any caller that declared a different field order needs the
    // corresponding column re-aligned.
    let canonical: [&str; 5] = ["_eid", "_type_name", "_src", "_dst", "properties"];
    let mut ordered: Vec<ArrayRef> = Vec::with_capacity(fields.len());
    for f in fields.iter() {
        let idx = canonical
            .iter()
            .position(|n| *n == f.name().as_str())
            .expect("is_edge_struct_shape vetted these field names");
        ordered.push(arrays[idx].clone());
    }
    let nulls = arrow::buffer::NullBuffer::from(validity);
    Arc::new(
        arrow_array::StructArray::try_new(fields.clone(), ordered, Some(nulls))
            .expect("StructArray construction with vetted shape"),
    )
}

/// Create an empty RecordBatch for the given schema.
///
/// When a schema has zero fields, `RecordBatch::new_empty()` panics because it
/// cannot determine the row count from an empty array. This helper handles that
/// edge case by using `RecordBatchOptions::with_row_count(0)`.
pub(crate) fn create_empty_batch(schema: SchemaRef) -> DFResult<RecordBatch> {
    if schema.fields().is_empty() {
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(0));
        RecordBatch::try_new_with_options(schema, vec![], &options).map_err(arrow_err)
    } else {
        Ok(RecordBatch::new_empty(schema))
    }
}

// ---------------------------------------------------------------------------
// External/registered procedures
// ---------------------------------------------------------------------------

/// Execute an externally registered procedure (e.g., TCK test procedures).
///
/// Looks up the procedure in the `ProcedureRegistry`, evaluates arguments,
/// filters data rows by matching input columns, and projects output columns.
async fn execute_registered_procedure(
    graph_ctx: &GraphExecutionContext,
    procedure_name: &str,
    args: &[Value],
    yield_items: &[(String, Option<String>)],
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    let registry = graph_ctx.procedure_registry().ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(format!(
            "Procedure '{}' not supported in DataFusion engine (no procedure registry)",
            procedure_name
        ))
    })?;

    let proc_def = registry.get(procedure_name).ok_or_else(|| {
        datafusion::error::DataFusionError::Execution(format!(
            "ProcedureNotFound: Unknown procedure '{}'",
            procedure_name
        ))
    })?;

    // Validate argument count
    if args.len() != proc_def.params.len() {
        return Err(datafusion::error::DataFusionError::Execution(format!(
            "InvalidNumberOfArguments: Procedure '{}' expects {} argument(s), got {}",
            proc_def.name,
            proc_def.params.len(),
            args.len()
        )));
    }

    // Validate argument types
    for (i, (arg_val, param)) in args.iter().zip(&proc_def.params).enumerate() {
        if !arg_val.is_null() && !check_proc_type_compatible(arg_val, &param.param_type) {
            return Err(datafusion::error::DataFusionError::Execution(format!(
                "InvalidArgumentType: Argument {} ('{}') of procedure '{}' has incompatible type",
                i, param.name, proc_def.name
            )));
        }
    }

    // Filter data rows: keep rows where input columns match the provided args
    let filtered: Vec<&HashMap<String, Value>> = proc_def
        .data
        .iter()
        .filter(|row| {
            for (param, arg_val) in proc_def.params.iter().zip(args) {
                if let Some(row_val) = row.get(&param.name)
                    && !proc_values_match(row_val, arg_val)
                {
                    return false;
                }
            }
            true
        })
        .collect();

    // If the procedure has no yield items (void procedure), return empty batch
    if yield_items.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    if filtered.is_empty() {
        return Ok(Some(create_empty_batch(schema.clone())?));
    }

    // Project output columns based on yield items
    // We need to map yield names back to output column names in the procedure definition
    let num_rows = filtered.len();
    let mut columns: Vec<ArrayRef> = Vec::new();

    for (idx, (name, _alias)) in yield_items.iter().enumerate() {
        let field = schema.field(idx);
        let values = filtered.iter().map(|row| row.get(name.as_str()));
        columns.push(build_typed_column(
            procedure_name,
            name,
            values,
            num_rows,
            field.data_type(),
        )?);
    }

    let batch = RecordBatch::try_new(schema.clone(), columns).map_err(arrow_err)?;
    Ok(Some(batch))
}

/// Checks whether a value is compatible with a procedure type (DF engine version).
fn check_proc_type_compatible(
    val: &Value,
    expected: &crate::query::executor::procedure::ProcedureValueType,
) -> bool {
    use crate::query::executor::procedure::ProcedureValueType;
    match expected {
        ProcedureValueType::Any => true,
        ProcedureValueType::String => val.is_string(),
        ProcedureValueType::Boolean => val.is_bool(),
        ProcedureValueType::Integer => val.is_i64(),
        ProcedureValueType::Float => val.is_f64() || val.is_i64(),
        ProcedureValueType::Number => val.is_number(),
    }
}

/// Checks whether two values match for input-column filtering (DF engine version).
fn proc_values_match(row_val: &Value, arg_val: &Value) -> bool {
    if arg_val.is_null() || row_val.is_null() {
        return arg_val.is_null() && row_val.is_null();
    }
    // Compare numbers by f64 to handle int/float cross-comparison
    if let (Some(a), Some(b)) = (row_val.as_f64(), arg_val.as_f64()) {
        return (a - b).abs() < f64::EPSILON;
    }
    row_val == arg_val
}

/// Convert a `serde_json::Value` to a `uni_common::Value` for column building.
pub(crate) fn json_to_value(jv: &serde_json::Value) -> Value {
    match jv {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(f) = n.as_f64() {
                Value::Float(f)
            } else {
                Value::Null
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        other => Value::String(other.to_string()),
    }
}

// ---------------------------------------------------------------------------
// Shared search argument helpers
// ---------------------------------------------------------------------------

/// Extract a required string argument from the argument list at a given position.
///
/// # Errors
///
/// [`positional_arg_error`] when the argument is missing or not a string.
pub(crate) fn require_string_arg(
    args: &[Value],
    index: usize,
    procedure: &str,
    name: &str,
) -> DFResult<String> {
    let arg = args.get(index);
    arg.and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| positional_arg_error(procedure, name, index, "a string", arg))
}

/// The refusal of a mistyped positional procedure argument.
///
/// It carries the `InvalidOption:` tag with the procedure as its context, so
/// the API reports `UniError::InvalidArgument { arg: procedure }` (Python:
/// `UniInvalidArgumentError`), as it does for a bad option-map key.
pub(crate) fn positional_arg_error(
    procedure: &str,
    name: &str,
    index: usize,
    expected: &str,
    got: Option<&Value>,
) -> datafusion::error::DataFusionError {
    let got = match got {
        None => "nothing (the argument is missing)".to_owned(),
        Some(Value::Int(i)) => format!("the integer {i}"),
        Some(Value::Float(f)) => format!("the float {f}"),
        Some(Value::String(s)) => format!("the string {s:?}"),
        Some(v) => v.type_name().to_owned(),
    };
    let err = uni_common::options::OptionError::new(
        procedure,
        Some(name),
        uni_common::options::OptionErrorKind::WrongType,
        format!(
            "argument '{name}' (position {}) must be {expected}, got {got}",
            index + 1
        ),
    );
    crate::typed_error::df_error(err)
}

/// Extract an optional filter string from the argument list.
/// Returns `None` if the argument is missing, null, or not a string.
pub(crate) fn extract_optional_filter(args: &[Value], index: usize) -> Option<String> {
    args.get(index).and_then(|v| {
        if v.is_null() {
            None
        } else {
            v.as_str().map(|s| s.to_string())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A built-in procedure's numeric and boolean output columns follow the
    /// plugin-boundary contract: a value of another kind is a typed error,
    /// not the NULL it used to become.
    #[test]
    fn built_in_output_columns_convert_or_refuse() {
        let ok = [Value::Float(3.0), Value::Null, Value::Int(4)];
        let col =
            build_typed_column("p", "n", ok.iter().map(Some), ok.len(), &DataType::Int64).unwrap();
        let col = col
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(col.iter().collect::<Vec<_>>(), vec![Some(3), None, Some(4)]);
        for (value, ty, code) in [
            (Value::Float(2.5), DataType::Int64, "InvalidReturnValue"),
            (Value::Int(-1), DataType::UInt64, "InvalidReturnValue"),
            (
                Value::String("x".into()),
                DataType::Float64,
                "InvalidReturnType",
            ),
            (Value::Int(1), DataType::Boolean, "InvalidReturnType"),
        ] {
            let err = build_typed_column("p", "n", std::iter::once(Some(&value)), 1, &ty)
                .expect_err("not representable")
                .to_string();
            assert!(
                err.contains(code) && err.contains("output `n`"),
                "{value:?}: {err}"
            );
        }
    }

    /// Procedure arguments convert to their declared types; a `CypherValue`
    /// argument travels as before.
    #[test]
    fn procedure_arguments_convert_to_declared_types() {
        use uni_plugin::traits::procedure::{NamedArgType, ProcedureMode, ProcedureSignature};
        use uni_plugin::traits::scalar::ArgType;
        let arg = |name: &str, ty: ArgType| NamedArgType {
            name: name.into(),
            names: uni_plugin::traits::procedure::ArgNames::Nothing,
            ty,
            default: None,
            doc: String::new(),
        };
        let sig = ProcedureSignature {
            args: vec![
                arg("x", ArgType::Primitive(DataType::Float64)),
                arg("any", ArgType::CypherValue),
            ],
            yields: vec![],
            reads: uni_plugin::traits::procedure::GraphReads::Nothing,
            mode: ProcedureMode::Read,
            side_effects: uni_plugin::SideEffects::ReadOnly,
            retry_contract: None,
            batch_input: None,
            docs: String::new(),
        };
        let out = procedure_args_to_columnar(
            &sig,
            &[Value::Int(2), Value::List(vec![Value::Int(1)])],
            "p",
        )
        .unwrap();
        assert!(matches!(
            &out[0],
            datafusion::logical_expr::ColumnarValue::Scalar(
                datafusion::scalar::ScalarValue::Float64(Some(f))
            ) if (*f - 2.0).abs() < f64::EPSILON
        ));
        assert!(matches!(
            &out[1],
            datafusion::logical_expr::ColumnarValue::Scalar(
                datafusion::scalar::ScalarValue::LargeBinary(Some(_))
            )
        ));
        let err = procedure_args_to_columnar(&sig, &[Value::Int((1 << 53) + 1)], "p")
            .expect_err("not exact as a float")
            .to_string();
        assert!(
            err.contains("InvalidArgumentValue") && err.contains("`x`"),
            "{err}"
        );
    }
}
