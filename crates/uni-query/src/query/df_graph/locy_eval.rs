// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! In-memory expression evaluation for Locy commands.
//!
//! Ported from `uni-locy/src/orchestrator/eval.rs`. Used by SLG, QUERY, EXPLAIN,
//! ASSUME, ABDUCE, and DERIVE in the native command dispatch path.

use std::borrow::Cow;
use std::collections::HashMap;

use arrow_array::RecordBatch;
use uni_common::semantics::{self, Comparison};
use uni_common::{Params, Value};
use uni_cypher::ast::{Expr, UnaryOp};
use uni_cypher::locy_ast::{LocyBinaryOp, LocyExpr};
use uni_locy::{FactRow, LocyError};
use uni_query_functions::row_eval::{self, RowEnv};
use uni_query_functions::similar_to::SimilarToError;

/// Evaluates a Locy expression over a row, without parameters.
///
/// A `$name` in it is [`uni_common::UniError::ParameterMissing`].
///
/// # Errors
///
/// [`LocyError`] when the expression fails to evaluate.
#[deprecated(
    since = "7.0.2",
    note = "it evaluates without the program's parameters; run the program through a session or \
            transaction. It is removed in 8.0.0"
)]
pub fn eval_locy_expr(
    expr: &LocyExpr,
    bindings: &FactRow,
    prev_values: Option<&FactRow>,
) -> Result<Value, LocyError> {
    let params = Params::new();
    eval_bound_locy(expr, &Bindings::with_params(bindings, &params), prev_values)
}

/// Evaluates a Locy expression, whose `prev.x` reads `prev_values`.
///
/// # Errors
///
/// [`LocyError`] when the expression fails to evaluate.
pub(super) fn eval_bound_locy(
    expr: &LocyExpr,
    bindings: &Bindings<'_>,
    prev_values: Option<&FactRow>,
) -> Result<Value, LocyError> {
    match expr {
        LocyExpr::PrevRef(field) => Ok(prev_values
            .and_then(|prev| prev.get(field).cloned())
            .unwrap_or(Value::Null)),
        LocyExpr::Cypher(cypher_expr) => eval_bound(cypher_expr, bindings).map(Cow::into_owned),
        LocyExpr::BinaryOp { left, op, right } => {
            let l = eval_bound_locy(left, bindings, prev_values)?;
            let r = eval_bound_locy(right, bindings, prev_values)?;
            eval_locy_binary_op(&l, op, &r)
        }
        LocyExpr::UnaryOp(op, inner) => {
            let v = eval_bound_locy(inner, bindings, prev_values)?;
            eval_unary_op(op, &v)
        }
    }
}

/// Evaluates a filter condition over a row, without parameters.
///
/// A `$name` in it is [`uni_common::UniError::ParameterMissing`].
///
/// # Errors
///
/// [`LocyError`] when the condition fails to evaluate or is not boolean.
#[deprecated(
    since = "7.0.2",
    note = "it evaluates without the program's parameters; run the program through a session or \
            transaction. It is removed in 8.0.0"
)]
pub fn eval_condition(expr: &Expr, bindings: &FactRow, context: &str) -> Result<bool, LocyError> {
    let params = Params::new();
    eval_bound_condition(expr, &Bindings::with_params(bindings, &params), context)
}

/// Evaluates a Locy filter condition (`WHERE` of `QUERY`, `DERIVE`, `ABDUCE`,
/// `EXPLAIN RULE`, or a rule body's target-dependent condition).
///
/// True keeps the row; false and NULL ("unknown") drop it, as in Cypher. An
/// evaluation error, or a value that is not a boolean, is an error. Every
/// caller used to map both to "drop the row", so a malformed or unsupported
/// condition silently returned fewer rows — for `DERIVE`, wrote fewer facts,
/// and for `ABDUCE`, reported a conclusion as no longer holding.
///
/// # Errors
///
/// [`LocyError`] when the condition fails to evaluate or is not boolean.
pub(super) fn eval_bound_condition(
    expr: &Expr,
    bindings: &Bindings<'_>,
    context: &str,
) -> Result<bool, LocyError> {
    match &*eval_bound(expr, bindings)? {
        Value::Bool(b) => Ok(*b),
        Value::Null => Ok(false),
        other => Err(LocyError::TypeError {
            message: format!("{context} must be a boolean, got {other:?}"),
        }),
    }
}

/// What the names in an expression mean: `x` a column of a row, `$x` a
/// parameter of the program.
///
/// The two are separate name spaces: `$x` never reads the column `x`, nor `x`
/// the parameter. Both are required, so no place can evaluate without the
/// parameters.
#[derive(Debug, Clone, Copy)]
pub(super) struct Bindings<'a> {
    /// Columns that hide those of `row`: a `RETURN`'s, for its `ORDER BY`.
    returned: Option<&'a FactRow>,
    row: &'a FactRow,
    params: &'a Params,
}

impl<'a> Bindings<'a> {
    /// The columns of `row` and `params`.
    pub(super) fn with_params(row: &'a FactRow, params: &'a Params) -> Self {
        Self {
            returned: None,
            row,
            params,
        }
    }

    /// The same with the columns of `returned` hiding those of the row.
    pub(super) fn returning(self, returned: &'a FactRow) -> Self {
        Self {
            returned: Some(returned),
            ..self
        }
    }

    /// The row's columns.
    pub(super) fn row(&self) -> &'a FactRow {
        self.row
    }

    fn column(&self, name: &str) -> Option<&'a Value> {
        self.returned
            .and_then(|row| row.get(name))
            .or_else(|| self.row.get(name))
    }

    /// The values of the columns; a parameter is no binding of the row.
    fn values(&self) -> impl Iterator<Item = &'a Value> + use<'a> {
        self.returned
            .into_iter()
            .flat_map(|row| row.values())
            .chain(self.row.values())
    }
}

/// Evaluates a Cypher expression over a row, without parameters.
///
/// A `$name` in it is [`uni_common::UniError::ParameterMissing`].
///
/// # Errors
///
/// [`LocyError`] when the expression fails to evaluate.
#[deprecated(
    since = "7.0.2",
    note = "it evaluates without the program's parameters; run the program through a session or \
            transaction. It is removed in 8.0.0"
)]
pub fn eval_expr(expr: &Expr, bindings: &FactRow) -> Result<Value, LocyError> {
    let params = Params::new();
    eval_bound(expr, &Bindings::with_params(bindings, &params)).map(Cow::into_owned)
}

/// Evaluates a Cypher expression, borrowing a value that exists.
///
/// # Errors
///
/// [`LocyError`] when the expression fails to evaluate.
pub(super) fn eval_bound<'a>(
    expr: &'a Expr,
    bindings: &'a Bindings<'a>,
) -> Result<Cow<'a, Value>, LocyError> {
    row_eval::eval(expr, bindings).map_err(evaluation_error)
}

/// [`eval_bound`], or `None` for an expression this evaluator cannot do.
///
/// That is one that calls a function it does not have, compares anything but
/// vectors with `similar_to` (which needs an index or a model), or needs more
/// than a row.
///
/// # Errors
///
/// [`LocyError`] when an expression it can do fails to evaluate.
pub(super) fn eval_bound_if_supported<'a>(
    expr: &'a Expr,
    bindings: &'a Bindings<'a>,
) -> Result<Option<Cow<'a, Value>>, LocyError> {
    match row_eval::eval(expr, bindings) {
        Ok(value) => Ok(Some(value)),
        // A syntax error here is an unknown function
        // (`df_expr::unknown_function`): the evaluation that derived the facts
        // refused every other one.
        Err(e)
            if e.is::<row_eval::Unsupported>()
                || e.is::<SimilarToError>()
                || matches!(e.downcast_ref(), Some(uni_common::UniError::Parse { .. })) =>
        {
            Ok(None)
        }
        Err(e) => Err(evaluation_error(e)),
    }
}

fn evaluation_error(e: anyhow::Error) -> LocyError {
    // A plugin predicate's error is one already.
    e.downcast::<LocyError>()
        .unwrap_or_else(|e| LocyError::evaluation(e.to_string(), e))
}

impl RowEnv for Bindings<'_> {
    /// A column the row lacks is null.
    fn variable(&self, name: &str) -> anyhow::Result<Cow<'_, Value>> {
        Ok(self
            .column(name)
            .map_or(Cow::Owned(Value::Null), Cow::Borrowed))
    }

    fn parameter(&self, name: &str) -> anyhow::Result<Cow<'_, Value>> {
        self.params
            .get(name)
            .map(Cow::Borrowed)
            .ok_or_else(|| row_eval::missing_parameter(name))
    }

    /// A `KEY` column holds the id of a node that was not read.
    fn has_bare_ids(&self) -> bool {
        true
    }

    /// `startNode`, `endNode` and the predicates plugins register for rules,
    /// which every place that evaluates a rule in memory answers here.
    fn own_function(&self, name: &str, args: &[&Value]) -> Option<anyhow::Result<Value>> {
        let answer = if name.eq_ignore_ascii_case("startNode") {
            endpoint_node(true, args, self)
        } else if name.eq_ignore_ascii_case("endNode") {
            endpoint_node(false, args, self)
        } else {
            try_dispatch_locy_predicate(name, args)?
        };
        Some(answer.map_err(anyhow::Error::new))
    }

    /// Plugin scalars, of the registries in scope, the session's first.
    fn other_function(&self, name: &str, args: &[&Value]) -> Option<anyhow::Result<Value>> {
        crate::query::df_udfs_plugin::find_plugin_scalar(None, name)
            .map(|entry| crate::query::df_udfs_plugin::invoke_plugin_scalar_row(&entry, name, args))
    }
}

/// Evaluates `NOT` or unary `-` with Cypher's NULL and overflow rules.
///
/// `-i64::MIN` is an overflow error, and a duration negates component-wise.
fn eval_unary_op(op: &UnaryOp, v: &Value) -> Result<Value, LocyError> {
    uni_query_functions::expr_eval::eval_unary_op(op, v).map_err(|e| LocyError::EvaluationError {
        message: e.to_string(),
    })
}

/// Evaluates an operator of `ALONG` as the Cypher evaluator does.
fn eval_locy_binary_op(left: &Value, op: &LocyBinaryOp, right: &Value) -> Result<Value, LocyError> {
    let op = crate::query::locy_planner::locy_op_to_cypher_op(op);
    crate::query::expr_eval::eval_binary_op(left, &op, right)
        .map_err(|e| LocyError::evaluation(e.to_string(), e))
}

/// `startNode(e)`, if `start`, or `endNode(e)`: the node as the row binds it,
/// or one carrying only its identity when the row binds no such node, as the
/// Cypher executor answers.
///
/// # Errors
///
/// For an argument that is neither a relationship nor null.
fn endpoint_node(
    start: bool,
    args: &[&Value],
    bindings: &Bindings<'_>,
) -> Result<Value, LocyError> {
    let relationship = args.first().copied().unwrap_or(&Value::Null);
    let vid = row_eval::node::endpoint(relationship, start)
        .map_err(|e| LocyError::evaluation(e.to_string(), e))?;
    let Some(vid) = vid else {
        return Ok(Value::Null);
    };
    Ok(bindings
        .values()
        .find(|v| v.entity_vid() == Some(vid) && v.entity_labels().is_some())
        .cloned()
        .unwrap_or_else(|| {
            Value::Node(uni_common::Node {
                vid,
                labels: Vec::new(),
                properties: HashMap::new(),
            })
        }))
}

/// Resolve `name` to a registered
/// [`LocyPredicate`](uni_plugin::traits::locy::LocyPredicate) and evaluate it
/// over the single-row `args`, or return `None` when no predicate is
/// registered.
///
/// Resolution uses the same convention-agnostic `candidate_splits` lookup as
/// Locy aggregates and scalars, against the session-local plugin registry and
/// then the instance one (both task-locals, set by
/// [`crate::PluginContext::scope`]). This is what makes the otherwise-dead
/// `LocyPredicate` trait reachable from Locy.
fn try_dispatch_locy_predicate(name: &str, args: &[&Value]) -> Option<Result<Value, LocyError>> {
    let entry = crate::resolve_plugin_in_scope(None, |registry| {
        uni_plugin::QName::candidate_splits(name).find_map(|cand| registry.locy_predicate(&cand))
    })?;
    Some(invoke_locy_predicate(&entry, name, args))
}

/// Bridge Locy `Value` args into a one-row Arrow batch, invoke the predicate,
/// and read the single result cell back as a `Value` (bool, or float for a
/// fuzzy predicate participating in PROB chains).
fn invoke_locy_predicate(
    entry: &uni_plugin::registry::LocyPredicateEntry,
    name: &str,
    args: &[&Value],
) -> Result<Value, LocyError> {
    use arrow_array::Array;

    let columnar: Vec<datafusion::logical_expr::ColumnarValue> = args
        .iter()
        .map(|arg| value_to_single_row_columnar(arg))
        .collect();
    // Arguments cross the plugin boundary under `uni_plugin::call` and
    // `uni_plugin::convert`, as on the columnar path (`PluginPredicateUdf`).
    let callee = uni_plugin::convert::Callee::new(uni_plugin::convert::CalleeKind::Predicate, name);
    uni_plugin::call::check_type_count(&callee, &entry.signature.args, args.len())
        .map_err(|e| LocyError::evaluation(e.to_string(), e))?;
    let columnar = uni_plugin::convert::convert_args(columnar, &entry.signature.args, 1, &callee)
        .map_err(|e| LocyError::evaluation(e.to_string(), e))?;

    let err = |e: uni_plugin::FnError| {
        let message = format!("{name}: {e}");
        LocyError::evaluation(
            message,
            Box::new(e) as Box<dyn std::error::Error + Send + Sync>,
        )
    };

    // Fuzzy predicates return a per-row score; plain filters a boolean.
    if entry.signature.supports_fuzzy
        && let Some(res) = entry.predicate.evaluate_fuzzy(&columnar, 1)
    {
        let arr = res.map_err(err)?;
        return Ok(if arr.is_null(0) {
            Value::Null
        } else {
            Value::Float(arr.value(0))
        });
    }

    let arr = entry.predicate.evaluate(&columnar, 1).map_err(err)?;
    Ok(if arr.is_null(0) {
        Value::Null
    } else {
        Value::Bool(arr.value(0))
    })
}

/// Encode one Locy `Value` as a length-1 Arrow column for predicate input.
///
/// Scalars map to their natural Arrow type; a plain `Null` becomes a null
/// `Int64` cell, and any composite value is carried as a CypherValue-encoded
/// `LargeBinary` cell (which a predicate can decode).
fn value_to_single_row_columnar(v: &Value) -> datafusion::logical_expr::ColumnarValue {
    use arrow_array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, LargeBinaryArray, StringArray,
    };
    use std::sync::Arc;

    let arr: ArrayRef = match v {
        Value::Bool(b) => Arc::new(BooleanArray::from(vec![*b])),
        Value::Int(i) => Arc::new(Int64Array::from(vec![*i])),
        Value::Float(f) => Arc::new(Float64Array::from(vec![*f])),
        Value::String(s) => Arc::new(StringArray::from(vec![s.as_str()])),
        Value::Null => Arc::new(Int64Array::from(vec![None::<i64>])),
        other => {
            let bytes = uni_common::cypher_value_codec::encode(other);
            Arc::new(LargeBinaryArray::from(vec![Some(bytes.as_slice())]))
        }
    };
    datafusion::logical_expr::ColumnarValue::Array(arr)
}

/// Order two values as Cypher's `ORDER BY` does.
///
/// A `QUERY`'s `ORDER BY`, its `min` / `max` and a FOLD's `MIN` / `MAX` answer
/// as Cypher's do: numbers by exact value, NULL last, and values of different
/// types by type.
pub fn value_cmp(a: &Value, b: &Value) -> std::cmp::Ordering {
    match semantics::compare(a, b) {
        Comparison::Less => std::cmp::Ordering::Less,
        Comparison::Equal => std::cmp::Ordering::Equal,
        Comparison::Greater => std::cmp::Ordering::Greater,
        // `<` has no answer for these; `ORDER BY` always does.
        Comparison::Unordered | Comparison::Unknown => {
            semantics::order_key(a).cmp(&semantics::order_key(b))
        }
    }
}

/// Whether `a < b` holds.
///
/// Values of two types, and values with no order, are never less.
pub fn value_less_than(a: &Value, b: &Value) -> bool {
    semantics::compare(a, b).test(std::cmp::Ordering::is_lt) == Some(true)
}

/// Convert a slice of Arrow RecordBatches into a vector of Locy rows (HashMap<String, Value>).
///
/// Handles DateTime and Time struct types via `uni_common` schema helpers so that
/// temporal values round-trip correctly through the Arrow → Value conversion.
///
/// Node/edge struct columns (`_vid`/`_labels`/`_all_props`) are normalized to
/// `Value::Node` / `Value::Edge` and dotted helper columns (e.g. `a._vid`) are
/// stripped, matching the behaviour of `Executor::record_batches_to_rows`.
///
/// # Errors
///
/// A cell that does not decode, naming its column. It used to become NULL, a
/// value a rule can test and a fact can hold.
pub fn record_batches_to_locy_rows(batches: &[RecordBatch]) -> Result<Vec<FactRow>, LocyError> {
    let mut rows = Vec::new();
    for batch in batches {
        let schema = batch.schema();
        for row_idx in 0..batch.num_rows() {
            let mut row = HashMap::new();
            for (col_idx, field) in schema.fields().iter().enumerate() {
                // A model invocation's property-feature columns
                // (`__feat_*`) are body columns, dropped with the other
                // transient ones before a row becomes a fact
                // (`strip_transient_columns`). Skipping them here hid that
                // the facts kept them: a rule reading the relation through
                // `IS` then scanned one column more than it declares
                // (issue #314).
                debug_assert!(
                    !field.name().starts_with(uni_locy::FEATURE_COL_PREFIX),
                    "feature column `{}` reached a fact row",
                    field.name()
                );
                let column = batch.column(col_idx);
                // Recover the Uni DataType so LargeBinary / struct columns decode
                // correctly. `Bytes`, `CypherValue` and `Duration` all map to Arrow
                // `LargeBinary` and are indistinguishable here, so raw `Bytes`
                // columns are tagged with `uni_raw_bytes` at scan time
                // (`scan.rs::property_field`). Without the hint a raw `Bytes` value
                // is run through the CypherValue codec and decodes to `Null`.
                //
                // This mirrors the Cypher read path (`executor/read.rs`), which has
                // had the check since issue #93; the Locy copy never did, so a
                // typed `Bytes` property came back `Null` from `derived` while the
                // same property read through Cypher was intact.
                let data_type = if field
                    .metadata()
                    .get("uni_raw_bytes")
                    .is_some_and(|v| v == "true")
                {
                    Some(&uni_common::DataType::Bytes)
                } else if uni_common::core::schema::is_datetime_struct(field.data_type()) {
                    Some(&uni_common::DataType::DateTime)
                } else if uni_common::core::schema::is_time_struct(field.data_type()) {
                    Some(&uni_common::DataType::Time)
                } else {
                    None
                };
                let value = uni_store::storage::arrow_convert::arrow_to_value(
                    column.as_ref(),
                    row_idx,
                    data_type,
                )
                .map_err(|e| {
                    LocyError::evaluation(
                        format!("fact column `{}` failed to decode: {e}", field.name()),
                        e,
                    )
                })?;
                row.insert(field.name().clone(), value);
            }
            normalize_graph_row(&mut row);
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Post-process a raw Arrow-converted row so that graph entities are represented
/// as `Value::Node` / `Value::Edge` and dotted helper columns are removed.
///
/// RecordBatches from graph scans emit both a bare struct column (e.g. `a`) and
/// exploded helper columns (`a._vid`, `a._labels`, `a._all_props`). The bare
/// column is `Value::Map({_vid, _labels, _all_props})` after `arrow_to_value`.
/// This function detects these maps and converts them to proper `Value::Node` or
/// `Value::Edge`, then strips the helpers.
pub(crate) fn normalize_graph_row(row: &mut FactRow) {
    // The graph-entity variables: `Value::Map`s whose key has an identity
    // column beside it.
    let entity_vars: Vec<String> = row
        .keys()
        .filter(|k| {
            // Beside its helper columns, which only the engine writes: a
            // user's map with an `_vid` key has none and stays a map.
            matches!(row.get(*k), Some(Value::Map(_)))
                && ["_vid", "_eid"]
                    .iter()
                    .any(|id| row.contains_key(&format!("{k}.{id}")))
        })
        .cloned()
        .collect();

    for var in &entity_vars {
        // Merge any dotted helper columns into the bare map (they should already
        // be present from the struct, but merge to be safe).
        let prefix = format!("{}.", var);
        let helper_keys: Vec<String> = row
            .keys()
            .filter(|k| k.starts_with(&prefix))
            .cloned()
            .collect();
        for key in &helper_keys {
            let prop_name = &key[prefix.len()..];
            if let Some(val) = row.get(key).cloned()
                && let Some(Value::Map(m)) = row.get_mut(var)
            {
                m.entry(prop_name.to_string()).or_insert(val);
            }
        }
        // Remove dotted helpers
        for key in helper_keys {
            row.remove(&key);
        }

        // Convert map → Value::Node or Value::Edge
        if let Some(Value::Map(map)) = row.remove(var) {
            row.insert(var.clone(), map_to_graph_entity(map));
        }
    }
}

/// Convert a map with internal graph fields to `Value::Node` or `Value::Edge`.
fn map_to_graph_entity(map: HashMap<String, Value>) -> Value {
    use uni_common::core::id::Vid;
    use uni_common::value::{Edge, Node};

    // Edge. Requiring `Value::Int` under `_eid` specifically meant an `_id`
    // spelling or the string form `"Eid(7)"` fell back out as an unconverted
    // map, and the `as u64` cast turned a negative id into `u64::MAX` (#234).
    // The accessor knows this decoder's `_src_vid`/`_dst_vid` endpoint
    // spelling, so an edge here is never mistaken for a vertex.
    if let Some(uni_common::value::EntityRef::Edge(eid)) =
        uni_common::value::entity_ref_from_map(&map)
    {
        let edge_type = Value::Map(map.clone())
            .edge_type_ref()
            .and_then(|t| t.name().map(str::to_string))
            .unwrap_or_default();
        let src = match map.get("_src_vid") {
            Some(Value::Int(i)) => Vid::new(*i as u64),
            _ => Vid::new(0),
        };
        let dst = match map.get("_dst_vid") {
            Some(Value::Int(i)) => Vid::new(*i as u64),
            _ => Vid::new(0),
        };
        let properties = extract_properties_from_map(&map);
        return Value::Edge(Edge {
            eid,
            edge_type,
            src,
            dst,
            properties,
        });
    }

    // Node: carries a vertex id. Requiring `Value::Int` meant an `_id`/`vid`
    // spelling, or the string form `"Vid(7)"`, fell straight back out as an
    // unconverted map — so any downstream `Value::Node` match silently saw
    // nothing. The `Int` cast also turned a negative id into `u64::MAX`
    // rather than rejecting it (#234). The edge branch above has already
    // returned, so a vertex answer here is the only one that applies.
    if let Some(uni_common::value::EntityRef::Vertex(vid)) =
        uni_common::value::entity_ref_from_map(&map)
    {
        let labels = match map.get("_labels") {
            Some(Value::List(list)) => list
                .iter()
                .filter_map(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect(),
            _ => Vec::new(),
        };
        let properties = extract_properties_from_map(&map);
        return Value::Node(Node {
            vid,
            labels,
            properties,
        });
    }

    Value::Map(map)
}

/// Extract user-visible properties from a raw graph-entity map.
///
/// The container is found structurally, by
/// [`uni_common::value::entity_property_container`]: `_all_props` (decoded
/// from the CypherValue codec by `arrow_to_value`), whose entries are joined
/// by the inline schema-defined property columns beside it, or a serialised
/// entity's `properties` map. No user name is excluded beyond the reserved
/// ones — an inline property called `properties` used to be dropped.
fn extract_properties_from_map(map: &HashMap<String, Value>) -> HashMap<String, Value> {
    let container = uni_common::value::entity_property_container(map);
    let mut properties: HashMap<String, Value> = container
        .into_iter()
        .flatten()
        .filter(|(k, _)| is_user_visible_property(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();

    // Inline non-internal keys (schema-defined property columns), unless the
    // map is a serialised entity whose other keys are its own fields.
    let serialised = container.is_some() && !map.contains_key("_all_props");
    if !serialised {
        for (k, v) in map {
            if is_user_visible_property(k) {
                properties.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
    }

    properties
}

/// Whether a storage column name is a real, user-visible node/edge property.
///
/// `overflow_json` is a materialized storage column holding non-schema
/// properties, not a property itself; it surfaced in user-visible properties
/// on the SLG `QUERY` path while the fixpoint path filtered it — the two
/// surfaces disagreeing about the same node. A leading `_` alone does not make
/// a name internal: a user property `_foo` is visible like any other.
///
/// The one reserved-name rule every read path shares
/// (`uni_common::core::schema::is_reserved_property_name`).
fn is_user_visible_property(name: &str) -> bool {
    !uni_common::core::schema::is_reserved_property_name(name)
}

#[cfg(test)]
mod predicate_dispatch_tests {
    use super::*;
    use arrow_array::{Array, BooleanArray, Float64Array};
    use datafusion::logical_expr::{ColumnarValue, Volatility};
    use std::sync::Arc;
    use uni_plugin::FnError;
    use uni_plugin::traits::locy::{LocyPredicate, PredSignature};
    use uni_plugin::traits::scalar::ArgType;

    /// Test predicate: `is_positive(f64) -> bool`.
    #[derive(Debug)]
    struct IsPositive {
        sig: PredSignature,
    }

    impl IsPositive {
        fn new() -> Self {
            Self {
                sig: PredSignature {
                    args: vec![ArgType::Primitive(arrow_schema::DataType::Float64)],
                    volatility: Volatility::Immutable,
                    supports_fuzzy: false,
                },
            }
        }
    }

    impl LocyPredicate for IsPositive {
        fn signature(&self) -> &PredSignature {
            &self.sig
        }
        fn evaluate(&self, args: &[ColumnarValue], rows: usize) -> Result<BooleanArray, FnError> {
            let ColumnarValue::Array(a) = &args[0] else {
                return Err(FnError::new(0, "expected array arg"));
            };
            let f = a
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| FnError::new(0, "expected Float64Array"))?;
            Ok((0..rows).map(|i| Some(f.value(i) > 0.0)).collect())
        }
    }

    fn entry() -> uni_plugin::registry::LocyPredicateEntry {
        uni_plugin::registry::LocyPredicateEntry {
            plugin: uni_plugin::PluginId::new("test"),
            signature: IsPositive::new().sig,
            predicate: Arc::new(IsPositive::new()),
        }
    }

    #[test]
    fn invoke_bridges_value_to_bool() {
        let e = entry();
        assert_eq!(
            invoke_locy_predicate(&e, "is_positive", &[&Value::Float(2.0)]).unwrap(),
            Value::Bool(true)
        );
        assert_eq!(
            invoke_locy_predicate(&e, "is_positive", &[&Value::Float(-1.0)]).unwrap(),
            Value::Bool(false)
        );
        // An integer converts to the declared `Float64` (the plugin-boundary
        // contract); it used to arrive as an `Int64Array` the predicate
        // rejected. A string never converts and is a typed error.
        assert_eq!(
            invoke_locy_predicate(&e, "is_positive", &[&Value::Int(5)]).unwrap(),
            Value::Bool(true)
        );
        let err = invoke_locy_predicate(&e, "is_positive", &[&Value::String("5".into())])
            .expect_err("a string is not a Float64");
        assert!(err.to_string().contains("InvalidArgumentType"), "{err}");
    }

    #[test]
    fn dispatch_returns_none_without_session_registry() {
        // Outside a session scope there is no registry, so dispatch declines and
        // the caller falls back to the scalar path.
        assert!(try_dispatch_locy_predicate("anything.at_all", &[&Value::Int(1)]).is_none());
    }
}

/// The `LocyExpr` operator path (`ALONG`, `prev.field`) answers as the Cypher
/// operators do; `locy::locy_operator_parity` covers the `Expr` path end to
/// end against Cypher.
#[cfg(test)]
mod operator_tests {
    use uni_cypher::ast::CypherLiteral;

    use super::*;

    fn lit(v: CypherLiteral) -> Box<LocyExpr> {
        Box::new(LocyExpr::Cypher(Expr::Literal(v)))
    }

    fn binary(left: Box<LocyExpr>, op: LocyBinaryOp, right: Box<LocyExpr>) -> LocyExpr {
        LocyExpr::BinaryOp { left, op, right }
    }

    fn eval(expr: &LocyExpr, prev: Option<&FactRow>) -> Result<Value, LocyError> {
        let (row, params) = (FactRow::new(), Params::new());
        eval_bound_locy(expr, &Bindings::with_params(&row, &params), prev)
    }

    #[test]
    fn along_add_concatenates_strings_onto_prev() {
        // ALONG p = prev.p + '>b'
        let expr = binary(
            Box::new(LocyExpr::PrevRef("p".to_string())),
            LocyBinaryOp::Add,
            lit(CypherLiteral::String(">b".to_string())),
        );
        let prev = FactRow::from([("p".to_string(), Value::String("a".to_string()))]);
        let got = eval(&expr, Some(&prev));
        assert_eq!(got.ok(), Some(Value::String("a>b".to_string())));
    }

    #[test]
    fn along_add_rejects_integer_overflow() {
        let expr = binary(
            lit(CypherLiteral::Integer(i64::MAX)),
            LocyBinaryOp::Add,
            lit(CypherLiteral::Integer(1)),
        );
        assert!(eval(&expr, None).is_err());
    }

    #[test]
    fn along_pow_is_a_float() {
        let expr = binary(
            lit(CypherLiteral::Integer(2)),
            LocyBinaryOp::Pow,
            lit(CypherLiteral::Integer(3)),
        );
        assert_eq!(eval(&expr, None).ok(), Some(Value::Float(8.0)));
    }

    /// `$x` and `x` are two names, in either direction.
    #[test]
    fn a_parameter_and_a_column_of_one_name_are_apart() {
        let row = FactRow::from([("x".to_string(), Value::Int(1))]);
        let params = Params::from([("x".to_string(), Value::Int(2))]);
        let (parameter, column) = (
            Expr::Parameter("x".to_string()),
            Expr::Variable("x".to_string()),
        );
        let get =
            |expr: &Expr, bindings: &Bindings<'_>| eval_bound(expr, bindings).map(Cow::into_owned);

        let both = Bindings::with_params(&row, &params);
        assert_eq!(get(&parameter, &both).ok(), Some(Value::Int(2)));
        assert_eq!(get(&column, &both).ok(), Some(Value::Int(1)));

        let (no_row, no_params) = (FactRow::new(), Params::new());
        let only_params = Bindings::with_params(&no_row, &params);
        assert_eq!(get(&column, &only_params).ok(), Some(Value::Null));
        let only_row = Bindings::with_params(&row, &no_params);
        let missing = get(&parameter, &only_row).expect_err("no such parameter");
        assert!(matches!(missing, LocyError::Engine(_)), "{missing:?}");
    }

    #[test]
    fn negating_i64_min_is_an_error() {
        assert!(eval_unary_op(&UnaryOp::Neg, &Value::Int(i64::MIN)).is_err());
    }
}

/// Numbers compare by exact value in Locy's own comparisons; the end-to-end
/// checks are `locy::locy_numeric_exact`.
#[cfg(test)]
mod numeric_tests {
    use super::*;
    use crate::query::expr_eval::eval_binary_op;
    use std::cmp::Ordering;
    use uni_cypher::ast::BinaryOp;

    const TWO_53: i64 = 1 << 53;
    const TWO_63: f64 = 9_223_372_036_854_775_808.0;

    #[test]
    fn equality_is_exact_between_integers_and_floats() {
        let equal = |a: &Value, b: &Value| eval_binary_op(a, &BinaryOp::Eq, b).unwrap();
        let (yes, no) = (Value::Bool(true), Value::Bool(false));
        assert_eq!(
            equal(&Value::Int(TWO_53 + 1), &Value::Float(TWO_53 as f64)),
            no
        );
        assert_eq!(
            equal(&Value::Float(TWO_53 as f64), &Value::Int(TWO_53 + 1)),
            no
        );
        assert_eq!(equal(&Value::Int(i64::MAX), &Value::Float(TWO_63)), no);
        assert_eq!(
            equal(&Value::Int(TWO_53), &Value::Float(TWO_53 as f64)),
            yes
        );
        assert_eq!(equal(&Value::Int(1), &Value::Float(1.0)), yes);
        assert_eq!(
            equal(
                &Value::List(vec![Value::Int(1)]),
                &Value::List(vec![Value::Float(1.0)])
            ),
            yes
        );
        assert_eq!(
            equal(
                &Value::List(vec![Value::Int(TWO_53 + 1)]),
                &Value::List(vec![Value::Float(TWO_53 as f64)])
            ),
            no
        );
    }

    #[test]
    fn value_order_is_exact_between_integers_and_floats() {
        let (big, big_f) = (Value::Int(TWO_53 + 1), Value::Float(TWO_53 as f64));
        assert!(value_less_than(&big_f, &big));
        assert!(!value_less_than(&big, &big_f));
        assert_eq!(value_cmp(&big, &big_f), Ordering::Greater);
        let (max, max_f) = (Value::Int(i64::MAX), Value::Float(TWO_63));
        assert!(value_less_than(&max, &max_f));
        assert_eq!(value_cmp(&max, &max_f), Ordering::Less);
        assert_eq!(
            value_cmp(&Value::Int(1), &Value::Float(1.0)),
            Ordering::Equal
        );
    }
}
