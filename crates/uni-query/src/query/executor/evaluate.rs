// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The row interpreter: one expression, evaluated for one row.
//!
//! The write clauses evaluate their property maps and `SET` values here, once
//! per row. [`Executor::eval`] therefore answers with a reference whenever the
//! value already exists somewhere (a parameter, a column of the row, a loop
//! variable, or a part of one of them), and the caller copies only what it
//! keeps. `$rows[i]` used to copy all of `$rows` for every row to read one
//! element, so a bulk `CREATE` was quadratic (#370).

// Rust guideline compliant

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use uni_common::core::id::{Eid, Vid};
use uni_common::{Params, Value};
use uni_cypher::ast::{BinaryOp, Expr, MapProjectionItem, Quantifier, Query, UnaryOp};
use uni_cypher::visit::Mentions;
use uni_store::QueryContext;
use uni_store::runtime::property_manager::PropertyManager;

use super::core::Executor;
use crate::query::datetime::parse_datetime_utc;
use crate::query::expr_eval::{eval_binary_op, eval_in_op, eval_vector_similarity};

/// Convert a `Value` to `chrono::DateTime<Utc>`, handling both `Value::Temporal` and `Value::String`.
fn value_to_datetime_utc(val: &Value) -> Option<chrono::DateTime<chrono::Utc>> {
    match val {
        Value::Temporal(tv) => {
            use uni_common::TemporalValue;
            match tv {
                TemporalValue::DateTime {
                    nanos_since_epoch, ..
                }
                | TemporalValue::LocalDateTime {
                    nanos_since_epoch, ..
                } => Some(chrono::DateTime::from_timestamp_nanos(*nanos_since_epoch)),
                TemporalValue::Date { days_since_epoch } => {
                    chrono::DateTime::from_timestamp(*days_since_epoch as i64 * 86400, 0)
                }
                _ => None,
            }
        }
        Value::String(s) => parse_datetime_utc(s).ok(),
        _ => None,
    }
}

/// Number of system fields on an edge map: `_eid`, `_src`, `_dst`, `_type`, `_type_name`.
const EDGE_SYSTEM_FIELD_COUNT: usize = 5;
/// Number of system fields on a vertex map: `_vid`, `_label`, `_uid`.
const VERTEX_SYSTEM_FIELD_COUNT: usize = 3;

/// Hydrate an entity map (vertex or edge) with properties if not already loaded.
///
/// This is the fallback for pushdown hydration - if the entity only has system fields
/// (indicating pushdown didn't load properties), we load all properties here.
///
/// System field counts:
/// - Edge: 5 fields (_eid, _src, _dst, _type, _type_name)
/// - Vertex: 3 fields (_vid, _label, _uid)
async fn hydrate_entity_if_needed(
    map: &mut HashMap<String, Value>,
    prop_manager: &PropertyManager,
    ctx: Option<&QueryContext>,
) -> Result<()> {
    // Which kind of entity this is, and its id, asked once. Reading `_eid` and
    // `_vid` as integers meant a map spelling its id `_id`, or carrying the
    // serde form `"Vid(7)"`, was hydrated as neither — so `n.prop` came back
    // NULL after a pushdown that emitted only the system fields (#234).
    let entity = uni_common::value::entity_ref_from_map(map);

    // An ephemeral entity (`uni.create.vNode` / `vEdge`) has no stored row:
    // whatever it carries is all there is, so there is nothing to hydrate.
    match entity {
        Some(uni_common::value::EntityRef::Vertex(vid)) if vid.is_ephemeral() => return Ok(()),
        Some(uni_common::value::EntityRef::Edge(eid)) if eid.is_ephemeral() => return Ok(()),
        _ => {}
    }

    // Check for edge entity
    if let Some(uni_common::value::EntityRef::Edge(eid)) = entity {
        let eid_u64 = eid.as_u64();
        if map.len() <= EDGE_SYSTEM_FIELD_COUNT {
            tracing::debug!(
                "Pushdown fallback: hydrating edge {} at execution time",
                eid_u64
            );
            if let Some(props) = prop_manager
                .get_all_edge_props_with_ctx(Eid::from(eid_u64), ctx)
                .await?
            {
                for (key, value) in props {
                    map.entry(key).or_insert(value);
                }
            }
        } else {
            tracing::trace!(
                "Pushdown success: edge {} already has {} properties",
                eid_u64,
                map.len() - EDGE_SYSTEM_FIELD_COUNT
            );
        }
        return Ok(());
    }

    // Check for vertex entity
    if let Some(uni_common::value::EntityRef::Vertex(vid)) = entity {
        let vid_u64 = vid.as_u64();
        if map.len() <= VERTEX_SYSTEM_FIELD_COUNT {
            tracing::debug!(
                "Pushdown fallback: hydrating vertex {} at execution time",
                vid_u64
            );
            if let Some(props) = prop_manager
                .get_all_vertex_props_with_ctx(Vid::from(vid_u64), ctx)
                .await?
            {
                for (key, value) in props {
                    map.entry(key).or_insert(value);
                }
            }
        } else {
            tracing::trace!(
                "Pushdown success: vertex {} already has {} properties",
                vid_u64,
                map.len() - VERTEX_SYSTEM_FIELD_COUNT
            );
        }
    }
    Ok(())
}

/// A loop variable of a comprehension, quantifier or `reduce`.
#[derive(Debug)]
struct Local<'a> {
    name: &'a str,
    value: &'a Value,
    outer: Option<&'a Local<'a>>,
}

/// What a name means to the expression being evaluated: the loop variables
/// around it, innermost first, then the row.
///
/// A loop variable is linked in rather than inserted into a copy of the row,
/// which would copy the row once per element.
#[derive(Debug, Clone, Copy)]
pub(super) struct Scope<'a> {
    row: &'a HashMap<String, Value>,
    local: Option<&'a Local<'a>>,
}

impl<'a> Scope<'a> {
    /// The columns of `row` and no loop variable.
    fn row(row: &'a HashMap<String, Value>) -> Self {
        Self { row, local: None }
    }

    fn bind(&self, name: &'a str, value: &'a Value) -> Local<'a> {
        Local {
            name,
            value,
            outer: self.local,
        }
    }

    fn with<'b>(&self, local: &'b Local<'b>) -> Scope<'b>
    where
        'a: 'b,
    {
        Scope {
            row: self.row,
            local: Some(local),
        }
    }

    fn locals(&self) -> impl Iterator<Item = &'a Local<'a>> + use<'a> {
        std::iter::successors(self.local, |local| local.outer)
    }

    fn get(&self, name: &str) -> Option<&'a Value> {
        self.locals()
            .find(|local| local.name == name)
            .map(|local| local.value)
            .or_else(|| self.row.get(name))
    }

    /// Every value in scope, loop variables first.
    pub(super) fn values(&self) -> impl Iterator<Item = &'a Value> + use<'a> {
        self.locals()
            .map(|local| local.value)
            .chain(self.row.values())
    }

    /// Every name in scope.
    fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.row.keys().cloned().collect();
        for local in self.locals() {
            if !names.iter().any(|name| name == local.name) {
                names.push(local.name.to_string());
            }
        }
        names
    }

    /// What a subquery run for this row has in scope, and its parameters: the
    /// statement's, and each value in scope that `query` names.
    ///
    /// The names are those of the values passed on. The planner reads each name
    /// in scope as a parameter, and one without a value is an error.
    ///
    /// A column belongs to the variable before its first dot. Internal columns
    /// (`_`-prefixed) have no name a query could mention and are passed on.
    fn for_subquery(&self, query: &Query, params: &Params) -> (Vec<String>, Params) {
        let read = Mentions::of_query(query);
        let wanted = |column: &str| {
            column.starts_with('_')
                || read.contains(column)
                || column
                    .match_indices('.')
                    .any(|(dot, _)| read.contains(&column[..dot]))
        };
        let mut sub_params = params.clone();
        sub_params.extend(
            self.row
                .iter()
                .filter(|(column, _)| wanted(column))
                .map(|(column, value)| (column.clone(), value.clone())),
        );
        // Outermost first, so the innermost binding of a name is the one kept.
        let locals: Vec<_> = self.locals().collect();
        sub_params.extend(
            locals
                .into_iter()
                .rev()
                .map(|local| (local.name.to_string(), local.value.clone())),
        );
        let mut names = self.names();
        names.retain(|name| wanted(name) || self.locals().any(|local| local.name == name));
        (names, sub_params)
    }
}

/// The part of `whole` that `pick` selects, borrowed if `whole` is.
fn part<'a>(
    whole: &Cow<'a, Value>,
    pick: impl for<'v> FnOnce(&'v Value) -> Option<&'v Value>,
) -> Option<Cow<'a, Value>> {
    match whole {
        Cow::Borrowed(value) => pick(value).map(Cow::Borrowed),
        Cow::Owned(value) => pick(value).cloned().map(Cow::Owned),
    }
}

/// The property `name` as `entity` carries it, without asking storage.
fn property_of<'v>(entity: &'v Value, name: &str) -> Option<&'v Value> {
    match entity {
        Value::Node(node) => node.properties.get(name),
        Value::Edge(edge) => edge.properties.get(name),
        Value::Map(map) => map
            .get(name)
            .or_else(|| uni_common::value::entity_property_container(map)?.get(name)),
        _ => None,
    }
}

impl Executor {
    /// The value of `expr` for `row`, for a caller that keeps it.
    pub(crate) async fn evaluate_expr(
        &self,
        expr: &Expr,
        row: &HashMap<String, Value>,
        prop_manager: &PropertyManager,
        params: &Params,
        ctx: Option<&QueryContext>,
    ) -> Result<Value> {
        self.evaluate_ref(expr, row, prop_manager, params, ctx)
            .await
            .map(Cow::into_owned)
    }

    /// The value of `expr` for `row`, borrowed where it already exists.
    pub(crate) async fn evaluate_ref<'a>(
        &'a self,
        expr: &'a Expr,
        row: &'a HashMap<String, Value>,
        prop_manager: &'a PropertyManager,
        params: &'a Params,
        ctx: Option<&'a QueryContext>,
    ) -> Result<Cow<'a, Value>> {
        self.eval(expr, Scope::row(row), prop_manager, params, ctx)
            .await
    }

    /// Evaluates `expr`, borrowing whatever already exists.
    ///
    /// The arms here can answer with a part of a value they were given; every
    /// other expression makes a new one, in [`Self::eval_new`].
    fn eval<'a>(
        &'a self,
        expr: &'a Expr,
        scope: Scope<'a>,
        prop_manager: &'a PropertyManager,
        params: &'a Params,
        ctx: Option<&'a QueryContext>,
    ) -> BoxFuture<'a, Result<Cow<'a, Value>>> {
        let this = self;
        Box::pin(async move {
            // First check if the expression itself is already pre-computed in the row
            if !matches!(expr, Expr::Literal(_) | Expr::Parameter(_))
                && let Some(val) = scope.get(&expr.to_string_repr())
            {
                return Ok(Cow::Borrowed(val));
            }

            match expr {
                Expr::Variable(name) => {
                    if let Some(val) = scope.get(name) {
                        Ok(Cow::Borrowed(val))
                    } else if let Some(vid_val) = scope.get(&format!("{}._vid", name)) {
                        // Fallback: scan results may have system columns like "d._vid"
                        // without a materialized "d" Map. Return the VID so Property
                        // evaluation can fetch properties from storage.
                        Ok(Cow::Borrowed(vid_val))
                    } else {
                        Ok(params
                            .get(name)
                            .map_or(Cow::Owned(Value::Null), Cow::Borrowed))
                    }
                }
                // A parameter the caller did not supply is an error, never a
                // NULL: a write would store or overwrite with that NULL.
                Expr::Parameter(name) => params.get(name).map(Cow::Borrowed).ok_or_else(|| {
                    anyhow::Error::new(uni_common::UniError::ParameterMissing {
                        names: vec![name.to_string()],
                    })
                }),
                Expr::Property(var_expr, prop_name) => {
                    // Fast path: if the base is a Variable, try flat-key lookup first.
                    // DataFusion scan results use flat keys like "d.embedding" rather than
                    // nested maps, so "d.embedding" won't be found via Variable("d") -> Property.
                    if let Expr::Variable(var_name) = var_expr.as_ref() {
                        let flat_key = format!("{}.{}", var_name, prop_name);
                        if let Some(val) = scope.get(&flat_key) {
                            return Ok(Cow::Borrowed(val));
                        }
                    }

                    let base_val = this
                        .eval(var_expr, scope, prop_manager, params, ctx)
                        .await?;

                    // Handle system properties _vid and _id directly
                    if (prop_name == "_vid" || prop_name == "_id")
                        && let Ok(vid) = Self::vid_from_value(&base_val)
                    {
                        return Ok(Cow::Owned(Value::Int(vid.as_u64() as i64)));
                    }

                    // Handle Value::Node - access properties directly or via prop manager
                    if let Value::Node(node) = &*base_val {
                        // Handle system properties
                        if prop_name == "_vid" || prop_name == "_id" {
                            return Ok(Cow::Owned(Value::Int(node.vid.as_u64() as i64)));
                        }
                        if prop_name == "_labels" {
                            return Ok(Cow::Owned(Value::List(
                                node.labels
                                    .iter()
                                    .map(|l| Value::String(l.clone()))
                                    .collect(),
                            )));
                        }
                        // Check in-memory properties first
                        if let Some(val) = part(&base_val, |v| property_of(v, prop_name)) {
                            return Ok(val);
                        }
                        // Fallback to storage lookup
                        return prop_manager
                            .get_vertex_prop_with_ctx(node.vid, prop_name, ctx)
                            .await
                            .map(Cow::Owned);
                    }

                    // Handle Value::Edge - access properties directly or via prop manager
                    if let Value::Edge(edge) = &*base_val {
                        // Handle system properties
                        if prop_name == "_eid" || prop_name == "_id" {
                            return Ok(Cow::Owned(Value::Int(edge.eid.as_u64() as i64)));
                        }
                        if prop_name == "_type" {
                            return Ok(Cow::Owned(Value::String(edge.edge_type.clone())));
                        }
                        if prop_name == "_src" {
                            return Ok(Cow::Owned(Value::Int(edge.src.as_u64() as i64)));
                        }
                        if prop_name == "_dst" {
                            return Ok(Cow::Owned(Value::Int(edge.dst.as_u64() as i64)));
                        }
                        // Check in-memory properties first
                        if let Some(val) = part(&base_val, |v| property_of(v, prop_name)) {
                            return Ok(val);
                        }
                        // Fallback to storage lookup
                        return prop_manager
                            .get_edge_prop(edge.eid, prop_name, ctx)
                            .await
                            .map(Cow::Owned);
                    }

                    // If base_val is an object (node/edge), check its properties first
                    // This handles properties from CREATE/MERGE that may not be persisted yet
                    if let Value::Map(map) = &*base_val {
                        // First the top level (system properties like _id, _label),
                        // then the entity's property container (`_all_props`, or a
                        // serialised entity's `properties`).
                        if let Some(val) = part(&base_val, |v| property_of(v, prop_name)) {
                            return Ok(val);
                        }
                        // Fallback to a storage lookup, whichever encoding carries
                        // the identity. `_id` used to be read only as a *string*,
                        // so a map spelling its id `_id` as an integer resolved to
                        // neither vertex nor edge and the whole property access
                        // returned NULL — a wrong answer with no error (#234).
                        return match uni_common::value::entity_ref_from_map(map) {
                            Some(uni_common::value::EntityRef::Vertex(vid)) => {
                                prop_manager
                                    .get_vertex_prop_with_ctx(vid, prop_name, ctx)
                                    .await
                            }
                            Some(uni_common::value::EntityRef::Edge(eid)) => {
                                prop_manager.get_edge_prop(eid, prop_name, ctx).await
                            }
                            None => Ok(Value::Null),
                        }
                        .map(Cow::Owned);
                    }

                    // If base_val is just a VID, fetch from property manager
                    if let Ok(vid) = Self::vid_from_value(&base_val) {
                        return prop_manager
                            .get_vertex_prop_with_ctx(vid, prop_name, ctx)
                            .await
                            .map(Cow::Owned);
                    }

                    if base_val.is_null() {
                        return Ok(Cow::Owned(Value::Null));
                    }

                    // Check if base_val is a temporal value and prop_name is a temporal accessor
                    {
                        use crate::query::datetime::{
                            eval_duration_accessor, eval_temporal_accessor, is_duration_accessor,
                            is_duration_string, is_temporal_accessor, is_temporal_string,
                        };

                        // Handle Value::Temporal directly (no string parsing needed)
                        if let Value::Temporal(tv) = &*base_val {
                            if matches!(tv, uni_common::TemporalValue::Duration { .. }) {
                                if is_duration_accessor(prop_name) {
                                    // Convert to string for the existing accessor logic
                                    return eval_duration_accessor(
                                        &base_val.to_string(),
                                        prop_name,
                                    )
                                    .map(Cow::Owned);
                                }
                            } else if is_temporal_accessor(prop_name) {
                                return eval_temporal_accessor(&base_val.to_string(), prop_name)
                                    .map(Cow::Owned);
                            }
                        }

                        // Handle Value::String temporal (backward compat)
                        if let Value::String(s) = &*base_val {
                            if is_temporal_string(s) && is_temporal_accessor(prop_name) {
                                return eval_temporal_accessor(s, prop_name).map(Cow::Owned);
                            }
                            if is_duration_string(s) && is_duration_accessor(prop_name) {
                                return eval_duration_accessor(s, prop_name).map(Cow::Owned);
                            }
                        }
                    }

                    Err(anyhow!(
                        "Cannot access property '{}' on {:?}",
                        prop_name,
                        base_val
                    ))
                }
                Expr::ArrayIndex {
                    array: arr_expr,
                    index: idx_expr,
                } => {
                    let arr_val = this
                        .eval(arr_expr, scope, prop_manager, params, ctx)
                        .await?;
                    let idx_val = this
                        .eval(idx_expr, scope, prop_manager, params, ctx)
                        .await?;

                    if let Value::List(arr) = &*arr_val {
                        // Handle signed indices (allow negative)
                        if let Some(i) = idx_val.as_i64() {
                            let idx = if i < 0 {
                                // Negative index: -1 = last element, -2 = second to last, etc.
                                let positive_idx = arr.len() as i64 + i;
                                if positive_idx < 0 {
                                    return Ok(Cow::Owned(Value::Null)); // Out of bounds
                                }
                                positive_idx as usize
                            } else {
                                i as usize
                            };
                            return Ok(part(&arr_val, |v| v.as_array()?.get(idx))
                                .unwrap_or(Cow::Owned(Value::Null)));
                        } else if idx_val.is_null() {
                            return Ok(Cow::Owned(Value::Null));
                        } else {
                            return Err(anyhow::anyhow!(
                                "TypeError: InvalidArgumentType - list index must be an integer, got: {:?}",
                                idx_val
                            ));
                        }
                    }
                    // A declared `VECTOR` reads back as `Value::Vector`; it
                    // indexes like the list of floats it was written as.
                    if let Value::Vector(vec) = &*arr_val {
                        if let Some(i) = idx_val.as_i64() {
                            let idx = if i < 0 { vec.len() as i64 + i } else { i };
                            return Ok(Cow::Owned(
                                usize::try_from(idx)
                                    .ok()
                                    .and_then(|i| vec.get(i))
                                    .map_or(Value::Null, |f| Value::Float(f64::from(*f))),
                            ));
                        } else if idx_val.is_null() {
                            return Ok(Cow::Owned(Value::Null));
                        }
                        return Err(anyhow::anyhow!(
                            "TypeError: InvalidArgumentType - list index must be an integer, got: {:?}",
                            idx_val
                        ));
                    }
                    // A null key selects nothing from a map or an entity.
                    if idx_val.is_null()
                        && matches!(&*arr_val, Value::Map(_) | Value::Node(_) | Value::Edge(_))
                    {
                        return Ok(Cow::Owned(Value::Null));
                    }
                    if let Value::Map(_) = &*arr_val {
                        if let Some(key) = idx_val.as_str() {
                            return Ok(part(&arr_val, |v| match v {
                                Value::Map(map) => map.get(key),
                                _ => None,
                            })
                            .unwrap_or(Cow::Owned(Value::Null)));
                        } else {
                            return Err(anyhow::anyhow!(
                                "TypeError: InvalidArgumentValue - Map index must be a string, got: {:?}",
                                idx_val
                            ));
                        }
                    }
                    // Handle bracket access on Node: n['name'] returns property
                    if let Value::Node(node) = &*arr_val {
                        if let Some(key) = idx_val.as_str() {
                            // Check in-memory properties first
                            if let Some(val) = part(&arr_val, |v| property_of(v, key)) {
                                return Ok(val);
                            }
                            // Fallback to property manager
                            return prop_manager
                                .get_vertex_prop_with_ctx(node.vid, key, ctx)
                                .await
                                .map(Cow::Owned);
                        } else {
                            return Err(anyhow::anyhow!(
                                "TypeError: Node index must be a string, got: {:?}",
                                idx_val
                            ));
                        }
                    }
                    // Handle bracket access on Edge: e['property'] returns property
                    if let Value::Edge(edge) = &*arr_val {
                        if let Some(key) = idx_val.as_str() {
                            // Check in-memory properties first
                            if let Some(val) = part(&arr_val, |v| property_of(v, key)) {
                                return Ok(val);
                            }
                            // Fallback to property manager
                            return prop_manager
                                .get_edge_prop(edge.eid, key, ctx)
                                .await
                                .map(Cow::Owned);
                        } else {
                            return Err(anyhow::anyhow!(
                                "TypeError: Edge index must be a string, got: {:?}",
                                idx_val
                            ));
                        }
                    }
                    // Handle bracket access on VID (integer): n['name'] where n is a VID
                    if let Ok(vid) = Self::vid_from_value(&arr_val)
                        && let Some(key) = idx_val.as_str()
                    {
                        return prop_manager
                            .get_vertex_prop_with_ctx(vid, key, ctx)
                            .await
                            .map(Cow::Owned);
                    }
                    if arr_val.is_null() {
                        return Ok(Cow::Owned(Value::Null));
                    }
                    Err(anyhow!(
                        "TypeError: InvalidArgumentType - cannot index into {:?}",
                        arr_val
                    ))
                }
                Expr::Case {
                    expr,
                    when_then,
                    else_expr,
                } => {
                    if let Some(base_expr) = expr {
                        let base_val = this
                            .eval(base_expr, scope, prop_manager, params, ctx)
                            .await?;
                        for (w, t) in when_then {
                            let w_val = this.eval(w, scope, prop_manager, params, ctx).await?;
                            if base_val == w_val {
                                return this.eval(t, scope, prop_manager, params, ctx).await;
                            }
                        }
                    } else {
                        for (w, t) in when_then {
                            let w_val = this.eval(w, scope, prop_manager, params, ctx).await?;
                            if w_val.as_bool() == Some(true) {
                                return this.eval(t, scope, prop_manager, params, ctx).await;
                            }
                        }
                    }
                    if let Some(e) = else_expr {
                        return this.eval(e, scope, prop_manager, params, ctx).await;
                    }
                    Ok(Cow::Owned(Value::Null))
                }
                // COALESCE needs short-circuit evaluation.
                Expr::FunctionCall { name, args, .. } if name.eq_ignore_ascii_case("COALESCE") => {
                    for arg in args {
                        let val = this.eval(arg, scope, prop_manager, params, ctx).await?;
                        if !val.is_null() {
                            return Ok(val);
                        }
                    }
                    Ok(Cow::Owned(Value::Null))
                }
                _ => this
                    .eval_new(expr, scope, prop_manager, params, ctx)
                    .await
                    .map(Cow::Owned),
            }
        })
    }

    /// Evaluates an expression whose value is not a part of an existing one.
    fn eval_new<'a>(
        &'a self,
        expr: &'a Expr,
        scope: Scope<'a>,
        prop_manager: &'a PropertyManager,
        params: &'a Params,
        ctx: Option<&'a QueryContext>,
    ) -> BoxFuture<'a, Result<Value>> {
        let this = self;
        Box::pin(async move {
            match expr {
                Expr::Variable(_)
                | Expr::Parameter(_)
                | Expr::Property(..)
                | Expr::ArrayIndex { .. }
                | Expr::Case { .. } => unreachable!("`eval` answers these by reference"),
                Expr::PatternComprehension { .. } => {
                    // Handled by DataFusion path via PatternComprehensionExecExpr
                    Err(anyhow::anyhow!(
                        "Pattern comprehensions are handled by DataFusion executor"
                    ))
                }
                Expr::CollectSubquery(query) => {
                    // The twin of `CountSubquery` below: plan the body with the
                    // current row's variables in scope so a correlated
                    // reference resolves, run it, and gather the single column
                    // it returns.
                    let planner = this.subquery_planner();
                    let (vars_in_scope, sub_params) = scope.for_subquery(query, params);
                    let plan = planner
                        .plan_with_scope(*query.clone(), vars_in_scope)
                        .map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("COLLECT subquery planning failed: {e}"),
                                e,
                            )
                        })?;

                    let results = this
                        .execute(plan, prop_manager, &sub_params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("COLLECT subquery execution failed: {e}"),
                                e,
                            )
                        })?;

                    let mut collected = Vec::with_capacity(results.len());
                    for mut result_row in results {
                        // openCypher requires the body to return exactly one
                        // column; anything else is a query error rather than an
                        // arbitrary pick.
                        if result_row.len() != 1 {
                            return Err(anyhow!(
                                "COLLECT {{ … }} must return exactly one column, got {}",
                                result_row.len()
                            ));
                        }
                        let (_, value) = result_row.drain().next().expect("one column");
                        collected.push(value);
                    }
                    Ok(Value::List(collected))
                }
                Expr::ArraySlice { array, start, end } => {
                    let arr_val = this.eval(array, scope, prop_manager, params, ctx).await?;
                    let len = match &*arr_val {
                        Value::List(arr) => Some(arr.len()),
                        Value::Vector(vec) => Some(vec.len()),
                        _ => None,
                    };

                    if let Some(len) = len {
                        // Evaluate start index (default to 0), null → null result
                        let start_idx = if let Some(s) = start {
                            let v = this.eval(s, scope, prop_manager, params, ctx).await?;
                            if v.is_null() {
                                return Ok(Value::Null);
                            }
                            let raw = v.as_i64().unwrap_or(0);
                            if raw < 0 {
                                (len as i64 + raw).max(0) as usize
                            } else {
                                (raw as usize).min(len)
                            }
                        } else {
                            0
                        };

                        // Evaluate end index (default to length), null → null result
                        let end_idx = if let Some(e) = end {
                            let v = this.eval(e, scope, prop_manager, params, ctx).await?;
                            if v.is_null() {
                                return Ok(Value::Null);
                            }
                            let raw = v.as_i64().unwrap_or(len as i64);
                            if raw < 0 {
                                (len as i64 + raw).max(0) as usize
                            } else {
                                (raw as usize).min(len)
                            }
                        } else {
                            len
                        };

                        // Return sliced array
                        if start_idx >= end_idx {
                            return Ok(Value::List(vec![]));
                        }
                        let end_idx = end_idx.min(len);
                        let slice = start_idx..end_idx;
                        return Ok(Value::List(match &*arr_val {
                            // A `VECTOR` slices like its list of floats, into a list.
                            Value::Vector(vec) => vec[slice]
                                .iter()
                                .map(|f| Value::Float(f64::from(*f)))
                                .collect(),
                            Value::List(arr) => arr[slice].to_vec(),
                            _ => unreachable!("only a list or a vector has a length"),
                        }));
                    }

                    if arr_val.is_null() {
                        return Ok(Value::Null);
                    }
                    Err(anyhow!("Cannot slice {:?}", arr_val))
                }
                Expr::Literal(lit) => Ok(lit.to_value()),
                Expr::List(items) => {
                    let mut vals = Vec::new();
                    for item in items {
                        vals.push(
                            this.eval(item, scope, prop_manager, params, ctx)
                                .await?
                                .into_owned(),
                        );
                    }
                    Ok(Value::List(vals))
                }
                Expr::Map(items) => {
                    let mut map = HashMap::new();
                    for (key, value_expr) in items {
                        let val = this
                            .eval(value_expr, scope, prop_manager, params, ctx)
                            .await?;
                        map.insert(key.clone(), val.into_owned());
                    }
                    Ok(Value::Map(map))
                }
                Expr::Exists { query, .. } => {
                    // A subquery that cannot be planned or run is an error:
                    // `false` would claim that nothing matches.
                    let (vars_in_scope, sub_params) = scope.for_subquery(query, params);
                    let plan = this
                        .subquery_planner()
                        .plan_with_scope(*query.clone(), vars_in_scope)
                        .map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("EXISTS subquery planning failed: {e}"),
                                e,
                            )
                        })?;
                    let results = this
                        .execute(plan, prop_manager, &sub_params)
                        .await
                        .map_err(|e| {
                            crate::typed_error::anyhow_with(
                                format!("EXISTS subquery execution failed: {e}"),
                                e,
                            )
                        })?;
                    Ok(Value::Bool(!results.is_empty()))
                }
                Expr::CountSubquery(query) => {
                    // Similar to Exists but returns count
                    let planner = this.subquery_planner();

                    let (vars_in_scope, sub_params) = scope.for_subquery(query, params);

                    match planner.plan_with_scope(*query.clone(), vars_in_scope) {
                        Ok(plan) => match this.execute(plan, prop_manager, &sub_params).await {
                            Ok(results) => Ok(Value::from(results.len() as i64)),
                            Err(e) => Err(crate::typed_error::anyhow_with(
                                format!("Subquery execution failed: {}", e),
                                e,
                            )),
                        },
                        Err(e) => Err(crate::typed_error::anyhow_with(
                            format!("Subquery planning failed: {}", e),
                            e,
                        )),
                    }
                }
                Expr::Quantifier {
                    quantifier,
                    variable,
                    list,
                    predicate,
                } => {
                    // Quantifier expression evaluation (ALL/ANY/SINGLE/NONE)
                    //
                    // This is the primary execution path for quantifiers because DataFusion
                    // does not support lambda functions yet. Queries with quantifiers attempt
                    // DataFusion translation first, fail (see df_expr.rs:289), then fall back
                    // to this fallback executor path.
                    //
                    // This is intentional design - we get correct semantics with row-by-row
                    // evaluation until DataFusion adds lambda support.
                    //
                    // See: https://github.com/apache/datafusion/issues/14205

                    // Evaluate the list expression
                    let list_val = this.eval(list, scope, prop_manager, params, ctx).await?;

                    // Handle null propagation
                    if list_val.is_null() {
                        return Ok(Value::Null);
                    }

                    // Convert to array
                    let items = match &*list_val {
                        Value::List(arr) => arr,
                        _ => return Err(anyhow!("Quantifier expects a list, got: {:?}", list_val)),
                    };

                    // Evaluate predicate for each item
                    let mut satisfied_count = 0;
                    for item in items {
                        let local = scope.bind(variable, item);
                        let inner = scope.with(&local);

                        // Evaluate predicate with bound variable
                        let pred_result = this
                            .eval(predicate, inner, prop_manager, params, ctx)
                            .await?;

                        // Check if predicate is satisfied
                        if let Value::Bool(true) = &*pred_result {
                            satisfied_count += 1;
                        }
                    }

                    // Return based on quantifier type
                    let result = match quantifier {
                        Quantifier::All => satisfied_count == items.len(),
                        Quantifier::Any => satisfied_count > 0,
                        Quantifier::Single => satisfied_count == 1,
                        Quantifier::None => satisfied_count == 0,
                    };

                    Ok(Value::Bool(result))
                }
                Expr::ListComprehension {
                    variable,
                    list,
                    where_clause,
                    map_expr,
                } => {
                    // List comprehension evaluation: [x IN list WHERE pred | expr]
                    //
                    // Similar to quantifiers, this requires lambda-like evaluation
                    // which DataFusion doesn't support yet. This is the primary execution path.

                    // Evaluate the list expression
                    let list_val = this.eval(list, scope, prop_manager, params, ctx).await?;

                    // Handle null propagation
                    if list_val.is_null() {
                        return Ok(Value::Null);
                    }

                    // Convert to array
                    let items = match &*list_val {
                        Value::List(arr) => arr,
                        _ => {
                            return Err(anyhow!(
                                "List comprehension expects a list, got: {:?}",
                                list_val
                            ));
                        }
                    };

                    // Collect mapped values
                    let mut results = Vec::new();
                    for item in items {
                        let local = scope.bind(variable, item);
                        let inner = scope.with(&local);

                        // Apply WHERE filter if present
                        if let Some(predicate) = where_clause {
                            let pred_result = this
                                .eval(predicate, inner, prop_manager, params, ctx)
                                .await?;

                            // Skip items that don't match the filter
                            if !matches!(&*pred_result, Value::Bool(true)) {
                                continue;
                            }
                        }

                        // Apply map expression
                        let mapped_val = this
                            .eval(map_expr, inner, prop_manager, params, ctx)
                            .await?;
                        results.push(mapped_val.into_owned());
                    }

                    Ok(Value::List(results))
                }
                Expr::BinaryOp { left, op, right } => {
                    // Short-circuit evaluation for AND/OR
                    match op {
                        BinaryOp::And => {
                            let l_val = this.eval(left, scope, prop_manager, params, ctx).await?;
                            // Short-circuit: if left is false, don't evaluate right
                            if let Some(false) = l_val.as_bool() {
                                return Ok(Value::Bool(false));
                            }
                            let r_val = this.eval(right, scope, prop_manager, params, ctx).await?;
                            eval_binary_op(&l_val, op, &r_val)
                        }
                        BinaryOp::Or => {
                            let l_val = this.eval(left, scope, prop_manager, params, ctx).await?;
                            // Short-circuit: if left is true, don't evaluate right
                            if let Some(true) = l_val.as_bool() {
                                return Ok(Value::Bool(true));
                            }
                            let r_val = this.eval(right, scope, prop_manager, params, ctx).await?;
                            eval_binary_op(&l_val, op, &r_val)
                        }
                        BinaryOp::Regex => {
                            let l_val = this.eval(left, scope, prop_manager, params, ctx).await?;
                            let r_val = this.eval(right, scope, prop_manager, params, ctx).await?;
                            // `=~` under this query's backtrack limit, deadline
                            // and cancellation.
                            let deadline = ctx.and_then(|c| c.deadline);
                            let token = ctx.and_then(|c| c.cancellation_token.clone());
                            let interrupt: uni_query_functions::expr_eval::RegexInterrupt =
                                Arc::new(move || {
                                    crate::query::df_graph::common::check_deadline(
                                        token.as_ref(),
                                        deadline,
                                    )
                                    .err()
                                    .map(|e| e.to_string())
                                });
                            let runtime =
                                Arc::new(uni_query_functions::expr_eval::RegexRuntime::new(
                                    this.config.regex_backtrack_limit,
                                    Some(interrupt),
                                ));
                            uni_query_functions::expr_eval::REGEX_RUNTIME
                                .sync_scope(runtime, || eval_binary_op(&l_val, op, &r_val))
                        }
                        _ => {
                            // For all other operators, evaluate both sides
                            let l_val = this.eval(left, scope, prop_manager, params, ctx).await?;
                            let r_val = this.eval(right, scope, prop_manager, params, ctx).await?;
                            eval_binary_op(&l_val, op, &r_val)
                        }
                    }
                }
                Expr::In { expr, list } => {
                    let l_val = this.eval(expr, scope, prop_manager, params, ctx).await?;
                    let r_val = this.eval(list, scope, prop_manager, params, ctx).await?;
                    eval_in_op(&l_val, &r_val)
                }
                Expr::UnaryOp { op, expr } => {
                    let val = this.eval(expr, scope, prop_manager, params, ctx).await?;
                    match op {
                        UnaryOp::Not => {
                            // Three-valued logic: NOT null = null
                            match val.as_bool() {
                                Some(b) => Ok(Value::Bool(!b)),
                                None if val.is_null() => Ok(Value::Null),
                                None => Err(anyhow!(
                                    "InvalidArgumentType: NOT requires a boolean argument"
                                )),
                            }
                        }
                        UnaryOp::Neg => {
                            // `-null` is null, like every other arithmetic
                            // operator on a null operand.
                            if val.is_null() {
                                Ok(Value::Null)
                            } else if let Some(i) = val.as_i64() {
                                i.checked_neg().map(Value::Int).ok_or_else(|| {
                                    anyhow!("ArithmeticError: integer overflow negating {i}")
                                })
                            } else if let Some(f) = val.as_f64() {
                                Ok(Value::Float(-f))
                            } else {
                                Err(anyhow!("Cannot negate non-numeric value: {:?}", val))
                            }
                        }
                    }
                }
                Expr::IsNull(expr) => {
                    let val = this.eval(expr, scope, prop_manager, params, ctx).await?;
                    Ok(Value::Bool(val.is_null()))
                }
                Expr::IsNotNull(expr) => {
                    let val = this.eval(expr, scope, prop_manager, params, ctx).await?;
                    Ok(Value::Bool(!val.is_null()))
                }
                Expr::IsUnique(_) => {
                    // IS UNIQUE is only valid in constraint definitions, not in query expressions
                    Err(anyhow!(
                        "IS UNIQUE can only be used in constraint definitions"
                    ))
                }
                Expr::Wildcard => Ok(Value::Null),
                Expr::FunctionCall { name, args, .. } => {
                    // `id`, `elementId`, `labels` and `properties` are
                    // `eval_scalar_function`'s, through the generic path below,
                    // so every row evaluator answers them alike. `type()`
                    // stays here: an edge carried by its type id is named
                    // through the schema.
                    // Special case: type() returns the relationship type name
                    if name.eq_ignore_ascii_case("TYPE") {
                        if args.len() != 1 {
                            return Err(anyhow!("type() requires exactly 1 argument"));
                        }
                        let val = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        // Through the accessor. Reading `_type` out of a map
                        // by hand meant a native `Value::Edge` — every edge the
                        // write path now binds — fell straight through to
                        // `Null`, silently.
                        match val.edge_type_ref() {
                            Some(uni_common::value::EdgeTypeRef::Name(name)) => {
                                return Ok(Value::String(name));
                            }
                            Some(uni_common::value::EdgeTypeRef::Id(type_id)) => {
                                if let Some(name) = this
                                    .storage
                                    .schema_manager()
                                    .edge_type_name_by_id_unified(type_id)
                                {
                                    return Ok(Value::String(name));
                                }
                            }
                            None => {}
                        }
                        return Ok(Value::Null);
                    }

                    // Special case: startNode() returns the start node of a relationship
                    if name.eq_ignore_ascii_case("STARTNODE") {
                        if args.len() != 1 {
                            return Err(anyhow!("startNode() requires exactly 1 argument"));
                        }
                        let val = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        // A nested `_startNode` is a whole node the plan
                        // already resolved; prefer it over re-deriving one.
                        if let Value::Map(map) = &*val
                            && let Some(start_node) = map.get("_startNode")
                        {
                            return Ok(start_node.clone());
                        }
                        if let Some((Some(src), _)) = val.edge_endpoints() {
                            return Ok(Self::find_node_by_vid(scope, src));
                        }
                        return Ok(Value::Null);
                    }

                    // Special case: endNode() returns the end node of a relationship
                    if name.eq_ignore_ascii_case("ENDNODE") {
                        if args.len() != 1 {
                            return Err(anyhow!("endNode() requires exactly 1 argument"));
                        }
                        let val = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        if let Value::Map(map) = &*val
                            && let Some(end_node) = map.get("_endNode")
                        {
                            return Ok(end_node.clone());
                        }
                        if let Some((_, Some(dst))) = val.edge_endpoints() {
                            return Ok(Self::find_node_by_vid(scope, dst));
                        }
                        return Ok(Value::Null);
                    }

                    // Special case: hasLabel() checks if a node has a specific label
                    // Used for WHERE n:Label predicates
                    if name.eq_ignore_ascii_case("HASLABEL") {
                        if args.len() != 2 {
                            return Err(anyhow!("hasLabel() requires exactly 2 arguments"));
                        }
                        let node_val = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        let label_val = this
                            .eval(&args[1], scope, prop_manager, params, ctx)
                            .await?;

                        let label_to_check = label_val.as_str().ok_or_else(|| {
                            anyhow!("Second argument to hasLabel must be a string")
                        })?;

                        // Both arms this replaced matched `Value::Map` and read
                        // `_labels` by hand — the first even claimed to "handle
                        // proper Value::Node", which it did not: a natively
                        // encoded node fell to the catch-all and answered
                        // `false`.
                        let has_label = node_val
                            .entity_labels()
                            .is_some_and(|labels| labels.iter().any(|l| l == label_to_check));
                        return Ok(Value::Bool(has_label));
                    }

                    // Quantifier functions (ANY/ALL/NONE/SINGLE) as function calls are not supported.
                    // These should be parsed as Expr::Quantifier instead.
                    if matches!(
                        name.to_uppercase().as_str(),
                        "ANY" | "ALL" | "NONE" | "SINGLE"
                    ) {
                        return Err(anyhow!(
                            "{}() with list comprehensions is not yet supported. Use MATCH with WHERE instead.",
                            name.to_lowercase()
                        ));
                    }

                    // Special case: vector_similarity has dedicated implementation
                    if name.eq_ignore_ascii_case("vector_similarity") {
                        if args.len() != 2 {
                            return Err(anyhow!("vector_similarity takes 2 arguments"));
                        }
                        let v1 = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        let v2 = this
                            .eval(&args[1], scope, prop_manager, params, ctx)
                            .await?;
                        return eval_vector_similarity(&v1, &v2);
                    }

                    // Special case: uni.validAt handles node fetching
                    if name.eq_ignore_ascii_case("uni.temporal.validAt")
                        || name.eq_ignore_ascii_case("uni.validAt")
                        || name.eq_ignore_ascii_case("validAt")
                    {
                        if args.len() != 4 {
                            return Err(anyhow!("validAt requires 4 arguments"));
                        }
                        let node_val = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        let start_prop = this
                            .eval(&args[1], scope, prop_manager, params, ctx)
                            .await?
                            .as_str()
                            .ok_or(anyhow!("start_prop must be string"))?
                            .to_string();
                        let end_prop = this
                            .eval(&args[2], scope, prop_manager, params, ctx)
                            .await?
                            .as_str()
                            .ok_or(anyhow!("end_prop must be string"))?
                            .to_string();
                        let time_val = this
                            .eval(&args[3], scope, prop_manager, params, ctx)
                            .await?;

                        let query_time = value_to_datetime_utc(&time_val).ok_or_else(|| {
                            anyhow!("time argument must be a datetime value or string")
                        })?;

                        // Fetch temporal property values - supports both vertices and edges
                        let valid_from_val: Option<Value> =
                            if let Ok(vid) = Self::vid_from_value(&node_val) {
                                // Vertex case - VID string format
                                Some(
                                    prop_manager
                                        .get_vertex_prop_with_ctx(vid, &start_prop, ctx)
                                        .await?,
                                )
                            } else if let Some(eid) = node_val.entity_eid() {
                                // Edge case. This used to be reachable only through the
                                // `Value::Map` arm below, so a native `Value::Edge`
                                // matched nothing and fell to the `false` return —
                                // `validAt` silently filtered out every row whose
                                // relationship happened to be materialised natively
                                // rather than as a map (#234).
                                Some(prop_manager.get_edge_prop(eid, &start_prop, ctx).await?)
                            } else if let Value::Map(map) = &*node_val {
                                // Inline object - property embedded directly. Entity
                                // maps are handled above, by the vid/eid accessors.
                                map.get(&start_prop).cloned()
                            } else {
                                return Ok(Value::Bool(false));
                            };

                        let valid_from = match valid_from_val {
                            Some(ref v) => match value_to_datetime_utc(v) {
                                Some(dt) => dt,
                                None if v.is_null() => return Ok(Value::Bool(false)),
                                None => {
                                    return Err(anyhow!(
                                        "Property {} must be a datetime value or string",
                                        start_prop
                                    ));
                                }
                            },
                            None => return Ok(Value::Bool(false)),
                        };

                        let valid_to_val: Option<Value> =
                            if let Ok(vid) = Self::vid_from_value(&node_val) {
                                // Vertex case - VID string format
                                Some(
                                    prop_manager
                                        .get_vertex_prop_with_ctx(vid, &end_prop, ctx)
                                        .await?,
                                )
                            } else if let Some(eid) = node_val.entity_eid() {
                                // Edge case. This used to be reachable only through the
                                // `Value::Map` arm below, so a native `Value::Edge`
                                // matched nothing and fell to the `false` return —
                                // `validAt` silently filtered out every row whose
                                // relationship happened to be materialised natively
                                // rather than as a map (#234).
                                Some(prop_manager.get_edge_prop(eid, &end_prop, ctx).await?)
                            } else if let Value::Map(map) = &*node_val {
                                // Inline object - property embedded directly. Entity
                                // maps are handled above, by the vid/eid accessors.
                                map.get(&end_prop).cloned()
                            } else {
                                return Ok(Value::Bool(false));
                            };

                        let valid_to = match valid_to_val {
                            Some(ref v) => match value_to_datetime_utc(v) {
                                Some(dt) => Some(dt),
                                None if v.is_null() => None,
                                None => {
                                    return Err(anyhow!(
                                        "Property {} must be a datetime value or null",
                                        end_prop
                                    ));
                                }
                            },
                            None => None,
                        };

                        let is_valid = valid_from <= query_time
                            && valid_to.map(|vt| query_time < vt).unwrap_or(true);
                        return Ok(Value::Bool(is_valid));
                    }

                    // For all other functions, evaluate arguments then call helper
                    let mut evaluated_args = Vec::with_capacity(args.len());
                    for arg in args {
                        let mut val = this.eval(arg, scope, prop_manager, params, ctx).await?;

                        // Eagerly hydrate edge/vertex maps if pushdown hydration didn't load properties.
                        // Functions like validAt() need access to properties like valid_from/valid_to.
                        // A map that is not an entity has nothing to load and is not copied.
                        let is_entity = matches!(&*val, Value::Map(map)
                            if uni_common::value::entity_ref_from_map(map).is_some());
                        if is_entity && let Value::Map(map) = val.to_mut() {
                            hydrate_entity_if_needed(map, prop_manager, ctx).await?;
                        }

                        evaluated_args.push(val);
                    }
                    let evaluated_args: Vec<&Value> =
                        evaluated_args.iter().map(|arg| &**arg).collect();
                    // A plugin scalar resolves here as it does on the
                    // DataFusion path: the session registry in scope, then
                    // the instance registry.
                    let instance = this
                        .procedure_registry
                        .as_ref()
                        .and_then(|pr| pr.plugin_registry());
                    let plugin_fallback = |fname: &str, fargs: &[&Value]| {
                        crate::query::df_udfs_plugin::find_plugin_scalar(instance.as_ref(), fname)
                            .map(|entry| {
                                crate::query::df_udfs_plugin::invoke_plugin_scalar_row(
                                    &entry, fname, fargs,
                                )
                            })
                    };
                    uni_query_functions::expr_eval::eval_scalar_function_with(
                        name,
                        &evaluated_args,
                        this.custom_function_registry.as_deref(),
                        &plugin_fallback,
                    )
                }
                Expr::Reduce {
                    accumulator,
                    init,
                    variable,
                    list,
                    expr,
                } => {
                    let mut acc = this
                        .eval(init, scope, prop_manager, params, ctx)
                        .await?
                        .into_owned();
                    let list_val = this.eval(list, scope, prop_manager, params, ctx).await?;

                    let Value::List(items) = &*list_val else {
                        return Err(anyhow!("REDUCE list argument must evaluate to a list"));
                    };
                    for (step, item) in items.iter().enumerate() {
                        uni_common::statement_limits::check()?;
                        // Each step may nest the accumulator deeper. The check
                        // walks all of it, so not at every step.
                        if step % 64 == 63 {
                            acc.check_depth()?;
                        }
                        let next = {
                            let total = scope.bind(accumulator, &acc);
                            let with_total = scope.with(&total);
                            let element = with_total.bind(variable, item);
                            this.eval(expr, with_total.with(&element), prop_manager, params, ctx)
                                .await?
                                .into_owned()
                        };
                        acc = next;
                    }
                    Ok(acc)
                }
                Expr::ValidAt { .. } => {
                    // VALID_AT should have been transformed to a function call in the planner
                    Err(anyhow!(
                        "VALID_AT expression should have been transformed to function call in planner"
                    ))
                }

                Expr::LabelCheck { expr, labels } => {
                    let val = this.eval(expr, scope, prop_manager, params, ctx).await?;
                    // Both encodings, through the accessors. This matched on
                    // `Value::Map` alone, so `WHERE n:Person` against a natively
                    // encoded node fell to the catch-all and answered `false` —
                    // a predicate that silently excludes every row.
                    if matches!(&*val, Value::Null) {
                        return Ok(Value::Null);
                    }
                    if let Some(node_labels) = val.entity_labels() {
                        let has_all = labels
                            .iter()
                            .all(|want| node_labels.iter().any(|have| have == want));
                        return Ok(Value::Bool(has_all));
                    }
                    if let Some(edge_type) = val.edge_type_ref() {
                        // An edge has exactly one type, so more than one label
                        // can never all match.
                        if labels.len() != 1 {
                            return Ok(Value::Bool(false));
                        }
                        let name = match edge_type {
                            uni_common::value::EdgeTypeRef::Name(n) => Some(n),
                            uni_common::value::EdgeTypeRef::Id(id) => this
                                .storage
                                .schema_manager()
                                .edge_type_name_by_id_unified(id),
                        };
                        return Ok(Value::Bool(name.as_deref() == Some(labels[0].as_str())));
                    }
                    Ok(Value::Bool(false))
                }

                Expr::MapProjection { base, items } => {
                    let base_value = this.eval(base, scope, prop_manager, params, ctx).await?;

                    // Extract properties from the base object
                    let properties = match &*base_value {
                        Value::Map(map) => map,
                        _ => {
                            return Err(anyhow!(
                                "Map projection requires object, got {:?}",
                                base_value
                            ));
                        }
                    };

                    let mut result_map = HashMap::new();

                    for item in items {
                        match item {
                            MapProjectionItem::Property(prop) => {
                                if let Some(value) = properties.get(prop.as_str()) {
                                    result_map.insert(prop.clone(), value.clone());
                                }
                            }
                            MapProjectionItem::AllProperties => {
                                // Include all properties except the engine's reserved fields
                                for (key, value) in properties.iter() {
                                    if !uni_common::core::schema::is_reserved_property_name(key) {
                                        result_map.insert(key.clone(), value.clone());
                                    }
                                }
                            }
                            MapProjectionItem::LiteralEntry(key, expr) => {
                                let value =
                                    this.eval(expr, scope, prop_manager, params, ctx).await?;
                                result_map.insert(key.clone(), value.into_owned());
                            }
                            MapProjectionItem::Variable(var_name) => {
                                // Variable selector: include the value of the variable in the result
                                // e.g., person{.name, friend} includes the value of 'friend' variable
                                if let Some(value) = scope.get(var_name) {
                                    result_map.insert(var_name.clone(), value.clone());
                                }
                            }
                        }
                    }

                    Ok(Value::Map(result_map))
                }
            }
        })
    }
}
