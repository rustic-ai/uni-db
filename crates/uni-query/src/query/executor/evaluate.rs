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
//!
//! The walk is its own, as it waits for storage and runs subqueries. What a
//! node of an expression is worth, given its children, is for
//! [`uni_query_functions::row_eval::node`] to say, as in every other walk.

// Rust guideline compliant

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use uni_common::datetime::instant_of;
use uni_common::{Edge, Node, Params, Value};
use uni_cypher::ast::{BinaryOp, Expr, MapProjectionItem, Query};
use uni_cypher::visit::{Mentions, may_read};
use uni_query_functions::functions;
use uni_query_functions::row_eval::node;
use uni_store::QueryContext;
use uni_store::runtime::property_manager::PropertyManager;

use super::core::Executor;
use crate::query::df_graph::expr_compiler::{comprehension_query, pattern_naming_path};
use crate::query::expr_eval::{eval_binary_op, eval_in_op, eval_unary_op};

/// Loads the properties of a node or relationship that carries none.
///
/// The fallback for a pushdown that bound only the identity. An ephemeral
/// entity (`uni.create.vNode` / `vEdge`) has no stored row: whatever it
/// carries is all there is. Any other value is left alone, a map included:
/// what its keys spell names nothing.
async fn hydrate_entity_if_needed(
    val: &mut Cow<'_, Value>,
    prop_manager: &PropertyManager,
    ctx: Option<&QueryContext>,
) -> Result<()> {
    let stored = match &**val {
        Value::Node(node) if node.properties.is_empty() && !node.vid.is_ephemeral() => {
            prop_manager
                .get_all_vertex_props_with_ctx(node.vid, ctx)
                .await?
        }
        Value::Edge(edge) if edge.properties.is_empty() && !edge.eid.is_ephemeral() => {
            prop_manager
                .get_all_edge_props_with_ctx(edge.eid, ctx)
                .await?
        }
        _ => None,
    };
    let Some(stored) = stored.filter(|props| !props.is_empty()) else {
        return Ok(());
    };
    if let Value::Node(Node { properties, .. }) | Value::Edge(Edge { properties, .. }) =
        val.to_mut()
    {
        properties.extend(stored.into_iter().filter(|(_, v)| !v.is_null()));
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

    /// Whether a loop variable takes over a name that `expr` reads.
    ///
    /// The row's column for `expr` was then computed from another variable of
    /// the name. A variable is not asked about: [`Self::get`] tells them apart.
    fn rebinds_in(&self, expr: &Expr) -> bool {
        if self.local.is_none() || matches!(expr, Expr::Variable(_)) {
            return false;
        }
        let names: Vec<&str> = self.locals().map(|local| local.name).collect();
        may_read(expr, &names)
    }

    /// Whether `column` is one of a variable whose name a loop variable took.
    fn is_hidden(&self, column: &str) -> bool {
        self.locals().any(|local| {
            column
                .strip_prefix(local.name)
                .is_some_and(|rest| rest.starts_with('.'))
        })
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
    /// A column belongs to the variable before its first dot. The planner's own
    /// columns (`_anon_0._vid`, `_hop_count`) stay behind, as `query` has its
    /// own of the same names; only the ends of a relationship, which
    /// `startNode(r)` in `query` looks up, are passed on unasked. The columns of
    /// a variable whose name a loop variable took stay behind too, those among
    /// `params` included: `n.g` in `query` would read them.
    ///
    /// # Errors
    ///
    /// When a pattern of `query` names a value that is not the node or
    /// relationship it is used as.
    fn for_subquery(&self, query: &Query, params: &Params) -> Result<(Vec<String>, Params)> {
        let read = Mentions::of_query(query);
        let named = |name: &str| {
            read.names().contains(name)
                || (read.everything() && !crate::query::scope::is_made_up(name))
        };
        let wanted = |column: &str| {
            column.starts_with("_endpoint.")
                || named(column)
                || column
                    .match_indices('.')
                    .any(|(dot, _)| named(&column[..dot]))
        };
        let mut sub_params = params.clone();
        sub_params.retain(|name| !self.is_hidden(name));
        sub_params.extend(
            self.row
                .iter()
                .filter(|(column, _)| wanted(column) && !self.is_hidden(column))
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
        names.retain(|name| {
            (wanted(name) && !self.is_hidden(name)) || self.locals().any(|local| local.name == name)
        });
        let used = crate::query::scope::pattern_variables(query);
        for name in names.iter().filter(|name| used.contains(*name)) {
            if let Some(value) = self.get(name) {
                crate::query::scope::check_outer_value(query, name, value)?;
            }
        }
        Ok((names, sub_params))
    }
}

/// The error for a `COLLECT` body that does not return exactly one column.
///
/// openCypher requires one; anything else is a query error rather than an
/// arbitrary pick.
fn not_one_column(got: usize) -> anyhow::Error {
    anyhow!("COLLECT {{ … }} must return exactly one column, got {got}")
}

impl Executor {
    /// The name of the relationship type `id`.
    pub(super) fn edge_type_name(&self, id: u32) -> Option<String> {
        self.storage
            .schema_manager()
            .edge_type_name_by_id_unified(id)
    }

    /// The function `name` where it is not built in: a plugin scalar, of the
    /// session's registry before the instance's, or a custom function.
    pub(super) fn other_function(&self, name: &str, args: &[&Value]) -> Option<Result<Value>> {
        let instance = self
            .procedure_registry
            .as_ref()
            .and_then(|pr| pr.plugin_registry());
        if let Some(entry) =
            crate::query::df_udfs_plugin::find_plugin_scalar(instance.as_ref(), name)
        {
            return Some(crate::query::df_udfs_plugin::invoke_plugin_scalar_row(
                &entry, name, args,
            ));
        }
        let custom = self.custom_function_registry.as_deref()?.get(name)?;
        let args: Vec<Value> = args.iter().map(|&arg| arg.clone()).collect();
        Some(custom(&args).map_err(|e| anyhow!("{e}")))
    }

    /// The property `name` of `entity`, a node or a relationship that does not
    /// carry it, from storage. Null for any other value.
    async fn stored_property(
        entity: &Value,
        name: &str,
        prop_manager: &PropertyManager,
        ctx: Option<&QueryContext>,
    ) -> Result<Value> {
        match entity {
            Value::Node(node) => {
                prop_manager
                    .get_vertex_prop_with_ctx(node.vid, name, ctx)
                    .await
            }
            Value::Edge(edge) => prop_manager.get_edge_prop(edge.eid, name, ctx).await,
            _ => Ok(Value::Null),
        }
    }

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
                && let Some(val) = scope.get(&expr.column_name())
                && !scope.rebinds_in(expr)
            {
                return Ok(Cow::Borrowed(val));
            }

            match expr {
                Expr::Variable(name) => {
                    if let Some(val) = scope.get(name) {
                        Ok(Cow::Borrowed(val))
                    } else if let Some(vid) = scope.get(&format!("{name}._vid")) {
                        // A scan need not materialize "d": its columns say which
                        // node it is, and a property is fetched from storage.
                        if vid.is_null() {
                            return Ok(Cow::Borrowed(vid));
                        }
                        Ok(Cow::Owned(
                            crate::query::df_graph::mutation_common::flattened_value(
                                scope.row, name,
                            ),
                        ))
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
                    // A loop variable `d` is another `d` than the one of the column.
                    if let Expr::Variable(var_name) = var_expr.as_ref()
                        && !scope.locals().any(|local| local.name == var_name)
                    {
                        let flat_key = format!("{}.{}", var_name, prop_name);
                        if let Some(val) = scope.get(&flat_key) {
                            return Ok(Cow::Borrowed(val));
                        }
                    }

                    let base_val = this
                        .eval(var_expr, scope, prop_manager, params, ctx)
                        .await?;

                    match node::property(&base_val, prop_name)? {
                        Some(value) => Ok(value),
                        None => Self::stored_property(&base_val, prop_name, prop_manager, ctx)
                            .await
                            .map(Cow::Owned),
                    }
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

                    if let Some(value) = node::index(&arr_val, &idx_val)? {
                        return Ok(value);
                    }
                    // Only a name finds something a value may not carry.
                    let name = idx_val.as_str().unwrap_or_default();
                    Self::stored_property(&arr_val, name, prop_manager, ctx)
                        .await
                        .map(Cow::Owned)
                }
                Expr::Case {
                    expr,
                    when_then,
                    else_expr,
                } => {
                    let operand = match expr {
                        Some(e) => Some(this.eval(e, scope, prop_manager, params, ctx).await?),
                        None => None,
                    };
                    for (w, t) in when_then {
                        let when = this.eval(w, scope, prop_manager, params, ctx).await?;
                        if node::is_chosen(operand.as_deref(), &when)? {
                            return this.eval(t, scope, prop_manager, params, ctx).await;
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

    /// The single column that `query`, the body of a `COLLECT` or of a pattern
    /// comprehension, returns for the row in `scope`.
    ///
    /// The body is planned with the row's variables in scope, so that a
    /// correlated reference resolves.
    async fn collect(
        &self,
        query: &Query,
        scope: Scope<'_>,
        prop_manager: &PropertyManager,
        params: &Params,
    ) -> Result<Value> {
        let planner = self.subquery_planner();
        let (vars_in_scope, sub_params) = scope.for_subquery(query, params)?;
        let plan = planner
            .plan_with_scope(query.clone(), vars_in_scope)
            .map_err(|e| {
                crate::typed_error::anyhow_with(format!("COLLECT subquery planning failed: {e}"), e)
            })?;

        // The rows also hold helper columns of the elements they return
        // (`q._vid`), so the plan says which column the body names.
        let column = match crate::query::planner::projection_columns(&plan) {
            Some(columns) => match <[String; 1]>::try_from(columns) {
                Ok([column]) => Some(column),
                Err(columns) => return Err(not_one_column(columns.len())),
            },
            None => None,
        };

        let results = self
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
            let value = match &column {
                Some(column) => result_row.remove(column).ok_or_else(|| {
                    anyhow!("the body of COLLECT {{ … }} gave no column `{column}`")
                })?,
                None if result_row.len() == 1 => {
                    result_row.into_values().next().expect("one column")
                }
                None => return Err(not_one_column(result_row.len())),
            };
            collected.push(value);
        }
        Ok(Value::List(collected))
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
                Expr::PatternComprehension {
                    path_variable,
                    pattern,
                    where_clause,
                    map_expr,
                } => {
                    let pattern = pattern_naming_path(pattern, path_variable.as_deref());
                    let query = comprehension_query(pattern, where_clause.as_deref(), map_expr);
                    this.collect(&query, scope, prop_manager, params).await
                }
                Expr::CollectSubquery(query) => {
                    this.collect(query, scope, prop_manager, params).await
                }
                Expr::ArraySlice { array, start, end } => {
                    let container = this.eval(array, scope, prop_manager, params, ctx).await?;
                    let start = match start {
                        Some(e) => Some(this.eval(e, scope, prop_manager, params, ctx).await?),
                        None => None,
                    };
                    let end = match end {
                        Some(e) => Some(this.eval(e, scope, prop_manager, params, ctx).await?),
                        None => None,
                    };
                    node::slice(&container, start.as_deref(), end.as_deref())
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
                    let (vars_in_scope, sub_params) = scope.for_subquery(query, params)?;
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

                    let (vars_in_scope, sub_params) = scope.for_subquery(query, params)?;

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
                    let list_val = this.eval(list, scope, prop_manager, params, ctx).await?;
                    let Some(items) = node::elements(&list_val, "a quantifier")? else {
                        return Ok(Value::Null);
                    };
                    let mut tally = node::Tally::default();
                    for item in items.iter() {
                        let local = scope.bind(variable, item);
                        let inner = scope.with(&local);
                        let verdict = this
                            .eval(predicate, inner, prop_manager, params, ctx)
                            .await?;
                        tally.add(&verdict)?;
                        if let Some(decided) = tally.decided(*quantifier) {
                            return Ok(Value::Bool(decided));
                        }
                    }
                    Ok(tally.answer(*quantifier))
                }
                Expr::ListComprehension {
                    variable,
                    list,
                    where_clause,
                    map_expr,
                } => {
                    let list_val = this.eval(list, scope, prop_manager, params, ctx).await?;
                    let Some(items) = node::elements(&list_val, "a list comprehension")? else {
                        return Ok(Value::Null);
                    };

                    // Collect mapped values
                    let mut results = Vec::new();
                    for item in items.iter() {
                        let local = scope.bind(variable, item);
                        let inner = scope.with(&local);

                        // Apply WHERE filter if present
                        if let Some(predicate) = where_clause {
                            let pred_result = this
                                .eval(predicate, inner, prop_manager, params, ctx)
                                .await?;

                            // Skip items that don't match the filter
                            if !node::holds(&pred_result)? {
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
                    match op {
                        BinaryOp::And | BinaryOp::Or => {
                            let l_val = this.eval(left, scope, prop_manager, params, ctx).await?;
                            if let Some(decided) = node::decided(*op, &l_val) {
                                return Ok(decided);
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
                    eval_unary_op(op, &val)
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
                Expr::Wildcard => Err(anyhow!("`*` is not a value")),
                Expr::FunctionCall { name, args, .. } => {
                    functions::check_arity(name, args.len())?;
                    // The nodes a relationship connects are in the row, not in
                    // its value.
                    let start = name.eq_ignore_ascii_case("startNode");
                    if start || name.eq_ignore_ascii_case("endNode") {
                        let relationship = this
                            .eval(&args[0], scope, prop_manager, params, ctx)
                            .await?;
                        // A map the user spelled like one is none: its endpoint
                        // would be read from storage by an id they made up.
                        if matches!(&*relationship, Value::Map(_))
                            && !node::is_absent(&relationship)
                        {
                            return Err(anyhow!(
                                "TypeError: InvalidArgumentValue - {name}() requires a \
                                 relationship argument, got map"
                            ));
                        }
                        return Ok(node::endpoint(&relationship, start)?
                            .map_or(Value::Null, |vid| Self::find_node_by_vid(scope, vid)));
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

                    // Special case: uni.validAt handles node fetching
                    if name.eq_ignore_ascii_case("uni.temporal.validAt")
                        || name.eq_ignore_ascii_case("uni.validAt")
                        || name.eq_ignore_ascii_case("validAt")
                    {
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

                        let query_time = instant_of(&time_val).map_err(|e| {
                            anyhow!("time argument must be a datetime value or string: {e}")
                        })?;

                        // Fetch temporal property values - supports both vertices and edges
                        let valid_from_val: Option<Value> =
                            if let Value::Node(Node { vid, .. }) = &*node_val {
                                Some(
                                    prop_manager
                                        .get_vertex_prop_with_ctx(*vid, &start_prop, ctx)
                                        .await?,
                                )
                            } else if let Value::Edge(Edge { eid, .. }) = &*node_val {
                                Some(prop_manager.get_edge_prop(*eid, &start_prop, ctx).await?)
                            } else if let Value::Map(map) = &*node_val {
                                // Inline object - property embedded directly.
                                map.get(&start_prop).cloned()
                            } else {
                                return Ok(Value::Bool(false));
                            };

                        let valid_from = match valid_from_val {
                            Some(ref v) => match instant_of(v) {
                                Ok(dt) => dt,
                                Err(_) if v.is_null() => return Ok(Value::Bool(false)),
                                Err(_) => {
                                    return Err(anyhow!(
                                        "Property {} must be a datetime value or string",
                                        start_prop
                                    ));
                                }
                            },
                            None => return Ok(Value::Bool(false)),
                        };

                        let valid_to_val: Option<Value> =
                            if let Value::Node(Node { vid, .. }) = &*node_val {
                                Some(
                                    prop_manager
                                        .get_vertex_prop_with_ctx(*vid, &end_prop, ctx)
                                        .await?,
                                )
                            } else if let Value::Edge(Edge { eid, .. }) = &*node_val {
                                Some(prop_manager.get_edge_prop(*eid, &end_prop, ctx).await?)
                            } else if let Value::Map(map) = &*node_val {
                                // Inline object - property embedded directly.
                                map.get(&end_prop).cloned()
                            } else {
                                return Ok(Value::Bool(false));
                            };

                        let valid_to = match valid_to_val {
                            Some(ref v) => match instant_of(v) {
                                Ok(dt) => Some(dt),
                                Err(_) if v.is_null() => None,
                                Err(_) => {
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

                        // A pushdown may have bound only the identity, and a
                        // function reads the argument's properties.
                        hydrate_entity_if_needed(&mut val, prop_manager, ctx).await?;

                        evaluated_args.push(val);
                    }
                    let evaluated_args: Vec<&Value> =
                        evaluated_args.iter().map(|arg| &**arg).collect();
                    if let Some(type_name) =
                        node::type_by_id(name, &evaluated_args, |id| this.edge_type_name(id))
                    {
                        return Ok(type_name);
                    }
                    uni_query_functions::expr_eval::eval_scalar_function_with(
                        name,
                        &evaluated_args,
                        None,
                        &|name: &str, args: &[&Value]| this.other_function(name, args),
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

                    let Some(items) = node::elements(&list_val, "reduce()")? else {
                        return Ok(Value::Null);
                    };
                    for (step, item) in items.iter().enumerate() {
                        node::check_step(step, &acc)?;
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
                    Ok(node::has_labels(&val, labels, |id| this.edge_type_name(id)))
                }

                Expr::MapProjection { base, items } => {
                    let mut base = this.eval(base, scope, prop_manager, params, ctx).await?;
                    if node::is_absent(&base) {
                        return Ok(Value::Null);
                    }
                    if items.contains(&MapProjectionItem::AllProperties) {
                        hydrate_entity_if_needed(&mut base, prop_manager, ctx).await?;
                    }
                    let mut result_map = HashMap::new();
                    for item in items {
                        match item {
                            MapProjectionItem::Property(prop) => {
                                let value = match node::property(&base, prop)? {
                                    Some(value) => value.into_owned(),
                                    None => {
                                        Self::stored_property(&base, prop, prop_manager, ctx)
                                            .await?
                                    }
                                };
                                result_map.insert(prop.clone(), value);
                            }
                            MapProjectionItem::AllProperties => {
                                result_map.extend(node::properties(&base)?);
                            }
                            MapProjectionItem::LiteralEntry(key, expr) => {
                                let value =
                                    this.eval(expr, scope, prop_manager, params, ctx).await?;
                                result_map.insert(key.clone(), value.into_owned());
                            }
                            MapProjectionItem::Variable(name) => {
                                let value = scope.get(name).cloned().unwrap_or(Value::Null);
                                result_map.insert(name.clone(), value);
                            }
                        }
                    }

                    Ok(Value::Map(result_map))
                }
            }
        })
    }
}
