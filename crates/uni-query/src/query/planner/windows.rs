// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The window functions of a `WITH` or `RETURN` clause.
//!
//! A clause with windows is planned as a projection of what the windows read,
//! a [`LogicalPlan::Window`] and the clause's own projection. So a window's
//! operand is an expression like any other, and a window inside a larger
//! expression is a column of the rows that expression is evaluated for:
//!
//! ```text
//! RETURN 1 + max(size(n.l)) OVER (PARTITION BY n.k)
//!
//! Project  1 + `max(__window_operand_0) OVER (PARTITION BY __window_operand_1)`
//!   Window   max(__window_operand_0) OVER (PARTITION BY __window_operand_1)
//!     Project  size(n.l) AS __window_operand_0, n.k AS __window_operand_1
//! ```
//!
//! [`refuse_misplaced`] refuses a window anywhere else.

// Rust guideline compliant

use uni_cypher::ast::WindowSpec;
use uni_cypher::visit::{Visitor, walk_clause, walk_expr, walk_return_items, walk_sort_items};

use super::required::Reads;
use super::*;

/// Whether `expr` is a window function, `f(...) OVER (...)`.
fn is_window(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::FunctionCall {
            window_spec: Some(_),
            ..
        }
    )
}

/// Whether `expr` is or contains a window function.
pub(super) fn contains_window(expr: &Expr) -> bool {
    let mut windows = Vec::new();
    collect(expr, &mut windows);
    !windows.is_empty()
}

/// Adds each window function in `expr` to `windows`, once.
fn collect(expr: &Expr, windows: &mut Vec<Expr>) {
    if is_window(expr) {
        if !windows.contains(expr) {
            windows.push(expr.clone());
        }
        return;
    }
    expr.for_each_child_in_scope(&mut |child| collect(child, windows));
}

/// The aggregates in `expr`, those that its windows read included.
///
/// The grouping computes them, and the windows run over the groups.
pub(super) fn grouped_aggregates(expr: &Expr) -> Vec<Expr> {
    let mut aggregates = extract_inner_aggregates(expr);
    // A subquery is evaluated for a row, not by the grouping.
    aggregates.retain(|aggregate| matches!(aggregate, Expr::FunctionCall { .. }));
    aggregates
}

/// Whether `expr` holds an expression with clauses or a pattern of its own.
fn holds_subquery(expr: &Expr) -> bool {
    if matches!(
        expr,
        Expr::Exists { .. }
            | Expr::CountSubquery(_)
            | Expr::CollectSubquery(_)
            | Expr::PatternComprehension { .. }
    ) {
        return true;
    }
    let mut found = false;
    expr.for_each_child(&mut |child| found = found || holds_subquery(child));
    found
}

/// Rewrites `expr` from the top, with the names bound around each part.
///
/// A part that `rewrite` answers is replaced and not looked into. Unlike
/// [`Expr::map_children_in_scope`] this enters the body of a comprehension, a
/// quantifier and a `reduce`, where the outer names it reads are.
fn rewrite_with_bound(
    expr: Expr,
    bound: &[&str],
    rewrite: &dyn Fn(&Expr, &[&str]) -> Option<Expr>,
) -> Expr {
    if let Some(rewritten) = rewrite(&expr, bound) {
        return rewritten;
    }
    let outer = |e: Box<Expr>| Box::new(rewrite_with_bound(*e, bound, rewrite));
    let inner = |e: Box<Expr>, names: &[&str]| {
        let bound: Vec<&str> = bound.iter().chain(names).copied().collect();
        Box::new(rewrite_with_bound(*e, &bound, rewrite))
    };
    match expr {
        Expr::ListComprehension {
            variable,
            list,
            where_clause,
            map_expr,
        } => Expr::ListComprehension {
            list: outer(list),
            where_clause: where_clause.map(|e| inner(e, &[&variable])),
            map_expr: inner(map_expr, &[&variable]),
            variable,
        },
        Expr::Quantifier {
            quantifier,
            variable,
            list,
            predicate,
        } => Expr::Quantifier {
            quantifier,
            list: outer(list),
            predicate: inner(predicate, &[&variable]),
            variable,
        },
        Expr::Reduce {
            accumulator,
            init,
            variable,
            list,
            expr,
        } => Expr::Reduce {
            init: outer(init),
            list: outer(list),
            expr: inner(expr, &[&accumulator, &variable]),
            accumulator,
            variable,
        },
        other => {
            other.map_children_in_scope(&mut |child| rewrite_with_bound(child, bound, rewrite))
        }
    }
}

/// Whether `expr` reads one of `names`.
fn reads_any(expr: &Expr, names: &[&str]) -> bool {
    !names.is_empty()
        && expr
            .free_variables()
            .names
            .iter()
            .any(|name| names.contains(&name.as_str()))
}

/// The grouping of a clause that aggregates.
struct Grouping {
    keys: Vec<Expr>,
    /// The columns the clause's `Aggregate` node puts out, in order.
    columns: Vec<String>,
}

/// The window functions of one clause.
pub(super) struct ClauseWindows {
    /// Each window as the clause has it, and the call the Window node runs.
    windows: Vec<(Expr, Expr)>,
    /// How many of `windows` the projection has; the rest are in `ORDER BY`.
    projected: usize,
    /// What a window reads that is no column yet, and the column it becomes.
    operands: Vec<(Expr, String)>,
    /// Set when the clause aggregates: the windows then run over the groups.
    grouping: Option<Grouping>,
}

impl ClauseWindows {
    /// Plans the windows in `projections` and `order_by`.
    ///
    /// `grouping` holds the grouping keys and the aggregates of a clause that
    /// aggregates, and `scope` the variables bound before the clause.
    ///
    /// # Errors
    ///
    /// A `SyntaxError` for a window that reads what a group has no single
    /// value of, another window, an unknown name, or a value that differs
    /// between rows where the function takes one for all.
    pub(super) fn new(
        projections: &[(Expr, Option<String>)],
        order_by: &[SortItem],
        grouping: Option<(&[Expr], &[Expr])>,
        scope: &[VariableInfo],
    ) -> Result<Self> {
        let mut written = Vec::new();
        for (expr, _) in projections {
            collect(expr, &mut written);
        }
        let projected = written.len();
        for item in order_by {
            collect(&item.expr, &mut written);
        }
        let mut planned = Self {
            windows: Vec::with_capacity(written.len()),
            projected,
            operands: Vec::new(),
            grouping: grouping.map(|(keys, aggregates)| {
                let mut columns: Vec<String> = Vec::new();
                for column in keys
                    .iter()
                    .map(Expr::to_string_repr)
                    .chain(aggregates.iter().map(aggregate_column_name))
                {
                    if !columns.contains(&column) {
                        columns.push(column);
                    }
                }
                Grouping {
                    keys: keys.to_vec(),
                    columns,
                }
            }),
        };
        for (at, window) in written.into_iter().enumerate() {
            let source = if at < projected {
                window.clone()
            } else {
                resolve_aliases(&window, projections, scope)?
            };
            let call = planned.call(source)?;
            // Only the constants of `takes_constant` are still spelled out, and
            // the text a column is named by has no parentheses.
            let column = call.to_string_repr();
            if planned
                .windows
                .iter()
                .any(|(_, other)| *other != call && other.to_string_repr() == column)
            {
                return Err(anyhow!(
                    "SyntaxError: InvalidWindowFunction - `{}` and another window function \
                     differ only in how a constant argument is computed; write its value",
                    window.to_string_repr()
                ));
            }
            planned.windows.push((window, call));
        }
        Ok(planned)
    }

    /// The call that computes `window`, reading columns and constants only.
    fn call(&mut self, window: Expr) -> Result<Expr> {
        let Expr::FunctionCall {
            name,
            args,
            distinct,
            window_spec: Some(spec),
        } = window
        else {
            unreachable!("only window functions are collected");
        };
        let args = args
            .into_iter()
            .enumerate()
            .map(|(at, arg)| {
                if takes_constant(&name, at) && reads_row(&arg) {
                    return Err(anyhow!(
                        "SyntaxError: NonConstantExpression - argument {} of the window function \
                         {name}() is one value for all rows and cannot read `{}`",
                        at + 1,
                        arg.to_string_repr()
                    ));
                }
                if takes_constant(&name, at) {
                    return Ok(arg);
                }
                self.operand(arg)
            })
            .collect::<Result<Vec<_>>>()?;
        let partition_by = spec
            .partition_by
            .into_iter()
            .map(|key| self.operand(key))
            .collect::<Result<Vec<_>>>()?;
        let order_by = spec
            .order_by
            .into_iter()
            .map(|item| {
                Ok(SortItem {
                    expr: self.operand(item.expr)?,
                    ascending: item.ascending,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Expr::FunctionCall {
            name,
            args,
            distinct,
            window_spec: Some(WindowSpec {
                partition_by,
                order_by,
            }),
        })
    }

    /// `expr` as a column or a constant, projected below the window if need be.
    fn operand(&mut self, expr: Expr) -> Result<Expr> {
        let expr = self.over_groups(expr)?;
        if matches!(
            expr,
            Expr::Variable(_) | Expr::Literal(_) | Expr::Parameter(_) | Expr::Wildcard
        ) {
            return Ok(expr);
        }
        if let Some((_, column)) = self.operands.iter().find(|(operand, _)| *operand == expr) {
            return Ok(Expr::Variable(column.clone()));
        }
        let column = format!("__window_operand_{}", self.operands.len());
        self.operands.push((expr, column.clone()));
        Ok(Expr::Variable(column))
    }

    /// `expr` over the rows of the grouping, if the clause has one.
    ///
    /// Its aggregates and grouping keys become the columns that hold them.
    fn over_groups(&self, expr: Expr) -> Result<Expr> {
        let Some(grouping) = &self.grouping else {
            return Ok(expr);
        };
        // What a subquery reads is not listed, so a name that is no key would
        // not be refused: the pattern would bind it anew.
        if holds_subquery(&expr) {
            return Err(anyhow!(
                "SyntaxError: AmbiguousAggregationExpression - a subquery or pattern \
                 comprehension cannot stand beside a window function in a clause that \
                 aggregates; compute it in a WITH before"
            ));
        }
        let expr = rewrite_with_bound(
            replace_aggregates_with_columns(&expr),
            &[],
            &|part, bound| {
                (grouping.keys.contains(part) && !reads_any(part, bound))
                    .then(|| Expr::Variable(part.to_string_repr()))
            },
        );
        let computed: Vec<String> = self.columns(0).collect();
        let free = expr.free_variables().names;
        match free
            .iter()
            .find(|name| !grouping.columns.contains(name) && !computed.contains(name))
        {
            None => Ok(expr),
            Some(name) => Err(anyhow!(
                "SyntaxError: AmbiguousAggregationExpression - `{name}` is neither a grouping \
                 key nor an aggregate of the clause, and a window function beside an \
                 aggregate runs over the groups"
            )),
        }
    }

    /// The columns the windows from the `skip`th on are computed into.
    fn columns(&self, skip: usize) -> impl Iterator<Item = String> + '_ {
        self.windows
            .iter()
            .skip(skip)
            .map(|(_, call)| call.to_string_repr())
    }

    /// The columns of the windows that only `ORDER BY` has.
    pub(super) fn order_by_columns(&self) -> impl Iterator<Item = String> + '_ {
        self.columns(self.projected)
    }

    /// `expr` with each window replaced by the column it is computed into.
    pub(super) fn replace(&self, expr: &Expr) -> Expr {
        if is_window(expr) {
            if let Some((_, call)) = self.windows.iter().find(|(written, _)| written == expr) {
                return Expr::Variable(call.to_string_repr());
            }
            return expr.clone();
        }
        if self.windows.is_empty() {
            return expr.clone();
        }
        expr.clone()
            .map_children_in_scope(&mut |child| self.replace(&child))
    }

    /// `expr`, which holds a window, over the rows of the Window node.
    ///
    /// # Errors
    ///
    /// A `SyntaxError` when the clause aggregates and `expr` also reads what a
    /// group has no single value of.
    pub(super) fn output(&self, expr: &Expr) -> Result<Expr> {
        self.over_groups(self.replace(expr))
    }

    /// `input` with the windows computed.
    ///
    /// `above` is every expression evaluated over the result.
    pub(super) fn plan<'e>(
        &self,
        input: LogicalPlan,
        above: impl IntoIterator<Item = &'e Expr>,
        scope: &[VariableInfo],
    ) -> LogicalPlan {
        if self.windows.is_empty() {
            return input;
        }
        let calls = || self.windows.iter().map(|(_, call)| call);
        let input = if self.operands.is_empty() {
            input
        } else {
            let carried: Vec<&str> = match &self.grouping {
                Some(grouping) => grouping.columns.iter().map(String::as_str).collect(),
                None => {
                    let mut reads = Reads::default();
                    reads.exprs(above);
                    reads.exprs(calls());
                    scope
                        .iter()
                        .map(|variable| variable.name.as_str())
                        .filter(|name| reads.reads(name))
                        .collect()
                }
            };
            LogicalPlan::Project {
                input: Box::new(input),
                projections: carried
                    .into_iter()
                    .map(|name| (Expr::Variable(name.to_owned()), Some(name.to_owned())))
                    .chain(
                        self.operands
                            .iter()
                            .map(|(operand, column)| (operand.clone(), Some(column.clone()))),
                    )
                    .collect(),
            }
        };
        LogicalPlan::Window {
            input: Box::new(input),
            window_exprs: calls().cloned().collect(),
        }
    }
}

/// Whether `expr` may have another value in another row.
fn reads_row(expr: &Expr) -> bool {
    let free = expr.free_variables();
    !free.complete || !free.names.is_empty()
}

/// Whether the argument at `at` of the window function `name` is a constant.
fn takes_constant(name: &str, at: usize) -> bool {
    match name.to_ascii_lowercase().as_str() {
        "lag" | "lead" | "nth_value" => at > 0,
        "ntile" => true,
        _ => false,
    }
}

/// `window`, of an `ORDER BY`, with the clause's aliases replaced by what they
/// name: a window is computed before the projection.
fn resolve_aliases(
    window: &Expr,
    projections: &[(Expr, Option<String>)],
    scope: &[VariableInfo],
) -> Result<Expr> {
    // An alias that spells its own expression changes nothing.
    let renamed = || {
        projections.iter().filter_map(|(source, alias)| {
            let alias = alias.as_deref()?;
            (source.to_string_repr() != alias).then_some((alias, source))
        })
    };
    if holds_subquery(window) {
        let mut reads = Reads::default();
        reads.exprs([window]);
        if let Some((alias, _)) = renamed().find(|(alias, _)| reads.reads(alias)) {
            return Err(anyhow!(
                "SyntaxError: InvalidWindowFunction - a subquery in a window function of ORDER \
                 BY cannot read the alias `{alias}`; order by a window function of the projection"
            ));
        }
    }
    let resolved = rewrite_with_bound(window.clone(), &[], &|part, bound| match part {
        Expr::Variable(name) if !bound.contains(&name.as_str()) => renamed()
            .find(|(alias, source)| *alias == name.as_str() && !reads_any(source, bound))
            .map(|(_, source)| source.clone()),
        _ => None,
    });
    let mut nested = Vec::new();
    resolved.for_each_child(&mut |part| collect(part, &mut nested));
    if let Some(Expr::FunctionCall { name, .. }) = nested.first() {
        return Err(misplaced(name, "inside another window function"));
    }
    validate_expression_variables(&resolved, scope)?;
    Ok(resolved)
}

/// Refuses a window left in the `ORDER BY` after a `DISTINCT`.
///
/// # Errors
///
/// `SyntaxError: InvalidWindowFunction`, naming the window function.
pub(super) fn refuse_after_distinct(order_by: &[SortItem]) -> Result<()> {
    let mut left = Vec::new();
    for item in order_by {
        collect(&item.expr, &mut left);
    }
    match left.first() {
        Some(Expr::FunctionCall { name, .. }) => Err(misplaced(
            name,
            "in the ORDER BY after a DISTINCT unless the projection has it too",
        )),
        _ => Ok(()),
    }
}

fn misplaced(name: &str, place: &str) -> anyhow::Error {
    anyhow!(
        "SyntaxError: InvalidWindowFunction - the window function {name}() cannot stand {place}; \
         compute it in a WITH and use its alias"
    )
}

/// Refuses a window function where none can be computed.
///
/// A window runs over the rows of a `WITH` or `RETURN`, so it stands in the
/// items or the `ORDER BY` of one, and there not inside an aggregate, another
/// window or the body of a comprehension.
///
/// # Errors
///
/// `SyntaxError: InvalidWindowFunction`, naming the first one out of place.
pub(super) fn refuse_misplaced(query: &Query) -> Result<()> {
    let mut placement = Placement {
        place: OUTSIDE,
        refused: None,
    };
    placement.visit_query(query);
    placement.refused.map_or(Ok(()), Err)
}

const OUTSIDE: &str = "outside the items and the ORDER BY of RETURN and WITH";

struct Placement {
    /// Where an expression that is visited stands.
    place: &'static str,
    refused: Option<anyhow::Error>,
}

impl Placement {
    fn at(&mut self, place: &'static str, visit: impl FnOnce(&mut Self)) {
        let outer = std::mem::replace(&mut self.place, place);
        visit(self);
        self.place = outer;
    }

    /// Visits an expression of a projection, where a window may stand.
    fn projected(&mut self, expr: &Expr) {
        match expr {
            Expr::FunctionCall {
                window_spec: Some(_),
                ..
            } => self.at("inside another window function", |v| walk_expr(v, expr)),
            Expr::FunctionCall { name, .. } if is_aggregate_function_name(name) => {
                self.at("inside an aggregate", |v| walk_expr(v, expr));
            }
            Expr::ListComprehension {
                list,
                where_clause,
                map_expr,
                ..
            } => {
                self.projected(list);
                self.body(where_clause.iter().chain([map_expr]).map(|e| &**e));
            }
            Expr::Quantifier {
                list, predicate, ..
            } => {
                self.projected(list);
                self.body([&**predicate]);
            }
            Expr::Reduce {
                init, list, expr, ..
            } => {
                self.projected(init);
                self.projected(list);
                self.body([&**expr]);
            }
            Expr::PatternComprehension { .. } => self.body([expr]),
            Expr::Exists { .. } | Expr::CountSubquery(_) | Expr::CollectSubquery(_) => {
                walk_expr(self, expr);
            }
            other => other.for_each_child(&mut |child| self.projected(child)),
        }
    }

    fn body<'e>(&mut self, exprs: impl IntoIterator<Item = &'e Expr>) {
        self.at("in the body of a comprehension", |v| {
            for expr in exprs {
                v.visit_expr(expr);
            }
        });
    }

    fn projection(&mut self, items: &[ReturnItem], order_by: Option<&[SortItem]>) {
        /// Hands each expression of a projection to [`Placement::projected`].
        struct Items<'p>(&'p mut Placement);
        impl Visitor for Items<'_> {
            fn visit_expr(&mut self, expr: &Expr) {
                self.0.projected(expr);
            }
        }
        let mut items_of = Items(self);
        walk_return_items(&mut items_of, items);
        walk_sort_items(&mut items_of, order_by);
    }
}

impl Visitor for Placement {
    fn visit_clause(&mut self, clause: &Clause) {
        self.at(OUTSIDE, |v| match clause {
            Clause::With(with) => {
                v.projection(&with.items, with.order_by.as_deref());
                for expr in [&with.skip, &with.limit, &with.where_clause]
                    .into_iter()
                    .flatten()
                {
                    v.visit_expr(expr);
                }
            }
            Clause::Return(ret) => {
                v.projection(&ret.items, ret.order_by.as_deref());
                for expr in [&ret.skip, &ret.limit].into_iter().flatten() {
                    v.visit_expr(expr);
                }
            }
            other => walk_clause(v, other),
        });
    }

    /// Visits an expression where no window may stand.
    fn visit_expr(&mut self, expr: &Expr) {
        if let Expr::FunctionCall {
            name,
            window_spec: Some(_),
            ..
        } = expr
            && self.refused.is_none()
        {
            self.refused = Some(misplaced(name, self.place));
        }
        walk_expr(self, expr);
    }
}
