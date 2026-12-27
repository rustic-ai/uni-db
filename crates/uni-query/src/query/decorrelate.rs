// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Subquery decorrelation: a correlated subquery planned once, as a join.
//!
//! A correlated `EXISTS {}`, `COUNT {}`, `COLLECT {}` or `CALL { WITH … }` is
//! evaluated by default once per outer row: the body is planned and executed
//! again for every row (`ExistsExecExpr`, `GraphApplyExec`), so a query over N
//! outer rows builds N + 1 physical plans (#360).
//!
//! This pass rewrites the bodies whose answer for a row depends on that row
//! only through equality keys. The body is planned once with its
//! correlation removed — every outer node it names becomes a fresh variable —
//! and returns, per body row, the key values the outer row would have had to
//! match. [`LogicalPlan::SubqueryJoin`] then joins the outer rows to the body
//! rows on those keys and aggregates per outer row: a row exists (semi/anti
//! join), a count, or a list. Physically that is `SubqueryJoinExec`.
//!
//! # Which bodies, and why exactly those
//!
//! A body is accepted when it is one non-optional `MATCH` (plus, for
//! `COLLECT`, a plain `RETURN` of one value) such that:
//!
//! - every outer variable it names in its pattern is a node, named bare —
//!   `(i)`, never `(i:L)` or `(i {p: 1})`. Binding a pattern node to a fixed
//!   node is an equality on its identity and nothing else, so the bound body's
//!   rows for `i` are exactly the free body's rows whose fresh node has `i`'s
//!   identity. A label or property on `i` would be read from storage once `i`
//!   is free, where the bound body reads the outer row's columns; the two can
//!   differ inside a statement that wrote `i` first;
//! - every `WHERE` conjunct reads body variables only, or is an equality
//!   between an expression of body variables and one of outer variables (a
//!   join key);
//! - no relationship of the pattern is variable-length, no path is named, and
//!   nothing in it is an outer relationship or a quantified sub-pattern;
//! - the outer input contains no write, so storage and the outer row agree.
//!
//! The body keeps every edge filter, endpoint label and property map it had,
//! and runs in the statement's own context, so it sees the same L0 buffers
//! and transaction-local writes as the per-row path did.
//!
//! Everything else is declined with a reason (see [`Decline`]) and keeps the
//! per-row path. A decline found only at physical planning (a join key whose
//! two sides have different types) falls back the same way: the
//! [`SubqueryJoinSpec::fallback`] is the original per-row evaluation.
//!
//! An uncorrelated-node `EXISTS` (plain-node body tied to the outer row by its
//! `WHERE` alone) is left to `try_plan_exists_as_join`, which already plans it
//! as a join with an arbitrary join condition; this pass does not report it.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};

use uni_cypher::ast::{
    BinaryOp, Clause, Expr, MatchClause, Pattern, PatternElement, Query, ReturnClause, ReturnItem,
    Statement,
};

use super::df_expr::VariableKind;
use super::df_graph::expr_compiler::free_variables;
use super::diagnostics::Decline;
use super::planner::LogicalPlan;

/// One subquery planned as a join of the outer rows with its body.
#[derive(Debug, Clone)]
pub struct SubqueryJoinSpec {
    /// Which subquery form this was, for display.
    pub form: SubqueryForm,
    /// The decorrelated body: one `MATCH` with no outer reference, returning
    /// the key columns and value columns named below.
    pub body: Query,
    /// Equality keys, outer expression against body column.
    pub keys: Vec<JoinKey>,
    /// What each outer row receives.
    pub outputs: Vec<SubqueryOutput>,
    /// How to answer the subquery per row when physical planning declines.
    pub fallback: SubqueryFallback,
}

/// A subquery form, for display and reason codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryForm {
    /// `EXISTS { … }`.
    Exists,
    /// `COUNT { … }`.
    Count,
    /// `COLLECT { … }`.
    Collect,
    /// `CALL { WITH … RETURN aggregates }`.
    Call,
}

/// One equality between the outer row and a body row.
#[derive(Debug, Clone)]
pub struct JoinKey {
    /// Evaluated on the outer row.
    pub outer: Expr,
    /// The body column holding the value it must equal.
    pub body_column: String,
}

/// One column the join appends to every outer row.
#[derive(Debug, Clone)]
pub struct SubqueryOutput {
    /// The appended column's name.
    pub column: String,
    /// How matched body rows are folded into the value.
    pub aggregate: SubqueryAggregate,
    /// The body column folded, for the aggregates that read one.
    pub value_column: Option<String>,
}

/// How the body rows that match one outer row become its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubqueryAggregate {
    /// `true` when at least one row matched, never NULL.
    Exists,
    /// The number of matched rows.
    CountRows,
    /// The number of matched rows whose value is not NULL (`count(x)`).
    CountNonNull,
    /// The values of the matched rows, as a list. `skip_nulls` drops NULLs,
    /// as the `collect()` aggregate does; `COLLECT {}` keeps every row.
    Collect {
        /// Whether NULL values are dropped.
        skip_nulls: bool,
    },
}

/// The per-row evaluation a declined join falls back to.
#[derive(Debug, Clone)]
pub enum SubqueryFallback {
    /// Compute each named column with its original subquery expression.
    Expressions(Vec<(String, Expr)>),
    /// Run the original `CALL {}` body per row (`GraphApplyExec`).
    Call(Box<LogicalPlan>),
}

static ENABLED: AtomicBool = AtomicBool::new(true);
static ENV_READ: std::sync::Once = std::sync::Once::new();

/// Whether the pass runs. On unless `UNI_DECORRELATE=0` or switched off by
/// [`set_subquery_decorrelation`].
fn enabled() -> bool {
    ENV_READ.call_once(|| {
        if std::env::var("UNI_DECORRELATE").is_ok_and(|v| v == "0") {
            ENABLED.store(false, Ordering::Relaxed);
        }
    });
    ENABLED.load(Ordering::Relaxed)
}

/// Turns subquery decorrelation on or off for the process; returns the
/// previous setting.
///
/// A switch for differential tests that compare a decorrelated plan with the
/// per-row evaluation of the same statement. Both must give the same answer,
/// so flipping it changes plan shapes and counters, never results.
#[doc(hidden)]
pub fn set_subquery_decorrelation(enabled_now: bool) -> bool {
    let _ = enabled();
    ENABLED.swap(enabled_now, Ordering::Relaxed)
}

/// Rewrites every accepted subquery in `plan` into a
/// [`LogicalPlan::SubqueryJoin`], reporting every decline to `sink`.
pub(crate) fn decorrelate(plan: LogicalPlan, sink: &mut dyn FnMut(Decline)) -> LogicalPlan {
    if !enabled() {
        return plan;
    }
    let mut pass = Pass { next: 0, sink };
    pass.rewrite(plan)
}

struct Pass<'s> {
    next: usize,
    sink: &'s mut dyn FnMut(Decline),
}

/// The outer row as a subquery sees it.
struct Outer {
    kinds: HashMap<String, VariableKind>,
    vars: HashSet<String>,
    writes: bool,
}

impl Outer {
    fn of(input: &LogicalPlan) -> Self {
        let mut kinds = HashMap::new();
        crate::query::df_planner::collect_variable_kinds(input, &mut kinds);
        Self {
            kinds,
            vars: crate::query::df_planner::collect_plan_variables(input),
            writes: input.contains_writes(),
        }
    }

    fn binds(&self, name: &str) -> bool {
        self.vars.contains(name) || self.kinds.contains_key(name)
    }
}

/// A body accepted for decorrelation, before columns are assigned.
struct Accepted {
    body: Query,
    keys: Vec<JoinKey>,
    outputs: Vec<SubqueryOutput>,
}

impl Pass<'_> {
    fn rewrite(&mut self, plan: LogicalPlan) -> LogicalPlan {
        let plan = plan.map_children(|child| self.rewrite(child));
        // Each subquery asks for all the variables below it. A statement out
        // of time keeps its plan, and planning refuses it at its next node.
        if uni_common::statement_limits::check().is_err() {
            return plan;
        }
        match plan {
            LogicalPlan::Filter {
                input,
                predicate,
                optional_variables,
            } => {
                if !optional_variables.is_empty() {
                    if holds_subquery(&predicate) {
                        (self.sink)(Decline::new("decorrelate.optional_filter"));
                    }
                    return LogicalPlan::Filter {
                        input,
                        predicate,
                        optional_variables,
                    };
                }
                let outer = Outer::of(&input);
                let (plain, correlated): (Vec<Expr>, Vec<Expr>) = split_conjuncts(predicate)
                    .into_iter()
                    .partition(|c| !holds_subquery(c));
                if correlated.is_empty() {
                    return LogicalPlan::Filter {
                        input,
                        predicate: and_all(plain).expect("a filter has a conjunct"),
                        optional_variables,
                    };
                }
                let mut specs = Vec::new();
                let correlated: Vec<Expr> = correlated
                    .into_iter()
                    .map(|c| self.hoist(c, &outer, &mut specs, &[]))
                    .collect();
                if specs.is_empty() {
                    let mut all = plain;
                    all.extend(correlated);
                    return LogicalPlan::Filter {
                        input,
                        predicate: and_all(all).expect("a filter has a conjunct"),
                        optional_variables,
                    };
                }
                // Conjuncts without a subquery stay below the join, where a
                // scan can still take them, and shrink what is joined.
                let below = match and_all(plain) {
                    Some(p) => Box::new(LogicalPlan::Filter {
                        input,
                        predicate: p,
                        optional_variables: HashSet::new(),
                    }),
                    None => input,
                };
                LogicalPlan::Filter {
                    input: Box::new(wrap(*below, specs)),
                    predicate: and_all(correlated).expect("a subquery conjunct"),
                    optional_variables,
                }
            }
            LogicalPlan::Project { input, projections } => {
                if !projections.iter().any(|(e, _)| holds_subquery(e)) {
                    return LogicalPlan::Project { input, projections };
                }
                // `RETURN … ORDER BY … LIMIT` plans as Project over Limit over
                // Sort, and the sort resolves the projection's aliases through
                // that chain (`plan_internal_with_aliases`). The join goes
                // beneath the chain so an alias still names a column there.
                let bottom = sort_chain_bottom(&input);
                let outer = Outer::of(bottom);
                let existing = joined_subqueries(bottom);
                let mut specs = Vec::new();
                let projections: Vec<(Expr, Option<String>)> = projections
                    .into_iter()
                    .map(|(e, alias)| (self.hoist(e, &outer, &mut specs, &existing), alias))
                    .collect();
                if specs.is_empty() {
                    return LogicalPlan::Project { input, projections };
                }
                LogicalPlan::Project {
                    input: Box::new(insert_below_sort_chain(*input, specs)),
                    projections,
                }
            }
            // An `ORDER BY` on a subquery (the planner inlines a projected
            // subquery's alias into the sort): the join goes beneath the sort.
            LogicalPlan::Sort { input, order_by } => {
                if !order_by.iter().any(|s| holds_subquery(&s.expr)) {
                    return LogicalPlan::Sort { input, order_by };
                }
                let outer = Outer::of(&input);
                let mut specs = Vec::new();
                let order_by = order_by
                    .into_iter()
                    .map(|mut item| {
                        item.expr = self.hoist(item.expr, &outer, &mut specs, &[]);
                        item
                    })
                    .collect();
                LogicalPlan::Sort {
                    input: Box::new(wrap(*input, specs)),
                    order_by,
                }
            }
            LogicalPlan::Aggregate {
                input,
                group_by,
                aggregates,
            } => {
                if group_by.iter().chain(&aggregates).any(holds_subquery) {
                    (self.sink)(Decline::new("decorrelate.position"));
                }
                LogicalPlan::Aggregate {
                    input,
                    group_by,
                    aggregates,
                }
            }
            LogicalPlan::SubqueryCall {
                input,
                subquery,
                source: Some(source),
            } => {
                let outer = Outer::of(&input);
                match self.analyze_call(&source, &outer) {
                    Ok(accepted) => {
                        let spec = SubqueryJoinSpec {
                            form: SubqueryForm::Call,
                            body: accepted.body,
                            keys: accepted.keys,
                            outputs: accepted.outputs,
                            fallback: SubqueryFallback::Call(subquery),
                        };
                        LogicalPlan::SubqueryJoin {
                            input,
                            spec: Box::new(spec),
                        }
                    }
                    Err(decline) => {
                        (self.sink)(decline);
                        LogicalPlan::SubqueryCall {
                            input,
                            subquery,
                            source: Some(source),
                        }
                    }
                }
            }
            other => other,
        }
    }

    /// Replaces each accepted subquery in `expr` with a column reference and
    /// records its join in `specs`. Descends only through positions in the
    /// enclosing scope, never into a comprehension's body.
    fn hoist(
        &mut self,
        expr: Expr,
        outer: &Outer,
        specs: &mut Vec<SubqueryJoinSpec>,
        existing: &[(Expr, String)],
    ) -> Expr {
        // The same subquery already joined beneath (an `ORDER BY` that
        // repeats a projected subquery): read its column.
        if let Some((_, column)) = existing.iter().find(|(e, _)| *e == expr) {
            return Expr::Variable(column.clone());
        }
        let form = match &expr {
            Expr::Exists {
                from_pattern_predicate: false,
                ..
            } => Some(SubqueryForm::Exists),
            Expr::CountSubquery(_) => Some(SubqueryForm::Count),
            Expr::CollectSubquery(_) => Some(SubqueryForm::Collect),
            _ => None,
        };
        let Some(form) = form else {
            return expr
                .map_children_in_scope(&mut |child| self.hoist(child, outer, specs, existing));
        };
        let query = match &expr {
            Expr::Exists { query, .. }
            | Expr::CountSubquery(query)
            | Expr::CollectSubquery(query) => query.as_ref(),
            _ => unreachable!("form matched a subquery"),
        };
        let column = format!("__sq{}", self.next);
        match analyze_subquery(query, form, outer, &column) {
            Analysis::Accepted(accepted) => {
                self.next += 1;
                specs.push(SubqueryJoinSpec {
                    form,
                    body: accepted.body,
                    keys: accepted.keys,
                    outputs: accepted.outputs,
                    fallback: SubqueryFallback::Expressions(vec![(column.clone(), expr)]),
                });
                Expr::Variable(column)
            }
            Analysis::Declined(decline) => {
                (self.sink)(decline);
                expr
            }
            Analysis::NotCandidate => expr,
        }
    }

    /// Analyses `CALL { WITH imports MATCH … RETURN aggregates }`.
    fn analyze_call(&self, query: &Query, outer: &Outer) -> Result<Accepted, Decline> {
        let Query::Single(statement) = query else {
            return Err(Decline::new("decorrelate.body_shape"));
        };
        let [Clause::With(with), Clause::Match(m), Clause::Return(ret)] =
            statement.clauses.as_slice()
        else {
            return Err(Decline::new("decorrelate.body_shape"));
        };
        if with.distinct
            || with.order_by.is_some()
            || with.skip.is_some()
            || with.limit.is_some()
            || with.where_clause.is_some()
        {
            return Err(Decline::new("decorrelate.import_shape"));
        }
        let mut imported = HashSet::new();
        for item in &with.items {
            match item {
                ReturnItem::Expr {
                    expr: Expr::Variable(v),
                    alias,
                    ..
                } if alias.as_ref().is_none_or(|a| a == v) && outer.binds(v) => {
                    imported.insert(v.clone());
                }
                _ => return Err(Decline::new("decorrelate.import_shape")),
            }
        }
        // Only what the body imports is in its scope; an outer name it does
        // not import is a fresh variable there.
        let scope = Outer {
            kinds: outer
                .kinds
                .iter()
                .filter(|(k, _)| imported.contains(*k))
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
            vars: imported.clone(),
            writes: outer.writes,
        };
        if ret.distinct || ret.order_by.is_some() || ret.skip.is_some() || ret.limit.is_some() {
            return Err(Decline::new("decorrelate.body_return_modifiers"));
        }
        let matched = analyze_match(m, &scope)?;
        if matched.keys.is_empty() {
            return Err(Decline::new("decorrelate.uncorrelated"));
        }
        let mut items = matched.key_items.clone();
        let mut outputs = Vec::new();
        let mut aliases = HashSet::new();
        for (i, item) in ret.items.iter().enumerate() {
            let ReturnItem::Expr {
                expr:
                    Expr::FunctionCall {
                        name,
                        args,
                        distinct: false,
                        window_spec: None,
                    },
                alias: Some(alias),
                ..
            } = item
            else {
                return Err(Decline::new("decorrelate.call_return"));
            };
            if outer.binds(alias) || !aliases.insert(alias.clone()) {
                return Err(Decline::new("decorrelate.call_return"));
            }
            let [arg] = args.as_slice() else {
                return Err(Decline::new("decorrelate.call_return"));
            };
            let value_column = format!("__v{i}");
            let (aggregate, value) = if name.eq_ignore_ascii_case("count") {
                match arg {
                    // A pattern variable of a non-optional MATCH is never NULL.
                    Expr::Wildcard => (SubqueryAggregate::CountRows, None),
                    Expr::Variable(v) if matched.body_vars.contains(v) => {
                        (SubqueryAggregate::CountRows, None)
                    }
                    other => (
                        SubqueryAggregate::CountNonNull,
                        Some(body_value(other, &matched.body_vars)?),
                    ),
                }
            } else if name.eq_ignore_ascii_case("collect") {
                (
                    SubqueryAggregate::Collect { skip_nulls: true },
                    Some(body_value(arg, &matched.body_vars)?),
                )
            } else {
                return Err(Decline::new("decorrelate.call_aggregate"));
            };
            if let Some(value) = value {
                items.push(return_item(value, &value_column));
            }
            outputs.push(SubqueryOutput {
                column: alias.clone(),
                aggregate,
                value_column: matches!(
                    aggregate,
                    SubqueryAggregate::CountNonNull | SubqueryAggregate::Collect { .. }
                )
                .then_some(value_column),
            });
        }
        Ok(Accepted {
            body: body_query(matched.match_clause, items),
            keys: matched.keys,
            outputs,
        })
    }
}

enum Analysis {
    Accepted(Accepted),
    Declined(Decline),
    /// Not this pass's shape; another rewrite owns it.
    NotCandidate,
}

/// A body `MATCH` with its correlation removed.
struct MatchAnalysis {
    match_clause: MatchClause,
    keys: Vec<JoinKey>,
    /// `RETURN` items producing the key columns.
    key_items: Vec<ReturnItem>,
    /// Variables the decorrelated body binds.
    body_vars: HashSet<String>,
    /// Whether any key came from an outer node named in the pattern.
    anchored: bool,
}

fn analyze_subquery(query: &Query, form: SubqueryForm, outer: &Outer, column: &str) -> Analysis {
    let Query::Single(statement) = query else {
        return Analysis::Declined(Decline::new("decorrelate.body_shape"));
    };
    let (m, ret) = match statement.clauses.as_slice() {
        [Clause::Match(m)] => (m, None),
        [Clause::Match(m), Clause::Return(r)] => (m, Some(r)),
        _ => return Analysis::Declined(Decline::new("decorrelate.body_shape")),
    };
    let matched = match analyze_match(m, outer) {
        Ok(matched) => matched,
        Err(decline) => {
            // A plain-node `EXISTS` with a join condition belongs to
            // `try_plan_exists_as_join`; it is not declined here.
            if form == SubqueryForm::Exists && !pattern_names_outer(&m.pattern, outer) {
                return Analysis::NotCandidate;
            }
            return Analysis::Declined(decline);
        }
    };
    if form == SubqueryForm::Exists && !matched.anchored {
        return Analysis::NotCandidate;
    }
    if matched.keys.is_empty() {
        return Analysis::Declined(Decline::new("decorrelate.uncorrelated"));
    }
    if let Some(r) = ret
        && (r.distinct || r.order_by.is_some() || r.skip.is_some() || r.limit.is_some())
    {
        return Analysis::Declined(Decline::new("decorrelate.body_return_modifiers"));
    }
    let mut items = matched.key_items.clone();
    let (aggregate, value_column) = match form {
        SubqueryForm::Exists | SubqueryForm::Count => {
            // The rows are counted, not read: a RETURN without DISTINCT does
            // not change how many there are, unless it aggregates them.
            if let Some(r) = ret
                && r.items.iter().any(|item| match item {
                    ReturnItem::Expr { expr, .. } => expr.is_aggregate(&|n| {
                        crate::query::df_udfs_plugin::is_plugin_aggregate(None, n)
                    }),
                    ReturnItem::All => false,
                })
            {
                return Analysis::Declined(Decline::new("decorrelate.body_aggregate"));
            }
            let aggregate = if form == SubqueryForm::Exists {
                SubqueryAggregate::Exists
            } else {
                SubqueryAggregate::CountRows
            };
            (aggregate, None)
        }
        SubqueryForm::Collect => {
            let Some(ReturnClause {
                items: ret_items, ..
            }) = ret
            else {
                return Analysis::Declined(Decline::new("decorrelate.collect_value"));
            };
            let [ReturnItem::Expr { expr, .. }] = ret_items.as_slice() else {
                return Analysis::Declined(Decline::new("decorrelate.collect_value"));
            };
            if expr.is_aggregate(&|n| crate::query::df_udfs_plugin::is_plugin_aggregate(None, n)) {
                return Analysis::Declined(Decline::new("decorrelate.body_aggregate"));
            }
            let value = match body_value(expr, &matched.body_vars) {
                Ok(v) => v,
                Err(d) => return Analysis::Declined(d),
            };
            items.push(return_item(value, "__v0"));
            (
                SubqueryAggregate::Collect { skip_nulls: false },
                Some("__v0".to_string()),
            )
        }
        SubqueryForm::Call => unreachable!("CALL is analysed by analyze_call"),
    };
    Analysis::Accepted(Accepted {
        body: body_query(matched.match_clause, items),
        keys: matched.keys,
        outputs: vec![SubqueryOutput {
            column: column.to_string(),
            aggregate,
            value_column,
        }],
    })
}

/// Whether `pattern` names any variable the outer row binds.
fn pattern_names_outer(pattern: &Pattern, outer: &Outer) -> bool {
    let mut found = false;
    for path in &pattern.paths {
        for element in &path.elements {
            let name = match element {
                PatternElement::Node(n) => n.variable.as_ref(),
                PatternElement::Relationship(r) => r.variable.as_ref(),
                PatternElement::Parenthesized { .. } => None,
            };
            found |= name.is_some_and(|v| outer.binds(v));
        }
    }
    found
}

/// Removes the correlation from a body `MATCH`: outer nodes named in the
/// pattern become fresh anchors keyed on identity, and cross-scope equalities
/// in `WHERE` become keys.
fn analyze_match(m: &MatchClause, outer: &Outer) -> Result<MatchAnalysis, Decline> {
    if m.optional {
        return Err(Decline::new("decorrelate.optional_body"));
    }
    if m.for_update {
        return Err(Decline::new("decorrelate.body_shape"));
    }
    if outer.writes {
        return Err(Decline::new("decorrelate.outer_writes"));
    }
    let mut anchors: HashMap<String, String> = HashMap::new();
    let mut body_vars: HashSet<String> = HashSet::new();
    let mut pattern = m.pattern.clone();
    let mut property_maps: Vec<Expr> = Vec::new();
    for path in &mut pattern.paths {
        if path.variable.is_some() {
            return Err(Decline::new("decorrelate.path_variable"));
        }
        if path.shortest_path_mode.is_some() {
            return Err(Decline::new("decorrelate.shortest_path"));
        }
        for element in &mut path.elements {
            match element {
                PatternElement::Node(node) => {
                    if node.where_clause.is_some() {
                        return Err(Decline::new("decorrelate.inline_where"));
                    }
                    let Some(v) = node.variable.clone() else {
                        if let Some(p) = &node.properties {
                            property_maps.push(p.clone());
                        }
                        continue;
                    };
                    if outer.binds(&v) {
                        if outer.kinds.get(&v) != Some(&VariableKind::Node) {
                            return Err(Decline::new("decorrelate.anchor_not_node"));
                        }
                        if !node.labels.names().is_empty() || node.properties.is_some() {
                            return Err(Decline::new("decorrelate.anchor_constrained"));
                        }
                        let n = anchors.len();
                        let fresh = anchors
                            .entry(v.clone())
                            .or_insert_with(|| format!("__sqa{n}"))
                            .clone();
                        node.variable = Some(fresh.clone());
                        body_vars.insert(fresh);
                    } else {
                        if let Some(p) = &node.properties {
                            property_maps.push(p.clone());
                        }
                        body_vars.insert(v);
                    }
                }
                PatternElement::Relationship(rel) => {
                    if rel.range.is_some() {
                        return Err(Decline::new("decorrelate.variable_length"));
                    }
                    if rel.where_clause.is_some() {
                        return Err(Decline::new("decorrelate.inline_where"));
                    }
                    if let Some(p) = &rel.properties {
                        property_maps.push(p.clone());
                    }
                    if let Some(v) = &rel.variable {
                        if outer.binds(v) {
                            return Err(Decline::new("decorrelate.outer_relationship"));
                        }
                        body_vars.insert(v.clone());
                    }
                }
                PatternElement::Parenthesized { .. } => {
                    return Err(Decline::new("decorrelate.quantified_pattern"));
                }
            }
        }
    }
    // A property map may read only what the body itself binds.
    for map in &property_maps {
        let vars = free_variables(map).ok_or(Decline::new("decorrelate.opaque_predicate"))?;
        if !vars.is_subset(&body_vars) {
            return Err(Decline::new("decorrelate.correlated_predicate"));
        }
    }

    let mut keys = Vec::new();
    let mut key_items = Vec::new();
    let mut anchor_list: Vec<(&String, &String)> = anchors.iter().collect();
    anchor_list.sort();
    for (outer_var, fresh) in &anchor_list {
        let column = format!("__k{}", keys.len());
        key_items.push(return_item(
            Expr::Property(Box::new(Expr::Variable((*fresh).clone())), "_vid".into()),
            &column,
        ));
        keys.push(JoinKey {
            outer: Expr::Property(
                Box::new(Expr::Variable((*outer_var).clone())),
                "_vid".into(),
            ),
            body_column: column,
        });
    }

    let mut body_filter = Vec::new();
    if let Some(predicate) = &m.where_clause {
        for conjunct in split_conjuncts(predicate.clone()) {
            let vars =
                free_variables(&conjunct).ok_or(Decline::new("decorrelate.opaque_predicate"))?;
            if vars.is_subset(&body_vars) {
                body_filter.push(conjunct);
                continue;
            }
            let Some((outer_side, body_side)) = equi_key(&conjunct, &body_vars, outer) else {
                return Err(Decline::new("decorrelate.correlated_predicate"));
            };
            let column = format!("__k{}", keys.len());
            key_items.push(return_item(body_side, &column));
            keys.push(JoinKey {
                outer: outer_side,
                body_column: column,
            });
        }
    }

    Ok(MatchAnalysis {
        match_clause: MatchClause {
            optional: false,
            pattern,
            where_clause: and_all(body_filter),
            for_update: false,
        },
        keys,
        key_items,
        body_vars,
        anchored: !anchors.is_empty(),
    })
}

/// `body_expr = outer_expr` (either way round) as `(outer, body)`, when one
/// side reads body variables only and the other outer variables only.
fn equi_key(conjunct: &Expr, body_vars: &HashSet<String>, outer: &Outer) -> Option<(Expr, Expr)> {
    let Expr::BinaryOp {
        left,
        op: BinaryOp::Eq,
        right,
    } = conjunct
    else {
        return None;
    };
    let lv = free_variables(left)?;
    let rv = free_variables(right)?;
    let is_body = |vs: &HashSet<String>| !vs.is_empty() && vs.is_subset(body_vars);
    let is_outer = |vs: &HashSet<String>| {
        !vs.is_empty() && vs.iter().all(|v| outer.binds(v) && !body_vars.contains(v))
    };
    if is_body(&lv) && is_outer(&rv) {
        Some(((**right).clone(), (**left).clone()))
    } else if is_outer(&lv) && is_body(&rv) {
        Some(((**left).clone(), (**right).clone()))
    } else {
        None
    }
}

/// A value the body returns per row: it must read body variables only, and
/// read them through properties, so its value does not depend on how an
/// entity is materialized.
fn body_value(expr: &Expr, body_vars: &HashSet<String>) -> Result<Expr, Decline> {
    let vars = free_variables(expr).ok_or(Decline::new("decorrelate.collect_value"))?;
    if !vars.is_subset(body_vars) || reads_bare_variable(expr) {
        return Err(Decline::new("decorrelate.collect_value"));
    }
    Ok(expr.clone())
}

/// Whether `expr` names a variable other than as the base of a property read.
fn reads_bare_variable(expr: &Expr) -> bool {
    match expr {
        Expr::Variable(_) => true,
        Expr::Property(base, _) if matches!(base.as_ref(), Expr::Variable(_)) => false,
        other => {
            let mut found = false;
            other.for_each_child(&mut |c| found = found || reads_bare_variable(c));
            found
        }
    }
}

fn return_item(expr: Expr, alias: &str) -> ReturnItem {
    ReturnItem::Expr {
        expr,
        alias: Some(alias.to_string()),
        source_text: None,
    }
}

fn body_query(match_clause: MatchClause, items: Vec<ReturnItem>) -> Query {
    Query::Single(Statement {
        clauses: vec![
            Clause::Match(match_clause),
            Clause::Return(ReturnClause {
                distinct: false,
                items,
                order_by: None,
                skip: None,
                limit: None,
            }),
        ],
    })
}

/// Whether `expr` holds a subquery this pass could rewrite, in a position
/// that shares the enclosing scope.
fn holds_subquery(expr: &Expr) -> bool {
    match expr {
        Expr::Exists {
            from_pattern_predicate: false,
            ..
        }
        | Expr::CountSubquery(_)
        | Expr::CollectSubquery(_) => true,
        other => {
            let mut found = false;
            other.for_each_child_in_scope(&mut |c| found = found || holds_subquery(c));
            found
        }
    }
}

fn split_conjuncts(expr: Expr) -> Vec<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            let mut out = split_conjuncts(*left);
            out.extend(split_conjuncts(*right));
            out
        }
        other => vec![other],
    }
}

fn and_all(exprs: Vec<Expr>) -> Option<Expr> {
    exprs.into_iter().reduce(|l, r| Expr::BinaryOp {
        left: Box::new(l),
        op: BinaryOp::And,
        right: Box::new(r),
    })
}

/// Stacks one `SubqueryJoin` per spec over `input`.
fn wrap(input: LogicalPlan, specs: Vec<SubqueryJoinSpec>) -> LogicalPlan {
    specs
        .into_iter()
        .fold(input, |input, spec| LogicalPlan::SubqueryJoin {
            input: Box::new(input),
            spec: Box::new(spec),
        })
}

/// The subqueries already joined by the `SubqueryJoin` nodes stacked at the
/// top of `plan`, with the column each one fills.
fn joined_subqueries(plan: &LogicalPlan) -> Vec<(Expr, String)> {
    let mut out = Vec::new();
    let mut node = plan;
    while let LogicalPlan::SubqueryJoin { input, spec } = node {
        if let SubqueryFallback::Expressions(exprs) = &spec.fallback {
            out.extend(exprs.iter().map(|(column, e)| (e.clone(), column.clone())));
        }
        node = input;
    }
    out
}

/// The node beneath a chain of `Limit` / `Sort` nodes.
fn sort_chain_bottom(plan: &LogicalPlan) -> &LogicalPlan {
    match plan {
        LogicalPlan::Limit { input, .. } | LogicalPlan::Sort { input, .. } => {
            sort_chain_bottom(input)
        }
        other => other,
    }
}

/// Inserts the joins beneath a chain of `Limit` / `Sort` nodes.
fn insert_below_sort_chain(plan: LogicalPlan, specs: Vec<SubqueryJoinSpec>) -> LogicalPlan {
    match plan {
        LogicalPlan::Limit { input, skip, fetch } => LogicalPlan::Limit {
            input: Box::new(insert_below_sort_chain(*input, specs)),
            skip,
            fetch,
        },
        LogicalPlan::Sort { input, order_by } => LogicalPlan::Sort {
            input: Box::new(insert_below_sort_chain(*input, specs)),
            order_by,
        },
        other => wrap(other, specs),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn outer_with_node(name: &str) -> Outer {
        Outer {
            kinds: HashMap::from([(name.to_string(), VariableKind::Node)]),
            vars: HashSet::from([name.to_string(), format!("{name}._vid")]),
            writes: false,
        }
    }

    fn parse_subquery(cypher: &str) -> (Query, SubqueryForm) {
        let q = uni_cypher::parse(&format!("MATCH (i) WHERE {cypher} RETURN i")).expect("parse");
        let Query::Single(s) = q else { panic!() };
        let Clause::Match(m) = &s.clauses[0] else {
            panic!()
        };
        match m.where_clause.clone().expect("where") {
            Expr::Exists { query, .. } => (*query, SubqueryForm::Exists),
            Expr::UnaryOp { expr, .. } => match *expr {
                Expr::Exists { query, .. } => (*query, SubqueryForm::Exists),
                other => panic!("{other:?}"),
            },
            Expr::BinaryOp { left, .. } => match *left {
                Expr::CountSubquery(q) => (*q, SubqueryForm::Count),
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        }
    }

    fn verdict(cypher: &str) -> Result<usize, String> {
        let (q, form) = parse_subquery(cypher);
        match analyze_subquery(&q, form, &outer_with_node("i"), "__sq0") {
            Analysis::Accepted(a) => Ok(a.keys.len()),
            Analysis::Declined(d) => Err(d.code.to_string()),
            Analysis::NotCandidate => Err("not_candidate".into()),
        }
    }

    #[test]
    fn one_hop_anchored_bodies_are_accepted() {
        assert_eq!(
            verdict("NOT EXISTS { MATCH (i)-[r:R]->(:T) WHERE r.p >= 0 }"),
            Ok(1)
        );
        assert_eq!(verdict("COUNT { MATCH (i)-[:R]->(t:T) } = 0"), Ok(1));
        // A self-loop names the anchor twice: one key.
        assert_eq!(verdict("EXISTS { MATCH (i)-[:R]->(i) }"), Ok(1));
    }

    #[test]
    fn bodies_that_read_the_outer_row_otherwise_are_declined() {
        assert_eq!(
            verdict("EXISTS { MATCH (i:L)-[:R]->(t) }"),
            Err("decorrelate.anchor_constrained".into())
        );
        assert_eq!(
            verdict("EXISTS { MATCH (i)-[:R]->(t) WHERE t.x > i.x }"),
            Err("decorrelate.correlated_predicate".into())
        );
        assert_eq!(
            verdict("EXISTS { MATCH (i)-[:R*1..2]->(t) }"),
            Err("decorrelate.variable_length".into())
        );
        assert_eq!(
            verdict("EXISTS { MATCH p = (i)-[:R]->(t) }"),
            Err("decorrelate.path_variable".into())
        );
    }

    #[test]
    fn a_plain_node_exists_is_left_to_the_exists_join() {
        assert_eq!(
            verdict("EXISTS { MATCH (o) WHERE o.x = i.x }"),
            Err("not_candidate".into())
        );
        // COUNT has no other join path, so its equality becomes a key.
        assert_eq!(
            verdict("COUNT { MATCH (o) WHERE o.x = i.x + 1 } = 0"),
            Ok(1)
        );
    }
}
