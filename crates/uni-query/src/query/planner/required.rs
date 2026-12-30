// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Columns nothing above reads are dropped before a plan multiplies its rows.
//!
//! `UNWIND $p AS p MATCH (r:Item) RETURN count(r)` binds one row to `p` and then
//! repeats it for every `r`. Nothing reads `p`, but every operator that emits
//! several rows for one input row copied it into each of them: a 256 KiB value
//! and 1,024 rows cost 280 MiB (#373, and #184 before it).
//!
//! [`drop_unread_columns`] walks a finished plan from the root with the set of
//! names read above each node ([`Reads`]), and puts a
//! [`LogicalPlan::DropColumns`] around the operators that multiply rows: below
//! one, for what it does not read either; above one, for what only it reads (the
//! list of an `UNWIND`, the arguments of a `CALL`). The physical planner merges
//! the second kind into the operator, which then never makes the copies.
//!
//! The pass must never drop a column something reads, so every rule errs towards
//! keeping:
//!
//! - [`reads_of_node`] lists what each node reads and is exhaustive: a new
//!   variant does not compile until it is classified.
//! - A node whose result depends on its whole input row (`DISTINCT`, a `UNION`
//!   branch, `*`) reads everything, and Locy bodies are left alone: their rows
//!   are told apart by every column.
//! - Rows inside an `OPTIONAL MATCH` clause are not narrowed. The operators that
//!   decide its NULL rows recognize the clause's columns by name.
//! - A relationship value is assembled with its end nodes' ids, so reading one
//!   reads them.
//! - `startNode` and `endNode` look for their node in every column.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use uni_cypher::visit::{Mentions, Visitor, walk_expr, walk_pattern, walk_query};

use super::*;

static ENABLED: AtomicBool = AtomicBool::new(true);

/// Operators planned without a column they would have had, in this process.
static NARROWED: AtomicU64 = AtomicU64::new(0);

/// Turns the pass on or off for the process; returns the previous setting.
///
/// A switch for differential tests. Flipping it changes how much memory a
/// statement uses and the shape of its plan, never its result.
#[doc(hidden)]
pub fn set_unread_column_dropping(enabled: bool) -> bool {
    ENABLED.swap(enabled, Ordering::Relaxed)
}

/// How many times the pass has taken a column out of a physical plan: the
/// witness that a differential test compared two different plans.
#[doc(hidden)]
#[must_use]
pub fn unread_column_drops() -> u64 {
    NARROWED.load(Ordering::Relaxed)
}

/// Counts one operator [`LogicalPlan::DropColumns`] narrowed.
pub(crate) fn count_unread_column_drop() {
    NARROWED.fetch_add(1, Ordering::Relaxed);
}

/// The columns a [`LogicalPlan::DropColumns`] removes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnreadColumns {
    /// Variables nothing above reads: `v` and every `v.*`.
    variables: BTreeSet<String>,
    /// Variables of which only these properties are read. The identity and
    /// other engine columns of such a variable stay.
    partly_read: BTreeMap<String, BTreeSet<String>>,
}

impl UnreadColumns {
    /// Whether nothing is dropped.
    fn is_empty(&self) -> bool {
        self.variables.is_empty() && self.partly_read.is_empty()
    }

    /// Whether the variable `var` is dropped altogether.
    pub(crate) fn drops_variable(&self, var: &str) -> bool {
        self.variables.contains(var)
            || var
                .strip_suffix("._vid")
                .is_some_and(|base| self.variables.contains(base))
    }

    /// The variables dropped altogether.
    pub(crate) fn variables(&self) -> impl Iterator<Item = &str> {
        self.variables.iter().map(String::as_str)
    }

    /// Whether the physical column `column` is dropped.
    pub(crate) fn covers(&self, column: &str) -> bool {
        self.variables.contains(column)
            || column.match_indices('.').any(|(dot, _)| {
                let (var, property) = (&column[..dot], &column[dot + 1..]);
                self.variables.contains(var)
                    || self.partly_read.get(var).is_some_and(|read| {
                        !property.starts_with('_')
                            && property != "overflow_json"
                            && !read.contains(property)
                    })
            })
    }
}

/// What the part of a plan above some node reads from its rows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Reads {
    /// Every column is read.
    everything: bool,
    /// Variables read as a whole.
    whole: HashSet<String>,
    /// Properties read of a variable; empty when only its identity is.
    properties: HashMap<String, HashSet<String>>,
    /// An expression calls a function whose answer is not fixed.
    unrepeatable: bool,
    /// The variable and the label of each `n:Label` test.
    pub(super) label_tests: Vec<(String, String)>,
}

impl Reads {
    fn everything() -> Self {
        Self {
            everything: true,
            ..Self::default()
        }
    }

    /// Reads all of the variable, or of the baked column, `name`.
    fn value(&mut self, name: &str) {
        // `b._vid` is also written as a variable of that name.
        for (dot, _) in name.match_indices('.') {
            self.whole.insert(name[..dot].to_string());
        }
        self.whole.insert(name.to_string());
    }

    /// Reads which node or relationship `name` is.
    fn identity(&mut self, name: &str) {
        self.properties.entry(name.to_string()).or_default();
    }

    fn property(&mut self, name: &str, property: &str) {
        self.properties
            .entry(name.to_string())
            .or_default()
            .insert(property.to_string());
    }

    fn values<'n>(&mut self, names: impl IntoIterator<Item = &'n String>) {
        for name in names {
            self.value(name);
        }
    }

    fn identities<'n>(&mut self, names: impl IntoIterator<Item = &'n String>) {
        for name in names {
            self.identity(name);
        }
    }

    pub(super) fn exprs<'e>(&mut self, exprs: impl IntoIterator<Item = &'e Expr>) {
        for expr in exprs {
            self.visit_expr(expr);
        }
    }

    /// Reads whatever `query` mentions, whichever scope it means.
    fn query(&mut self, query: &Query) {
        let mentions = Mentions::of_query(query);
        self.everything |= mentions.everything();
        self.values(mentions.names());
        // `startNode(r)` in the body, below a name the mentions do not carry.
        walk_query(self, query);
    }

    fn merge(&mut self, other: &Reads) {
        self.everything |= other.everything;
        self.whole.extend(other.whole.iter().cloned());
        for (name, properties) in &other.properties {
            self.properties
                .entry(name.clone())
                .or_default()
                .extend(properties.iter().cloned());
        }
    }

    /// Every variable read at all is read as a whole.
    ///
    /// For the write clauses: the row interpreter looks a property up in the
    /// entity, then in its columns, then in storage.
    fn widen(&mut self) {
        let names: Vec<String> = self.properties.keys().cloned().collect();
        self.whole.extend(names);
    }

    pub(super) fn reads(&self, name: &str) -> bool {
        self.everything || self.whole.contains(name) || self.properties.contains_key(name)
    }

    /// The properties read of `name` when it is not read as a whole.
    fn only_properties(&self, name: &str) -> Option<&HashSet<String>> {
        if self.everything || self.whole.contains(name) {
            return None;
        }
        self.properties.get(name)
    }
}

impl Visitor for Reads {
    fn visit_expr(&mut self, expr: &Expr) {
        if let Expr::FunctionCall { name, .. } = expr {
            self.unrepeatable |= !functions::is_repeatable(name);
        }
        match expr {
            Expr::Variable(name) => self.value(name),
            Expr::Property(base, property) => {
                if let Expr::Variable(name) = &**base {
                    self.property(name, property);
                    // A column projected under the expression's own text.
                    self.whole.insert(format!("{name}.{property}"));
                    return;
                }
            }
            Expr::Wildcard => self.everything = true,
            Expr::FunctionCall {
                name,
                args,
                window_spec: None,
                ..
            } if name.eq_ignore_ascii_case("count") && matches!(args[..], [Expr::Wildcard]) => {
                return;
            }
            // These search the row for the node.
            Expr::FunctionCall { name, .. }
                if name.eq_ignore_ascii_case("startNode")
                    || name.eq_ignore_ascii_case("endNode") =>
            {
                self.everything = true;
            }
            Expr::MapProjection { items, .. } => {
                for item in items {
                    if let uni_cypher::ast::MapProjectionItem::Variable(name) = item {
                        self.value(name);
                    }
                }
            }
            Expr::Exists { query, .. }
            | Expr::CountSubquery(query)
            | Expr::CollectSubquery(query) => {
                self.query(query);
                return;
            }
            Expr::PatternComprehension { pattern, .. } => self.pattern(pattern),
            Expr::LabelCheck { expr, labels } => {
                if let Expr::Variable(name) = &**expr {
                    let tests = labels.iter().map(|label| (name.clone(), label.clone()));
                    self.label_tests.extend(tests);
                }
            }
            _ => {}
        }
        walk_expr(self, expr);
    }
}

impl Reads {
    /// Reads every name a pattern binds or refers to, and its expressions.
    fn pattern(&mut self, pattern: &Pattern) {
        fn names(path: &PathPattern, reads: &mut Reads) {
            reads.values(&path.variable);
            for element in &path.elements {
                match element {
                    PatternElement::Node(node) => reads.values(&node.variable),
                    PatternElement::Relationship(rel) => reads.values(&rel.variable),
                    PatternElement::Parenthesized { pattern, .. } => names(pattern, reads),
                }
            }
        }
        for path in &pattern.paths {
            names(path, self);
        }
        walk_pattern(self, pattern);
    }

    fn set_items(&mut self, items: &[SetItem]) {
        for item in items {
            match item {
                SetItem::Labels { variable, .. }
                | SetItem::Variable { variable, .. }
                | SetItem::VariablePlus { variable, .. } => self.value(variable),
                SetItem::Property { .. } => {}
            }
            self.visit_set_item(item);
        }
    }

    /// Everything `plan` or a node below it reads, whoever binds it: the
    /// columns an outer row must have for a subquery body.
    fn body(&mut self, plan: &LogicalPlan) {
        reads_of_node(plan, self);
        for child in plan.children() {
            self.body(child);
        }
    }
}

/// Adds what the node `plan` itself reads from the rows below it.
///
/// Exhaustive: a variant that reads a name without saying so here would have it
/// dropped below it.
#[deny(clippy::wildcard_enum_match_arm)]
pub(super) fn reads_of_node(plan: &LogicalPlan, reads: &mut Reads) {
    match plan {
        LogicalPlan::Scan { filter, .. }
        | LogicalPlan::FusedIndexScan { filter, .. }
        | LogicalPlan::ExtIdLookup { filter, .. }
        | LogicalPlan::ScanAll { filter, .. }
        | LogicalPlan::ScanMainByLabels { filter, .. } => reads.exprs(filter),
        LogicalPlan::VectorKnn { query, .. } => reads.exprs([query]),
        LogicalPlan::ProcedureCall { arguments, .. } => reads.exprs(arguments),
        LogicalPlan::OuterRow { variables } => {
            for variable in variables {
                reads.value(&variable.name);
            }
        }
        LogicalPlan::Unwind { expr, .. } => reads.exprs([expr]),
        LogicalPlan::Filter {
            predicate,
            optional_variables,
            ..
        } => {
            reads.exprs([predicate]);
            reads.identities(optional_variables);
        }
        LogicalPlan::Sort { order_by, .. } => reads.exprs(order_by.iter().map(|item| &item.expr)),
        LogicalPlan::Aggregate {
            group_by,
            aggregates,
            ..
        } => {
            reads.exprs(group_by);
            reads.exprs(aggregates);
        }
        LogicalPlan::Window { window_exprs, .. } => reads.exprs(window_exprs),
        LogicalPlan::Project { projections, .. } => {
            reads.exprs(projections.iter().map(|(expr, _)| expr));
        }
        LogicalPlan::Traverse {
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            target_filter,
            edge_filter_expr,
            optional_pattern_vars,
            scope_match_variables,
            ..
        }
        | LogicalPlan::TraverseMainByType {
            source_variable,
            target_variable,
            step_variable,
            path_variable,
            target_filter,
            edge_filter_expr,
            optional_pattern_vars,
            scope_match_variables,
            ..
        } => {
            reads.identities([source_variable, target_variable]);
            reads.identities(step_variable);
            reads.identities(optional_pattern_vars);
            reads.identities(scope_match_variables);
            reads.exprs(target_filter);
            reads.exprs(edge_filter_expr);
            if path_variable.is_some() {
                reads.values([source_variable, target_variable]);
                reads.values(path_variable);
            }
        }
        LogicalPlan::ShortestPath {
            source_variable,
            target_variable,
            path_variable,
            step_variable,
            edge_filter_expr,
            edge_row_conditions,
            optional_pattern_vars,
            ..
        }
        | LogicalPlan::AllShortestPaths {
            source_variable,
            target_variable,
            path_variable,
            step_variable,
            edge_filter_expr,
            edge_row_conditions,
            optional_pattern_vars,
            ..
        } => {
            reads.values([source_variable, target_variable, path_variable]);
            reads.values(step_variable);
            reads.identities(optional_pattern_vars);
            reads.exprs(edge_filter_expr);
            reads.exprs(edge_row_conditions.iter().map(|(_, expr)| expr));
        }
        LogicalPlan::BindZeroLengthPath {
            node_variable,
            path_variable,
            ..
        } => reads.values([node_variable, path_variable]),
        LogicalPlan::BindPath {
            node_variables,
            edge_variables,
            path_variable,
            ..
        } => {
            reads.values(node_variables);
            reads.values(edge_variables);
            reads.value(path_variable);
        }
        LogicalPlan::SubqueryCall { source, .. } => {
            if let Some(source) = source {
                reads.query(source);
            }
        }
        LogicalPlan::SubqueryJoin { spec, .. } => {
            use crate::query::decorrelate::SubqueryFallback;
            reads.exprs(spec.keys.iter().map(|key| &key.outer));
            match &spec.fallback {
                SubqueryFallback::Expressions(exprs) => {
                    reads.exprs(exprs.iter().map(|(_, expr)| expr));
                }
                SubqueryFallback::Call(body) => reads.body(body),
            }
        }
        LogicalPlan::Create { pattern, .. } => reads.pattern(pattern),
        LogicalPlan::CreateBatch { patterns, .. } => {
            for pattern in patterns {
                reads.pattern(pattern);
            }
        }
        LogicalPlan::Merge {
            pattern,
            on_match,
            on_create,
            ..
        } => {
            reads.pattern(pattern);
            for set in on_match.iter().chain(on_create) {
                reads.set_items(&set.items);
            }
        }
        LogicalPlan::Set { items, .. } => reads.set_items(items),
        LogicalPlan::Remove { items, .. } => {
            for item in items {
                if let RemoveItem::Labels { variable, .. } = item {
                    reads.value(variable);
                }
                reads.visit_remove_item(item);
            }
        }
        LogicalPlan::Delete { items, .. } => reads.exprs(items),
        LogicalPlan::Foreach { list, .. } => reads.exprs([list]),
        // Every column tells two rows apart, or is matched by position.
        LogicalPlan::Distinct { .. } | LogicalPlan::Union { .. } => reads.everything = true,
        // Read by operators that are not analyzed here.
        LogicalPlan::RecursiveCTE { .. }
        | LogicalPlan::QuantifiedPattern { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. } => reads.everything = true,
        // Nothing of their own.
        LogicalPlan::Limit { .. }
        | LogicalPlan::CrossJoin { .. }
        | LogicalPlan::Apply { .. }
        | LogicalPlan::DropColumns { .. }
        | LogicalPlan::MultiplicityInsensitive { .. }
        | LogicalPlan::FusedIndexScanWrapped { .. }
        | LogicalPlan::Empty
        | LogicalPlan::CreateVectorIndex { .. }
        | LogicalPlan::CreateSparseIndex { .. }
        | LogicalPlan::CreateInvertedIndex { .. }
        | LogicalPlan::CreateFullTextIndex { .. }
        | LogicalPlan::CreateScalarIndex { .. }
        | LogicalPlan::CreateJsonFtsIndex { .. }
        | LogicalPlan::DropIndex { .. }
        | LogicalPlan::ShowIndexes { .. }
        | LogicalPlan::Backup { .. }
        | LogicalPlan::ShowDatabase
        | LogicalPlan::ShowConfig
        | LogicalPlan::ShowStatistics
        | LogicalPlan::Vacuum
        | LogicalPlan::Checkpoint
        | LogicalPlan::CopyTo { .. }
        | LogicalPlan::CopyFrom { .. }
        | LogicalPlan::CreateLabel(_)
        | LogicalPlan::CreateEdgeType(_)
        | LogicalPlan::AlterLabel(_)
        | LogicalPlan::AlterEdgeType(_)
        | LogicalPlan::DropLabel(_)
        | LogicalPlan::DropEdgeType(_)
        | LogicalPlan::CreateConstraint(_)
        | LogicalPlan::DropConstraint(_)
        | LogicalPlan::ShowConstraints(_) => {}
    }
}

/// Whether an expression anywhere in `plan` calls a built-in that answers
/// differently each time, such as `rand()`.
pub(crate) fn calls_unrepeatable_function(plan: &LogicalPlan) -> bool {
    let mut reads = Reads::default();
    reads.body(plan);
    reads.unrepeatable
}

/// Whether `expr` calls a built-in that answers differently each time.
pub(crate) fn is_unrepeatable(expr: &Expr) -> bool {
    let mut reads = Reads::default();
    reads.exprs([expr]);
    reads.unrepeatable
}

/// Drops what nothing reads around every operator of `plan` that multiplies rows.
pub(crate) fn drop_unread_columns(mut plan: LogicalPlan) -> LogicalPlan {
    if ENABLED.load(Ordering::Relaxed) {
        renamed_parameters::read_renamed_parameters(&mut plan);
        let mut endpoints = HashMap::new();
        relationship_ends(&plan, &mut endpoints);
        let pass = Pass { endpoints };
        // The rows of the root are the caller's.
        pass.narrow(&mut plan, &Reads::everything(), &HashSet::new());
    }
    plan
}

/// The end nodes of each relationship variable, by name, in any scope.
fn relationship_ends(plan: &LogicalPlan, ends: &mut HashMap<String, HashSet<String>>) {
    if let LogicalPlan::Traverse {
        source_variable,
        target_variable,
        step_variable: Some(step),
        ..
    }
    | LogicalPlan::TraverseMainByType {
        source_variable,
        target_variable,
        step_variable: Some(step),
        ..
    } = plan
    {
        ends.entry(step.clone())
            .or_default()
            .extend([source_variable.clone(), target_variable.clone()]);
    }
    for child in plan.children() {
        relationship_ends(child, ends);
    }
}

struct Pass {
    endpoints: HashMap<String, HashSet<String>>,
}

impl Pass {
    /// Narrows the rows below `plan`, of whose own rows `above` is read.
    ///
    /// `clause` holds the variables of the `OPTIONAL MATCH` clauses `plan` is
    /// inside of.
    #[deny(clippy::wildcard_enum_match_arm)]
    fn narrow(&self, plan: &mut LogicalPlan, above: &Reads, clause: &HashSet<String>) {
        let mut own = Reads::default();
        reads_of_node(plan, &mut own);
        // What is read of the rows below: by this node, and by the ones above it
        // unless it ends their scope.
        let below = |own: Reads| {
            let mut below = own;
            below.merge(above);
            below
        };
        match plan {
            LogicalPlan::Project { input, projections } => {
                // Only a bare variable: evaluating anything else may fail, and
                // must keep failing.
                let is_read = |(expr, alias): &(Expr, Option<String>)| {
                    let Expr::Variable(name) = expr else {
                        return true;
                    };
                    above.reads(alias.as_deref().unwrap_or(name))
                };
                // One column has to stay, to count the rows by.
                if projections.iter().any(is_read) && !projections.iter().all(is_read) {
                    projections.retain(is_read);
                    own = Reads::default();
                    own.exprs(projections.iter().map(|(expr, _)| expr));
                }
                self.narrow(input, &own, clause);
            }
            LogicalPlan::Aggregate { input, .. } => self.narrow(input, &own, clause),
            LogicalPlan::Filter {
                input,
                optional_variables,
                ..
            } => {
                let mut inside = clause.clone();
                inside.extend(optional_variables.iter().cloned());
                self.narrow(input, &below(own), &inside);
            }
            // The end of a write without `RETURN`: no row leaves it.
            LogicalPlan::Limit {
                input,
                fetch: Some(CountExpr::Const(0)),
                ..
            } => self.narrow(input, &own, clause),
            LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. }
            | LogicalPlan::Window { input, .. }
            | LogicalPlan::BindZeroLengthPath { input, .. }
            | LogicalPlan::BindPath { input, .. }
            | LogicalPlan::SubqueryJoin { input, .. }
            | LogicalPlan::DropColumns { input, .. }
            | LogicalPlan::Distinct { input }
            | LogicalPlan::MultiplicityInsensitive { input }
            | LogicalPlan::FusedIndexScanWrapped { inner: input, .. } => {
                self.narrow(input, &below(own), clause);
            }
            LogicalPlan::Create { input, .. }
            | LogicalPlan::CreateBatch { input, .. }
            | LogicalPlan::Merge { input, .. }
            | LogicalPlan::Set { input, .. }
            | LogicalPlan::Remove { input, .. }
            | LogicalPlan::Delete { input, .. } => {
                own.widen();
                self.narrow(input, &below(own), clause);
            }
            LogicalPlan::Foreach { input, body, .. } => {
                for step in body.iter() {
                    own.body(step);
                }
                own.widen();
                self.narrow(input, &below(own), clause);
            }
            LogicalPlan::Union { left, right, .. } => {
                self.narrow(left, &own, clause);
                self.narrow(right, &own, clause);
            }
            // The operators that emit several rows for one input row.
            LogicalPlan::Traverse {
                input,
                optional_pattern_vars,
                ..
            }
            | LogicalPlan::TraverseMainByType {
                input,
                optional_pattern_vars,
                ..
            }
            | LogicalPlan::ShortestPath {
                input,
                optional_pattern_vars,
                ..
            }
            | LogicalPlan::AllShortestPaths {
                input,
                optional_pattern_vars,
                ..
            } => {
                let mut inside = clause.clone();
                inside.extend(optional_pattern_vars.iter().cloned());
                self.narrow_input(input, &below(own), &inside);
            }
            LogicalPlan::CrossJoin { left, right } => {
                let below = below(own);
                self.narrow_input(left, &below, clause);
                self.narrow_input(right, &below, clause);
            }
            LogicalPlan::Unwind {
                input, variable, ..
            } => {
                let consumed = self.unread(input, above, clause, |name| name == variable.as_str());
                self.narrow_input(input, &below(own), clause);
                Self::drop_from(plan, consumed);
            }
            LogicalPlan::Apply { input, subquery }
            | LogicalPlan::SubqueryCall {
                input, subquery, ..
            } => {
                own.body(subquery);
                let returned = crate::query::df_planner::collect_plan_variables(subquery);
                let consumed = self.unread(input, above, clause, |name| returned.contains(name));
                self.narrow_input(input, &below(own), clause);
                // The body is planned, and narrowed, on its own for each row.
                Self::drop_from(plan, consumed);
            }
            // Read by operators that are not analyzed here, or without input.
            LogicalPlan::RecursiveCTE { .. }
            | LogicalPlan::QuantifiedPattern { .. }
            | LogicalPlan::Explain { .. }
            | LogicalPlan::LocyProgram { .. }
            | LogicalPlan::LocyFold { .. }
            | LogicalPlan::LocyBestBy { .. }
            | LogicalPlan::LocyPriority { .. }
            | LogicalPlan::LocyDerivedScan { .. }
            | LogicalPlan::LocyProject { .. }
            | LogicalPlan::LocyModelInvoke { .. }
            | LogicalPlan::LocyGenerate { .. }
            | LogicalPlan::Scan { .. }
            | LogicalPlan::FusedIndexScan { .. }
            | LogicalPlan::ExtIdLookup { .. }
            | LogicalPlan::ScanAll { .. }
            | LogicalPlan::ScanMainByLabels { .. }
            | LogicalPlan::VectorKnn { .. }
            | LogicalPlan::ProcedureCall { .. }
            | LogicalPlan::OuterRow { .. }
            | LogicalPlan::Empty
            | LogicalPlan::CreateVectorIndex { .. }
            | LogicalPlan::CreateSparseIndex { .. }
            | LogicalPlan::CreateInvertedIndex { .. }
            | LogicalPlan::CreateFullTextIndex { .. }
            | LogicalPlan::CreateScalarIndex { .. }
            | LogicalPlan::CreateJsonFtsIndex { .. }
            | LogicalPlan::DropIndex { .. }
            | LogicalPlan::ShowIndexes { .. }
            | LogicalPlan::Backup { .. }
            | LogicalPlan::ShowDatabase
            | LogicalPlan::ShowConfig
            | LogicalPlan::ShowStatistics
            | LogicalPlan::Vacuum
            | LogicalPlan::Checkpoint
            | LogicalPlan::CopyTo { .. }
            | LogicalPlan::CopyFrom { .. }
            | LogicalPlan::CreateLabel(_)
            | LogicalPlan::CreateEdgeType(_)
            | LogicalPlan::AlterLabel(_)
            | LogicalPlan::AlterEdgeType(_)
            | LogicalPlan::DropLabel(_)
            | LogicalPlan::DropEdgeType(_)
            | LogicalPlan::CreateConstraint(_)
            | LogicalPlan::DropConstraint(_)
            | LogicalPlan::ShowConstraints(_) => {}
        }
    }

    /// Narrows below `input`, then `input` itself: its rows are about to be
    /// multiplied, and `reads` is all that is read of them.
    fn narrow_input(&self, input: &mut LogicalPlan, reads: &Reads, clause: &HashSet<String>) {
        let unread = self.unread(input, reads, clause, |_| false);
        self.narrow(input, reads, clause);
        // A scan reads only the columns someone asked for.
        if !is_scan(input) {
            Self::drop_from(input, unread);
        }
    }

    /// The columns of `plan` that `reads` leaves out, apart from the variables
    /// `rebound` names: those mean something else above.
    fn unread(
        &self,
        plan: &LogicalPlan,
        reads: &Reads,
        clause: &HashSet<String>,
        rebound: impl Fn(&str) -> bool,
    ) -> UnreadColumns {
        let mut unread = UnreadColumns::default();
        if reads.everything {
            return unread;
        }
        let bound = crate::query::df_planner::collect_plan_variables(plan);
        if bound.iter().any(|name| clause.contains(name)) {
            return unread;
        }
        for name in bound {
            let baked_id = name
                .strip_suffix("._vid")
                .is_some_and(|base| !base.is_empty());
            if baked_id || rebound(&name) {
                continue;
            }
            let is_end_of_read_relationship = self
                .endpoints
                .iter()
                .any(|(step, ends)| ends.contains(&name) && reads.reads(step));
            if let Some(properties) = reads.only_properties(&name) {
                unread
                    .partly_read
                    .insert(name, properties.iter().cloned().collect());
            } else if !reads.reads(&name) {
                if is_end_of_read_relationship {
                    unread.partly_read.insert(name, BTreeSet::new());
                } else {
                    unread.variables.insert(name);
                }
            }
        }
        unread
    }

    fn drop_from(plan: &mut LogicalPlan, unread: UnreadColumns) {
        if unread.is_empty() {
            return;
        }
        let input = Box::new(std::mem::replace(plan, LogicalPlan::Empty));
        *plan = LogicalPlan::DropColumns { input, unread };
    }
}

/// Whether `plan` is a scan of stored rows, or no rows of its own.
fn is_scan(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Scan { .. }
            | LogicalPlan::FusedIndexScan { .. }
            | LogicalPlan::FusedIndexScanWrapped { .. }
            | LogicalPlan::ExtIdLookup { .. }
            | LogicalPlan::ScanAll { .. }
            | LogicalPlan::ScanMainByLabels { .. }
            | LogicalPlan::VectorKnn { .. }
            | LogicalPlan::Empty
    )
}
