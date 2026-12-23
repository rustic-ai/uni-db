// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A parameter given a name by `WITH` is read as the parameter.
//!
//! `WITH $l AS l UNWIND $i AS i CREATE (:R {v: l[i]})` made `l` a column: the
//! list was copied into every row and decoded from every row again, where
//! `$l[i]` reads the one list the statement holds (#370). A parameter has one
//! value for the whole statement, so an expression that names `l` means the same
//! with `$l` in its place. [`super::drop_unread_columns`] then finds `l` unread.
//!
//! An expression that is also a column's name (a sort key, a grouping key) is left
//! alone, and so is one that holds a subquery.

// Rust guideline compliant

use super::*;

/// The parameter `var` is another name for in the rows of `plan`.
///
/// Exhaustive about the nodes it looks through: one that binds `var` must not be
/// taken for one that passes it on.
fn parameter_named<'p>(plan: &'p LogicalPlan, var: &str) -> Option<&'p str> {
    match plan {
        LogicalPlan::Project { input, projections } => {
            let (expr, _) = projections.iter().find(|(expr, alias)| match alias {
                Some(alias) => alias == var,
                None => matches!(expr, Expr::Variable(name) if name == var),
            })?;
            match expr {
                Expr::Parameter(name) => Some(name),
                Expr::Variable(name) => parameter_named(input, name),
                _ => None,
            }
        }
        LogicalPlan::Unwind {
            input, variable, ..
        } => (variable != var).then(|| parameter_named(input, var))?,
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Distinct { input } => parameter_named(input, var),
        // They bind nodes, relationships and paths. A name that is one of those
        // was not bound to a parameter below, or the clause would not plan.
        LogicalPlan::Traverse { input, .. }
        | LogicalPlan::TraverseMainByType { input, .. }
        | LogicalPlan::Create { input, .. }
        | LogicalPlan::CreateBatch { input, .. }
        | LogicalPlan::Merge { input, .. }
        | LogicalPlan::Set { input, .. }
        | LogicalPlan::Remove { input, .. }
        | LogicalPlan::Delete { input, .. }
        | LogicalPlan::Foreach { input, .. } => parameter_named(input, var),
        // A visible name is bound on one side only.
        LogicalPlan::CrossJoin { left, right } => {
            parameter_named(left, var).or_else(|| parameter_named(right, var))
        }
        // Everything else may bind `var`. Not looking further costs speed only.
        _ => None,
    }
}

/// `expr` with every free `var` replaced by `$parameter`, if that is possible.
fn with_parameter(expr: &Expr, var: &str, parameter: &str) -> Option<Expr> {
    /// Not a name a query can contain.
    const MARK: &str = "\u{0}parameter";

    fn names_item(expr: &Expr, var: &str) -> bool {
        let mut found = matches!(expr, Expr::MapProjection { items, .. } if items
            .iter()
            .any(|item| matches!(item, uni_cypher::ast::MapProjectionItem::Variable(v) if v == var)));
        expr.for_each_child(&mut |child| found = found || names_item(child, var));
        found
    }
    fn replace(expr: Expr, parameter: &str) -> Expr {
        if matches!(&expr, Expr::Variable(name) if name == MARK) {
            return Expr::Parameter(parameter.to_string());
        }
        expr.map_children(&mut |child| replace(child, parameter))
    }

    if names_item(expr, var) {
        return None;
    }
    Some(replace(expr.substitute_variable(var, MARK), parameter))
}

/// Rewrites `expr` over the rows of `input`; whether it changed.
fn in_expr(expr: &mut Expr, input: &LogicalPlan, shadowed: &[&str]) -> bool {
    let free = expr.free_variables();
    if !free.complete {
        return false;
    }
    let mut changed = false;
    for name in &free.names {
        if !shadowed.contains(&name.as_str())
            && let Some(parameter) = parameter_named(input, name)
            && let Some(rewritten) = with_parameter(expr, name, parameter)
        {
            *expr = rewritten;
            changed = true;
        }
    }
    changed
}

fn in_pattern(pattern: &mut Pattern, input: &LogicalPlan, shadowed: &[&str]) {
    fn in_path(path: &mut PathPattern, input: &LogicalPlan, shadowed: &[&str]) {
        for element in &mut path.elements {
            let properties = match element {
                PatternElement::Node(node) => &mut node.properties,
                PatternElement::Relationship(rel) => &mut rel.properties,
                PatternElement::Parenthesized { pattern, .. } => {
                    in_path(pattern, input, shadowed);
                    continue;
                }
            };
            if let Some(properties) = properties {
                in_expr(properties, input, shadowed);
            }
        }
    }
    for path in &mut pattern.paths {
        in_path(path, input, shadowed);
    }
}

fn in_set_items(items: &mut [SetItem], input: &LogicalPlan, shadowed: &[&str]) {
    for item in items {
        match item {
            SetItem::Property { value, .. }
            | SetItem::Variable { value, .. }
            | SetItem::VariablePlus { value, .. } => {
                in_expr(value, input, shadowed);
            }
            SetItem::Labels { .. } => {}
        }
    }
}

/// Rewrites the clauses of a `FOREACH` body, whose rows are those of `input`.
fn in_foreach_body(step: &mut LogicalPlan, input: &LogicalPlan, shadowed: &[&str]) {
    match step {
        LogicalPlan::Create { pattern, .. } => in_pattern(pattern, input, shadowed),
        LogicalPlan::CreateBatch { patterns, .. } => {
            for pattern in patterns {
                in_pattern(pattern, input, shadowed);
            }
        }
        LogicalPlan::Merge {
            pattern,
            on_match,
            on_create,
            ..
        } => {
            in_pattern(pattern, input, shadowed);
            for set in on_match.iter_mut().chain(on_create) {
                in_set_items(&mut set.items, input, shadowed);
            }
        }
        LogicalPlan::Set { items, .. } => in_set_items(items, input, shadowed),
        LogicalPlan::Foreach {
            variable,
            list,
            body,
            ..
        } => {
            in_expr(list, input, shadowed);
            let mut shadowed = shadowed.to_vec();
            shadowed.push(variable);
            for step in body {
                in_foreach_body(step, input, &shadowed);
            }
            return;
        }
        _ => {}
    }
    for child in step.children_mut() {
        in_foreach_body(child, input, shadowed);
    }
}

/// Reads renamed parameters as parameters in the expressions of `plan`.
pub(super) fn read_renamed_parameters(plan: &mut LogicalPlan) {
    // Bottom up: a name for a name for a parameter is found either way, and the
    // inputs are looked at, not changed, from above.
    in_aggregate(plan);
    match plan {
        LogicalPlan::Project { input, projections } => {
            for (expr, alias) in projections {
                // A bare name keeps the column's type and its other names.
                if matches!(expr, Expr::Variable(_)) {
                    continue;
                }
                let name = expr.to_string_repr();
                if in_expr(expr, input, &[]) {
                    alias.get_or_insert(name);
                }
            }
        }
        LogicalPlan::Unwind { input, expr, .. } => {
            in_expr(expr, input, &[]);
        }
        LogicalPlan::Filter {
            input, predicate, ..
        } => {
            in_expr(predicate, input, &[]);
        }
        LogicalPlan::Create { input, pattern } => in_pattern(pattern, input, &[]),
        LogicalPlan::CreateBatch { input, patterns } => {
            for pattern in patterns {
                in_pattern(pattern, input, &[]);
            }
        }
        LogicalPlan::Merge {
            input,
            pattern,
            on_match,
            on_create,
        } => {
            in_pattern(pattern, input, &[]);
            for set in on_match.iter_mut().chain(on_create) {
                in_set_items(&mut set.items, input, &[]);
            }
        }
        LogicalPlan::Set { input, items } => in_set_items(items, input, &[]),
        LogicalPlan::Foreach {
            input,
            variable,
            list,
            body,
        } => {
            in_expr(list, input, &[]);
            for step in body {
                in_foreach_body(step, input, &[variable]);
            }
        }
        _ => {}
    }
    for child in plan.children_mut() {
        read_renamed_parameters(child);
    }
}

/// Rewrites the arguments of an aggregation's functions.
///
/// The nodes above know each result by the text of its call, so a projection
/// gives `count($l[i])` its old name `count(l[i])` back. Only with grouping keys
/// that are plain names, which a projection passes on unchanged.
fn in_aggregate(plan: &mut LogicalPlan) {
    let LogicalPlan::Aggregate {
        input,
        group_by,
        aggregates,
    } = plan
    else {
        return;
    };
    if !group_by.iter().all(|key| matches!(key, Expr::Variable(_))) {
        return;
    }
    let names: Vec<String> = aggregates.iter().map(Expr::to_string_repr).collect();
    let mut rewritten = aggregates.clone();
    let mut changed = false;
    for aggregate in &mut rewritten {
        changed |= in_expr(aggregate, input, &[]);
    }
    // `count(l[i])` beside `count($l[i])` would become two columns of one name.
    let distinct: HashSet<String> = rewritten.iter().map(Expr::to_string_repr).collect();
    if !changed || distinct.len() < rewritten.len() {
        return;
    }
    *aggregates = rewritten;
    let keys = group_by.iter().map(|key| (key.clone(), None));
    let results = aggregates
        .iter()
        .zip(names)
        .map(|(aggregate, name)| (Expr::Variable(aggregate.to_string_repr()), Some(name)));
    let projections = keys.chain(results).collect();
    let input = Box::new(std::mem::replace(plan, LogicalPlan::Empty));
    *plan = LogicalPlan::Project { input, projections };
}
