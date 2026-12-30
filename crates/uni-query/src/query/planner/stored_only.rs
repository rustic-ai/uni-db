// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Tests for a plugin's label on nodes that only the graph stores.
//!
//! A pattern without a label reads stored nodes only, since the rows of a plugin
//! are read by naming its label. `MATCH (n) WHERE n:Station OR n:City` names it,
//! and is planned as `(n:Station|City)` is. In a larger condition
//! (`n:Station AND n.x = 1 OR n:City`, `NOT n:Station`, a `CASE`) the label only
//! tests nodes that cannot have it. [`tests_no_node_passes`] finds those tests,
//! so that the statement can say so.

// Rust guideline compliant

use super::required::{Reads, reads_of_node};
use super::*;

impl PlannerEnv {
    /// Whether a pattern that names the label `name` reads the rows of a plugin.
    fn reads_plugin_label(&self, name: &str) -> bool {
        use uni_common::core::name_claims::NameClaims;
        if self.schema.resolve_label(name).is_some() {
            return false;
        }
        // `claims` asks the replacement scans whatever the session has set, but
        // without the setting its patterns do not read them.
        if self.replacement_scans {
            return self.plugin_registry.claims(NameKind::Label, name);
        }
        self.plugin_registry
            .catalogs()
            .iter()
            .any(|catalog| catalog.resolve_label(name).is_some())
    }

    /// Whether any plugin could serve a label.
    fn may_read_plugin_labels(&self) -> bool {
        !self.plugin_registry.catalogs().is_empty()
            || (self.replacement_scans && !self.plugin_registry.replacement_scans().is_empty())
    }
}

/// The label tests in `plan` that no node can pass: a plugin serves the label,
/// and the variable is a node read by a pattern without one.
///
/// Each is a variable, as the plan calls it, and a label. A plugin may be
/// remote, and is asked once for each label.
pub(crate) fn tests_no_node_passes(plan: &LogicalPlan, env: &PlannerEnv) -> Vec<(String, String)> {
    let mut found = Vec::new();
    if env.may_read_plugin_labels() {
        collect(plan, &[], &mut found);
        let mut served: HashMap<String, bool> = HashMap::new();
        found.retain(|(_, label)| {
            *served
                .entry(label.clone())
                .or_insert_with(|| env.reads_plugin_label(label))
        });
    }
    found
}

/// Adds the label tests of `plan` and the nodes below it whose variable is a
/// node of an unlabeled scan.
///
/// `outer` holds the rows that the subqueries around `plan` run for, the
/// innermost last.
fn collect<'p>(
    plan: &'p LogicalPlan,
    outer: &[&'p LogicalPlan],
    found: &mut Vec<(String, String)>,
) {
    let mut reads = Reads::default();
    reads_of_node(plan, &mut reads);
    for (variable, label) in reads.label_tests {
        let is_stored = match plan {
            LogicalPlan::ScanAll { variable: own, .. } => *own == variable,
            _ => children_in_scope(plan, outer)
                .iter()
                .any(|(child, outer)| is_stored_node(child, &variable, outer)),
        };
        if is_stored && !found.contains(&(variable.clone(), label.clone())) {
            found.push((variable, label));
        }
    }
    for (child, outer) in children_in_scope(plan, outer) {
        collect(child, &outer, found);
    }
}

/// The children of `plan`, each with the outer rows it runs for.
fn children_in_scope<'p>(
    plan: &'p LogicalPlan,
    outer: &[&'p LogicalPlan],
) -> Vec<(&'p LogicalPlan, Vec<&'p LogicalPlan>)> {
    let children = plan.children();
    // A subquery runs for the rows of the plan's other child.
    let runs_for = match plan {
        LogicalPlan::Apply { input, .. }
        | LogicalPlan::SubqueryCall { input, .. }
        | LogicalPlan::SubqueryJoin { input, .. } => Some(&**input),
        _ => None,
    };
    children
        .into_iter()
        .enumerate()
        .map(|(at, child)| {
            let mut scope = outer.to_vec();
            if at > 0 {
                scope.extend(runs_for);
            }
            (child, scope)
        })
        .collect()
}

/// Whether `var` in the rows of `plan` is a node of an unlabeled scan.
///
/// Within one scope a name is bound once, so finding the scan is enough. A scope
/// ends at a projection or a grouping, which may also give the node a new name.
fn is_stored_node(plan: &LogicalPlan, var: &str, outer: &[&LogicalPlan]) -> bool {
    match plan {
        LogicalPlan::ScanAll { variable, .. } => variable == var,
        LogicalPlan::Project { input, projections } => projections.iter().any(|(expr, alias)| {
            matches!(expr, Expr::Variable(name)
                    if alias.as_deref().unwrap_or(name) == var
                        && is_stored_node(input, name, outer))
        }),
        LogicalPlan::Aggregate {
            input, group_by, ..
        } => {
            group_by
                .iter()
                .any(|key| matches!(key, Expr::Variable(name) if name == var))
                && is_stored_node(input, var, outer)
        }
        LogicalPlan::OuterRow { variables } => {
            variables.iter().any(|imported| imported.name == var)
                && outer
                    .split_last()
                    .is_some_and(|(rows, outer)| is_stored_node(rows, var, outer))
        }
        _ => children_in_scope(plan, outer)
            .iter()
            .any(|(child, outer)| is_stored_node(child, var, outer)),
    }
}
