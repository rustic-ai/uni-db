// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Where a `WHERE` conjunct is applied: at the node that binds its variable, or above.
//!
//! [`binding_site`] is the only way to find that node. It descends from the
//! clause's plan and stops at the first node that gives the variable its value,
//! crossing only nodes a filter commutes with. [`QueryPlanner::place`] edits the
//! node it returns, and reports whether it did. A conjunct leaves the `WHERE`
//! only when `place` answered `true` for it, so no separate check can disagree
//! with the edit about what was handled.
//!
//! Two things make "the scan of that name" the wrong node:
//!
//! - **Scope.** `MATCH (c:C) WITH 1 AS one MATCH (c:X) WHERE c.x = 1` has two
//!   scans binding `c`. A `Project` is crossed only for a variable it passes on
//!   under its own name, so the dropped or renamed one is never reached.
//! - **`OPTIONAL MATCH`.** An optional scan or step answers a filter nothing
//!   passes with a NULL row. That is right for its own clause's `WHERE` and
//!   wrong for a later one, which drops the row. See [`Reader`].

// Rust guideline compliant

use super::*;

/// On whose behalf a binding node is looked up.
#[derive(Debug, Clone, Copy)]
pub(super) enum Reader<'a> {
    /// Only asks which node binds the variable; nothing is moved there.
    Lookup,
    /// A `WHERE` that drops the rows it rejects. It never reaches a node that
    /// null-extends instead.
    Mandatory,
    /// The `WHERE` of an `OPTIONAL MATCH` that binds these variables. It
    /// null-extends, so it reaches only a node of its own clause that does too.
    OwnOptional(&'a HashSet<String>),
}

impl Reader<'_> {
    /// Whether a predicate over `var` may move into a node that null-extends
    /// (`optional`) or drops (`!optional`) the rows it rejects.
    fn admits(&self, var: &str, optional: bool) -> bool {
        match self {
            Reader::Lookup => true,
            Reader::Mandatory => !optional,
            Reader::OwnOptional(created) => optional && created.contains(var),
        }
    }
}

/// What to do to the node that binds a variable.
#[derive(Debug)]
pub(super) enum Edit {
    /// AND a predicate over the variable alone into the node's filter.
    Filter(Expr),
    /// Keep only relationships of these types.
    EdgeTypes(Vec<u32>),
    /// Scan the nodes with any of these labels instead of all nodes.
    LabelUnion(Vec<String>),
    /// Read the nearest neighbours of `query` instead of the whole label.
    Knn { property: String, query: Expr },
}

impl Edit {
    /// Whether the edit commutes with `Traverse`, `Sort` and the shortest-path
    /// operators. A top-K scan may not move below an operator that multiplies,
    /// drops or reorders its rows.
    fn crosses_operators(&self) -> bool {
        !matches!(self, Edit::Knn { .. })
    }
}

/// What a node is to a variable looked up from above it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Gives the variable its value.
    Binds,
    /// Passes the variable on unchanged and commutes with a filter over it.
    Passes,
    /// Neither: a filter over the variable stays above.
    Blocks,
}

/// The role of the node `plan`, its children aside.
///
/// Exhaustive: a variant that binds a name and is not classified as such would
/// let a filter reach an older variable of that name.
#[deny(clippy::wildcard_enum_match_arm)]
fn role(plan: &LogicalPlan, var: &str, reader: Reader<'_>, crosses_operators: bool) -> Role {
    let when = |admitted: bool, role: Role| if admitted { role } else { Role::Blocks };
    match plan {
        LogicalPlan::Scan {
            variable, optional, ..
        }
        | LogicalPlan::ScanAll {
            variable, optional, ..
        }
        | LogicalPlan::ScanMainByLabels {
            variable, optional, ..
        } => when(
            variable == var && reader.admits(var, *optional),
            Role::Binds,
        ),
        LogicalPlan::Traverse {
            target_variable,
            step_variable,
            path_variable,
            optional,
            ..
        } => {
            if target_variable == var
                || step_variable.as_deref() == Some(var)
                || path_variable.as_deref() == Some(var)
            {
                when(reader.admits(var, *optional), Role::Binds)
            } else {
                when(crosses_operators, Role::Passes)
            }
        }
        // Emits copies of its input's rows (one per path, none for a pair
        // without a path in a mandatory match), so a predicate over an endpoint
        // selects the same rows before the search, and saves searching for the
        // others. Not for the clause's own `WHERE` under OPTIONAL MATCH: there a
        // pair without a path is null-extended per entering row, by an operator
        // that must still see the endpoints that were tried.
        LogicalPlan::ShortestPath {
            path_variable,
            step_variable,
            ..
        }
        | LogicalPlan::AllShortestPaths {
            path_variable,
            step_variable,
            ..
        } => when(
            path_variable != var
                && step_variable.as_deref() != Some(var)
                && crosses_operators
                && !matches!(reader, Reader::OwnOptional(_)),
            Role::Passes,
        ),
        // Null-extends the rows it rejects when `var` is one of its optional
        // variables: past it, a rejected row's `var` is NULL, below it is not.
        LogicalPlan::Filter {
            optional_variables, ..
        } => when(
            !matches!(reader, Reader::Mandatory) || !optional_variables.contains(var),
            Role::Passes,
        ),
        // The one place a name can stop meaning what it meant.
        LogicalPlan::Project { projections, .. } => when(passes_on(projections, var), Role::Passes),
        LogicalPlan::CrossJoin { .. } => Role::Passes,
        LogicalPlan::Sort { .. } => when(crosses_operators, Role::Passes),
        // A filter does not commute with these, or nothing below is worth
        // reaching. Declining costs speed; it is never wrong.
        LogicalPlan::Limit { .. }
        | LogicalPlan::Aggregate { .. }
        | LogicalPlan::Distinct { .. }
        | LogicalPlan::Window { .. }
        | LogicalPlan::Unwind { .. }
        | LogicalPlan::Union { .. }
        | LogicalPlan::Apply { .. }
        | LogicalPlan::SubqueryCall { .. }
        | LogicalPlan::SubqueryJoin { .. }
        | LogicalPlan::RecursiveCTE { .. }
        | LogicalPlan::QuantifiedPattern { .. }
        | LogicalPlan::TraverseMainByType { .. }
        | LogicalPlan::BindZeroLengthPath { .. }
        | LogicalPlan::BindPath { .. }
        | LogicalPlan::FusedIndexScan { .. }
        | LogicalPlan::FusedIndexScanWrapped { .. }
        | LogicalPlan::MultiplicityInsensitive { .. }
        | LogicalPlan::ExtIdLookup { .. }
        | LogicalPlan::VectorKnn { .. }
        | LogicalPlan::ProcedureCall { .. }
        | LogicalPlan::OuterRow { .. }
        | LogicalPlan::Empty
        | LogicalPlan::Create { .. }
        | LogicalPlan::CreateBatch { .. }
        | LogicalPlan::Merge { .. }
        | LogicalPlan::Set { .. }
        | LogicalPlan::Remove { .. }
        | LogicalPlan::Delete { .. }
        | LogicalPlan::Foreach { .. }
        | LogicalPlan::Explain { .. }
        | LogicalPlan::LocyProgram { .. }
        | LogicalPlan::LocyFold { .. }
        | LogicalPlan::LocyBestBy { .. }
        | LogicalPlan::LocyPriority { .. }
        | LogicalPlan::LocyDerivedScan { .. }
        | LogicalPlan::LocyProject { .. }
        | LogicalPlan::LocyModelInvoke { .. }
        | LogicalPlan::LocyGenerate { .. }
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
        | LogicalPlan::ShowConstraints(_) => Role::Blocks,
    }
}

/// The node of `plan` that binds the variable `var` names above it, when a
/// filter over it on behalf of `reader` may move there.
///
/// A visible name is bound on one side of a `CrossJoin` only, so the sides are
/// searched in turn.
fn binding_site<'p>(
    plan: &'p mut LogicalPlan,
    var: &str,
    reader: Reader<'_>,
    crosses_operators: bool,
) -> Option<&'p mut LogicalPlan> {
    match role(plan, var, reader, crosses_operators) {
        Role::Binds => Some(plan),
        Role::Passes => plan
            .children_mut()
            .into_iter()
            .find_map(|child| binding_site(child, var, reader, crosses_operators)),
        Role::Blocks => None,
    }
}

/// [`binding_site`] for [`Reader::Lookup`], without moving anything.
pub(super) fn bound_by<'p>(plan: &'p LogicalPlan, var: &str) -> Option<&'p LogicalPlan> {
    match role(plan, var, Reader::Lookup, true) {
        Role::Binds => Some(plan),
        Role::Passes => plan
            .children()
            .into_iter()
            .find_map(|child| bound_by(child, var)),
        Role::Blocks => None,
    }
}

/// ANDs `predicate` into `filter`.
fn and_into(filter: &mut Option<Expr>, predicate: Expr) {
    *filter = Some(match filter.take() {
        Some(existing) => Expr::BinaryOp {
            left: Box::new(existing),
            op: BinaryOp::And,
            right: Box::new(predicate),
        },
        None => predicate,
    });
}

impl QueryPlanner {
    /// Applies `edit` to the node that binds `var`, and says whether it did.
    ///
    /// On `false` the plan is as it was, and the caller keeps the conjunct.
    pub(super) fn place(
        &self,
        plan: &mut LogicalPlan,
        var: &str,
        reader: Reader<'_>,
        edit: Edit,
    ) -> bool {
        let Some(site) = binding_site(plan, var, reader, edit.crosses_operators()) else {
            return false;
        };
        match (edit, site) {
            // A scan of an undeclared label (`ScanMainByLabels`) applies its
            // filter in full above the read, as the inline `(n:M {p: v})` does.
            (
                Edit::Filter(predicate),
                LogicalPlan::Scan { filter, .. }
                | LogicalPlan::ScanAll { filter, .. }
                | LogicalPlan::ScanMainByLabels { filter, .. },
            ) => {
                and_into(filter, predicate);
                true
            }
            // Only the target: `target_filter` cannot test the relationship or
            // the path. Only a mandatory step: an optional one drops the
            // target it rejects before the clause as a whole is decided.
            (
                Edit::Filter(predicate),
                LogicalPlan::Traverse {
                    target_variable,
                    target_filter,
                    optional: false,
                    ..
                },
            ) if target_variable.as_str() == var => {
                and_into(target_filter, predicate);
                true
            }
            (
                Edit::EdgeTypes(ids),
                LogicalPlan::Traverse {
                    step_variable,
                    edge_type_ids,
                    is_variable_length: false,
                    ..
                },
            ) if step_variable.as_deref() == Some(var) => {
                // An empty list would mean no restriction; leave the conjunct
                // to a filter that no row passes.
                if !edge_type_ids.iter().any(|id| ids.contains(id)) {
                    return false;
                }
                edge_type_ids.retain(|id| ids.contains(id));
                true
            }
            (
                Edit::LabelUnion(labels),
                site @ LogicalPlan::ScanAll {
                    optional: false, ..
                },
            ) => {
                self.scan_labels_instead(site, &labels);
                true
            }
            // One label is one scan, which may null-extend. A union of
            // optional scans would emit a NULL row for every empty branch.
            (Edit::LabelUnion(labels), site @ LogicalPlan::ScanAll { .. }) if labels.len() == 1 => {
                self.scan_labels_instead(site, &labels);
                true
            }
            (Edit::Knn { property, query }, site @ LogicalPlan::Scan { .. }) => {
                scan_nearest_instead(site, property, query);
                true
            }
            _ => false,
        }
    }

    /// Moves `conjunct` into the scan or step that binds the one variable it reads.
    ///
    /// What qualifies is what a scan can evaluate: a property of the variable
    /// against a constant ([`PredicateAnalyzer`]).
    pub(super) fn place_filter(
        &self,
        plan: &mut LogicalPlan,
        conjunct: &Expr,
        vars: &[VariableInfo],
        reader: Reader<'_>,
    ) -> bool {
        vars.iter().any(|var| {
            PredicateAnalyzer::new()
                .pushable(conjunct, &var.name)
                .is_some_and(|p| self.place(plan, &var.name, reader, Edit::Filter(p)))
        })
    }

    /// Narrows the scan or step a label or type disjunction names.
    ///
    /// `n:A OR n:B` and `type(r) = 'A' OR type(r) = 'B'` mean the inline
    /// `(n:A|B)` and `[r:A|B]`, which read only those labels and types.
    pub(super) fn place_disjunction(
        &self,
        plan: &mut LogicalPlan,
        conjunct: &Expr,
        vars: &[VariableInfo],
        reader: Reader<'_>,
    ) -> bool {
        vars.iter().any(|var| {
            if let Some(labels) = try_label_or_to_union(conjunct, &var.name) {
                return self.place(plan, &var.name, reader, Edit::LabelUnion(labels));
            }
            let ids: Option<Vec<u32>> =
                try_type_or_to_union(conjunct, &var.name).and_then(|types| {
                    types
                        .iter()
                        .map(|t| self.env.schema.edge_types.get(t).map(|meta| meta.id))
                        .collect()
                });
            ids.is_some_and(|ids| self.place(plan, &var.name, reader, Edit::EdgeTypes(ids)))
        })
    }

    /// Moves `conjunct` below a procedure call whose results it does not read,
    /// so the call runs only for the rows that pass.
    pub(super) fn place_below_call(
        &self,
        plan: &mut LogicalPlan,
        conjunct: &Expr,
        vars: &[VariableInfo],
    ) -> bool {
        let Some(reads) = movable_variables(conjunct) else {
            return false;
        };
        let Some(input) = call_input(plan, &reads) else {
            return false;
        };
        if !self.place_filter(input, conjunct, vars, Reader::Mandatory)
            && !self.place_below_call(input, conjunct, vars)
        {
            let below = std::mem::replace(input, LogicalPlan::Empty);
            *input = LogicalPlan::Filter {
                input: Box::new(below),
                predicate: conjunct.clone(),
                optional_variables: HashSet::new(),
            };
        }
        true
    }

    /// Replaces a `ScanAll` with a union of one scan per label.
    fn scan_labels_instead(&self, site: &mut LogicalPlan, labels: &[String]) {
        let LogicalPlan::ScanAll {
            variable,
            filter,
            optional,
        } = std::mem::replace(site, LogicalPlan::Empty)
        else {
            unreachable!("the caller matched a ScanAll");
        };
        // With an undeclared label, or labels whose properties differ, every
        // branch reads the main table, so all have one schema. Otherwise the
        // union's branches disagree about columns (rustic-ai/uni-db#62).
        let share_schema = self.label_branches_share_property_schema(labels);
        let branch = |label: &String| {
            let declared = share_schema
                .then(|| self.env.schema.get_label_case_insensitive(label))
                .flatten();
            match declared {
                Some(meta) => LogicalPlan::Scan {
                    label_id: meta.id,
                    labels: vec![label.clone()],
                    variable: variable.clone(),
                    filter: filter.clone(),
                    optional,
                },
                None => LogicalPlan::ScanMainByLabels {
                    labels: vec![label.clone()],
                    variable: variable.clone(),
                    filter: filter.clone(),
                    optional,
                },
            }
        };
        *site = labels
            .iter()
            .map(branch)
            .reduce(|left, right| LogicalPlan::Union {
                left: Box::new(left),
                right: Box::new(right),
                all: false,
            })
            .expect("a disjunction has labels");
    }
}

/// Replaces a `Scan` with a top-K `VectorKnn`, for `n.property ~= query`.
///
/// `K` is left unset (the configured default); a `LIMIT` planned later may size
/// it, see [`QueryPlanner::size_knn_from_limit`]. An optional scan becomes an
/// optional `VectorKnn`, which emits one NULL row when nothing qualifies.
fn scan_nearest_instead(site: &mut LogicalPlan, property: String, query: Expr) {
    let LogicalPlan::Scan {
        label_id,
        variable,
        filter,
        optional,
        ..
    } = std::mem::replace(site, LogicalPlan::Empty)
    else {
        unreachable!("the caller matched a Scan");
    };
    *site = LogicalPlan::VectorKnn {
        label_id,
        variable: variable.clone(),
        property,
        query,
        k: None,
        optional,
    };
    // A filter already in the scan (an inline property map) stays above the
    // KNN: it narrows the top K. An optional one null-extends there, as it did
    // inside the scan.
    if let Some(predicate) = filter {
        let knn = std::mem::replace(site, LogicalPlan::Empty);
        *site = LogicalPlan::Filter {
            input: Box::new(knn),
            predicate,
            optional_variables: optional.then_some(variable).into_iter().collect(),
        };
    }
}

/// The input of the nearest procedure call that binds none of `reads`, when a
/// filter over all of them may move there.
fn call_input<'p>(
    plan: &'p mut LogicalPlan,
    reads: &HashSet<String>,
) -> Option<&'p mut LogicalPlan> {
    if let LogicalPlan::Apply { input, .. } = plan {
        // Every name must come from the input: a name of the call's results, or
        // one bound on the way here, is not among them.
        let bound = crate::query::df_planner::collect_plan_variables(input);
        return reads.is_subset(&bound).then_some(&mut **input);
    }
    let crossed = reads
        .iter()
        .all(|v| role(plan, v, Reader::Mandatory, true) == Role::Passes);
    if !crossed {
        return None;
    }
    plan.children_mut()
        .into_iter()
        .find_map(|child| call_input(child, reads))
}

/// The variables `conjunct` reads, or `None` when it must stay where it is.
///
/// It stays when it reads no variable, or reads some that cannot be listed (a
/// subquery), or when evaluating it for fewer rows could change its answer.
fn movable_variables(conjunct: &Expr) -> Option<HashSet<String>> {
    /// Whether every function called is a built-in that is a function of its
    /// arguments. A dotted name is a plugin's or a temporal one, which may
    /// not be.
    fn repeatable(expr: &Expr) -> bool {
        if let Expr::FunctionCall { name, .. } = expr
            && (name.contains('.')
                || ["rand", "random", "randomuuid", "timestamp"]
                    .iter()
                    .any(|f| name.eq_ignore_ascii_case(f)))
        {
            return false;
        }
        let mut all = true;
        expr.for_each_child(&mut |child| all = all && repeatable(child));
        all
    }
    crate::query::df_graph::expr_compiler::free_variables(conjunct)
        .filter(|reads| !reads.is_empty() && repeatable(conjunct))
}
