// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Gives ALONG and FOLD names that also name another column names of their own.
//!
//! A rule's rows are one table: before the FOLD it holds the YIELD columns, and
//! the FOLD's inputs under the FOLD variables, and an ALONG value is written
//! out where its name is read. So `ALONG c = e.c YIELD KEY a, b.c AS c` has two
//! values for one column, and yielded `e.c`; `FOLD c = SUM(e.c) YIELD KEY b.c
//! AS c, c AS s` grouped by the values it sums. Each name means one thing where
//! it is written, by the slot it stands in, so the inner one is renamed there
//! and no later stage has to tell them apart.

// Rust guideline compliant

use std::collections::HashSet;

use uni_cypher::ast::Expr;
use uni_cypher::locy_ast::{RuleCondition, RuleOutput, YieldClause, resolve_yield_column_names};
use uni_cypher::visit::reads_of;

use super::scope::key_variables;
use super::warded::extract_pattern_variables;
use crate::scoped_names::{OuterNames, replace_outer_names};
use crate::types::{CompiledClause, CompiledRule};

/// Renames the ALONG and FOLD names of `rule` that another column has too.
///
/// In all clauses alike: they are unioned, and share one FOLD.
pub(super) fn separate_names(rule: &mut CompiledRule) {
    let along = colliding(rule, along_collisions);
    let folds = colliding(rule, fold_collisions);
    if along.is_empty() && folds.is_empty() {
        return;
    }
    for clause in &mut rule.clauses {
        rename_clause(clause, &along, &folds);
    }
}

/// The names `find` reports for any clause of `rule`.
fn colliding(
    rule: &CompiledRule,
    find: fn(&CompiledClause, &YieldClause) -> Vec<String>,
) -> HashSet<String> {
    rule.clauses
        .iter()
        .filter_map(|clause| match &clause.output {
            RuleOutput::Yield(yc) => Some((clause, yc)),
            RuleOutput::Derive(_) => None,
        })
        .flat_map(|(clause, yc)| find(clause, yc))
        .collect()
}

/// Whether `expr` is the variable `name` and nothing more.
fn is_bare(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Variable(v) if v == name)
}

/// The ALONG names of `clause` that a YIELD column with another value has, or a
/// FOLD that aggregates anything but the ALONG value itself.
fn along_collisions(clause: &CompiledClause, yc: &YieldClause) -> Vec<String> {
    let columns = resolve_yield_column_names(&yc.items);
    let yielded_otherwise = |name: &str| {
        columns
            .iter()
            .zip(&yc.items)
            .any(|(column, item)| column == name && !is_bare(&item.expr, name))
    };
    let folded_otherwise = |name: &str| {
        clause.fold.iter().any(|fold| {
            fold.name == name
                && !matches!(
                    &fold.aggregate,
                    Expr::FunctionCall { args, .. }
                        if matches!(args.as_slice(), [arg] if is_bare(arg, name))
                )
        })
    };
    clause
        .along
        .iter()
        .map(|along| &along.name)
        .filter(|name| yielded_otherwise(name) || folded_otherwise(name))
        .cloned()
        .collect()
}

/// The FOLD names of `clause` that a column has which is not the FOLD's output,
/// or that a KEY reads, which is computed before the FOLD.
fn fold_collisions(clause: &CompiledClause, yc: &YieldClause) -> Vec<String> {
    let columns = resolve_yield_column_names(&yc.items);
    let folds = clause.fold.iter().map(|fold| &fold.name);
    let collides = |name: &String| {
        columns.iter().zip(&yc.items).any(|(column, item)| {
            let other = item.is_key || !is_bare(&item.expr, name);
            (column == name && other)
                || (item.is_key && !reads_of(&item.expr, [name.as_str()]).is_empty())
        })
    };
    folds.filter(|name| collides(name)).cloned().collect()
}

/// Writes the new names wherever `clause` reads or defines the old ones.
fn rename_clause(clause: &mut CompiledClause, along: &HashSet<String>, folds: &HashSet<String>) {
    let body = body_names(clause);
    let RuleOutput::Yield(yc) = &mut clause.output else {
        return;
    };
    // Only names the clause defines; the same name may be one of its body.
    let own_along: HashSet<String> = clause
        .along
        .iter()
        .map(|binding| binding.name.clone())
        .filter(|name| along.contains(name))
        .collect();
    let fold_names: HashSet<String> = clause.fold.iter().map(|f| f.name.clone()).collect();
    let own_folds: HashSet<String> = fold_names.intersection(folds).cloned().collect();

    let columns = resolve_yield_column_names(&yc.items);
    // What each kind of slot sees, which a subquery in it takes along.
    let folded: HashSet<String> = columns
        .iter()
        .zip(&yc.items)
        .filter(|(_, item)| item.is_key)
        .map(|(column, _)| column.clone())
        .chain(fold_names.iter().cloned())
        .chain(key_variables(&yc.items).map(|(variable, _)| variable.to_string()))
        .collect();

    let before_fold = |expr: &mut Expr| {
        replace(expr, &own_along, &body, along_name);
    };
    let after_fold = |expr: &mut Expr| {
        replace(expr, &own_folds, &folded, fold_name);
    };
    let reads_fold =
        |expr: &Expr| !reads_of(expr, fold_names.iter().map(String::as_str)).is_empty();

    if let Some(best_by) = &mut clause.best_by {
        for item in &mut best_by.items {
            // A column's name on its own is that column.
            if matches!(&item.expr, Expr::Variable(v) if columns.contains(v)) {
                continue;
            }
            if reads_fold(&item.expr) {
                after_fold(&mut item.expr);
            } else {
                before_fold(&mut item.expr);
            }
        }
    }
    for (item, column) in yc.items.iter_mut().zip(columns) {
        // The column keeps the name it has from the expression as written, and
        // so do those named beside it.
        item.alias = Some(column);
        if !item.is_key && reads_fold(&item.expr) {
            after_fold(&mut item.expr);
        } else {
            before_fold(&mut item.expr);
        }
    }
    for condition in clause.having.iter_mut().chain(&mut clause.require) {
        after_fold(condition);
    }
    for fold in &mut clause.fold {
        before_fold(&mut fold.aggregate);
        if folds.contains(&fold.name) {
            fold.name = fold_name(&fold.name);
        }
    }
    // An ALONG expression sees no other ALONG name, and `prev.c` is a column of
    // the referenced rule.
    for binding in &mut clause.along {
        if along.contains(&binding.name) {
            binding.name = along_name(&binding.name);
        }
    }
}

fn along_name(name: &str) -> String {
    format!("__along_{name}")
}

fn fold_name(name: &str) -> String {
    format!("__fold_{name}")
}

/// The names that the body of `clause` binds, for the slots before its FOLD.
///
/// A clause that references a rule the compiler does not have has no binding
/// plan yet, and the value columns of that rule are not listed.
fn body_names(clause: &CompiledClause) -> HashSet<String> {
    let mut names = extract_pattern_variables(&clause.match_pattern);
    names.extend(clause.along.iter().map(|binding| binding.name.clone()));
    if let Some(plan) = clause.binding.plan() {
        names.extend(plan.scope.keys().cloned());
        names.extend(plan.exposure.keys().cloned());
        return names;
    }
    for condition in &clause.where_conditions {
        match condition {
            RuleCondition::IsReference(is_ref) if !is_ref.negated => {
                names.extend(is_ref.subjects.iter().chain(&is_ref.target).cloned());
            }
            RuleCondition::Generator(generator) => names.extend(generator.outputs.iter().cloned()),
            RuleCondition::IsReference(_) | RuleCondition::Expression(_) => {}
        }
    }
    names
}

/// Gives the names of `renamed` that `expr` reads from outside, where `bound`
/// are the names there, the ones that `new_name` makes of them.
fn replace(
    expr: &mut Expr,
    renamed: &HashSet<String>,
    bound: &HashSet<String>,
    new_name: fn(&str) -> String,
) {
    let written = std::mem::replace(expr, Expr::Wildcard);
    *expr = replace_outer_names(
        written,
        OuterNames {
            replace: &|name| {
                renamed
                    .contains(name)
                    .then(|| Expr::Variable(new_name(name)))
            },
            bound: &|name| bound.contains(name),
        },
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile;
    use uni_cypher::parse_locy;

    /// The compiled clauses of the rule `r` of `program`.
    fn clauses(program: &str) -> Vec<CompiledClause> {
        let program = parse_locy(program).expect("the program parses");
        let compiled = compile(&program).expect("the program compiles");
        compiled.rule_catalog["r"].clauses.clone()
    }

    /// Each YIELD column of `clause` with its expression as text.
    fn yields(clause: &CompiledClause) -> Vec<(String, String)> {
        let RuleOutput::Yield(yc) = &clause.output else {
            panic!("the clause yields");
        };
        resolve_yield_column_names(&yc.items)
            .into_iter()
            .zip(&yc.items)
            .map(|(name, item)| (name, item.expr.to_string_repr()))
            .collect()
    }

    fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
        of.iter()
            .map(|(a, b)| ((*a).to_string(), (*b).to_string()))
            .collect()
    }

    /// Names that mean one thing in the whole rule stay as written.
    #[test]
    fn names_without_a_collision_are_kept() {
        let r = clauses(
            "CREATE RULE r AS MATCH (a)-[e:E]->(b) ALONG d = e.c FOLD d = SUM(d) \
             YIELD KEY b, d",
        );
        assert_eq!(r[0].along[0].name, "d");
        assert_eq!(r[0].fold[0].name, "d");
        assert_eq!(yields(&r[0]), pairs(&[("b", "b"), ("d", "d")]));
    }

    /// An ALONG name that another YIELD column has is renamed in every clause,
    /// and each column keeps its name.
    #[test]
    fn an_along_name_of_another_column_is_renamed() {
        let r = clauses(
            "CREATE RULE r AS MATCH (a)-[e:E]->(b) ALONG c = e.c \
             BEST BY c + 1 ASC, c ASC YIELD KEY a, b.c AS c, c AS x \
             CREATE RULE r AS MATCH (a)-[e:F]->(b) ALONG c = e.c \
             BEST BY c + 1 ASC, c ASC YIELD KEY a, c, c AS x",
        );
        for clause in &r {
            assert_eq!(clause.along[0].name, "__along_c");
            let best_by: Vec<String> = clause
                .best_by
                .iter()
                .flat_map(|b| &b.items)
                .map(|item| item.expr.to_string_repr())
                .collect();
            assert_eq!(best_by, ["__along_c + 1", "c"]);
        }
        assert_eq!(
            yields(&r[0]),
            pairs(&[("a", "a"), ("c", "b.c"), ("x", "__along_c")])
        );
        assert_eq!(
            yields(&r[1]),
            pairs(&[("a", "a"), ("c", "__along_c"), ("x", "__along_c")])
        );
    }

    /// A FOLD name that a KEY has is renamed where it stands after the FOLD,
    /// and an ALONG name only in what is computed before it.
    #[test]
    fn fold_names_are_renamed_after_the_fold() {
        let r = clauses(
            "CREATE RULE r AS MATCH (a)-[e:E]->(b) ALONG c = e.c FOLD c = SUM(c) \
             WHERE c > 7 YIELD KEY b.c AS c, c AS s",
        );
        let clause = &r[0];
        assert_eq!(clause.along[0].name, "__along_c");
        assert_eq!(clause.fold[0].name, "__fold_c");
        assert_eq!(clause.fold[0].aggregate.to_string_repr(), "SUM(__along_c)");
        assert_eq!(clause.having[0].to_string_repr(), "__fold_c > 7");
        assert_eq!(yields(clause), pairs(&[("c", "b.c"), ("s", "__fold_c")]));
    }
}
