// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Compile-time scope checking of Locy expressions.
//!
//! Every expression slot of a rule except the inside of ALONG is parsed as
//! plain Cypher, so neither a Locy construct written there (`prev.x`) nor a
//! misspelt variable was caught by the compiler: one failed at run time with
//! "No field named …", and in the slots the in-memory evaluator runs (a
//! command's WHERE) an unbound variable was NULL and the command silently
//! matched nothing. This pass checks each slot against the variables visible
//! there at run time.
//!
//! What each slot sees:
//!
//! * the rule body (WHERE, generator arguments, DERIVE properties): the
//!   clause's binding-plan scope — the MATCH pattern's variables, positive IS
//!   references' subjects and targets, generator outputs — and the value
//!   columns the plan exposes uniquely by their bare name
//!   ([`crate::binding_plan`]). A value column two references expose is not
//!   in scope; reading one is the plan's `AmbiguousRuleColumn`, raised
//!   before this pass. KEY columns are never exposed;
//! * ALONG, FOLD arguments and YIELD items: the body plus ALONG names;
//! * BEST BY: also the FOLD outputs and the rule's YIELD columns;
//! * a YIELD item over a FOLD output, the post-FOLD WHERE and REQUIRE: only
//!   what the folded batch holds, the KEY columns under their YIELD names and
//!   the FOLD outputs under their names and YIELD aliases. A body variable that
//!   is a KEY itself is that KEY, also where the YIELD renames it.
//!
//! Variables bound inside a comprehension, quantifier, `reduce` or subquery
//! are local to it and not checked; `$params` are not variables.
//!
//! This pass is the only reporter of an unbound name; the binding plan
//! decides what is bound, this pass says so when something is not.
//!
//! A clause that references a rule whose schema the compiler does not have
//! (an external or registered rule, or an outer rule seen from an ASSUME body)
//! has no binding plan yet and cannot list that rule's value columns, so its
//! body is checked only for `prev`.

// Rust guideline compliant

use std::collections::{HashMap, HashSet};

use uni_cypher::ast::Expr;
use uni_cypher::locy_ast::{
    DeriveClause, LocyExpr, LocyYieldItem, RuleCondition, RuleDefinition, RuleOutput,
    resolve_yield_column_names,
};
use uni_cypher::visit::{reads_of, unbound_name};

use super::errors::LocyCompileError;
use super::modules::{self, ModuleContext};
use super::warded::extract_pattern_variables;
use crate::binding_plan::{ClauseBindingPlan, Exposure, VarSource};
use crate::types::CompiledRule;

/// Checks every rule's expressions; see the module documentation.
///
/// Runs after the type checker's other passes, so a program they reject keeps
/// its error.
///
/// # Errors
///
/// [`LocyCompileError::PrevOutsideAlong`], [`LocyCompileError::UnboundVariable`]
/// or [`LocyCompileError::FoldNotAnAggregateCall`] for the first offending
/// expression, rules in name order.
pub(super) fn check_rule_scopes(
    rule_groups: &HashMap<String, Vec<&RuleDefinition>>,
    compiled_rules: &HashMap<String, CompiledRule>,
    module_ctx: &ModuleContext,
) -> Result<(), LocyCompileError> {
    let mut rule_names: Vec<&String> = rule_groups.keys().collect();
    rule_names.sort();
    for rule_name in rule_names {
        let clauses = compiled_rules.get(rule_name).map(|r| r.clauses.as_slice());
        for (index, def) in rule_groups[rule_name].iter().enumerate() {
            let plan = clauses
                .and_then(|c| c.get(index))
                .and_then(|c| c.binding.plan());
            check_clause(rule_name, def, plan, compiled_rules, module_ctx)?;
        }
    }
    Ok(())
}

/// One slot's expressions and the names visible to them.
struct Slot<'a> {
    name: &'static str,
    exprs: Vec<&'a Expr>,
    visible: HashSet<String>,
}

/// The names the body of a clause sees, and whether that set is complete.
///
/// With a binding plan, the plan's scope (YIELD aliases excluded: they name
/// a fact column, which does not exist while the body runs) plus its unique
/// exposures. Without one, every positive reference's subjects, targets and
/// value columns, and the set is open when a referenced rule is unknown.
fn body_scope(
    def: &RuleDefinition,
    plan: Option<&ClauseBindingPlan>,
    pattern_vars: &HashSet<String>,
    compiled_rules: &HashMap<String, CompiledRule>,
    module_ctx: &ModuleContext,
) -> (HashSet<String>, bool) {
    if let Some(plan) = plan {
        let body = plan
            .scope
            .iter()
            .filter(|(_, source)| !matches!(source, VarSource::YieldAlias(_)))
            .map(|(name, _)| name.clone())
            .chain(
                plan.exposure
                    .iter()
                    .filter(|(_, exposure)| matches!(exposure, Exposure::Unique { .. }))
                    .map(|(name, _)| name.clone()),
            )
            .chain(pattern_vars.iter().cloned())
            .collect();
        return (body, true);
    }
    let mut body: HashSet<String> = pattern_vars.clone();
    let mut closed = true;
    for cond in &def.where_conditions {
        match cond {
            RuleCondition::IsReference(is_ref) if !is_ref.negated => {
                body.extend(is_ref.subjects.iter().cloned());
                body.extend(is_ref.target.iter().cloned());
                let target = modules::resolve_rule_name(module_ctx, &is_ref.rule_name.to_string());
                match compiled_rules.get(&target) {
                    Some(referenced) => body.extend(
                        referenced
                            .yield_schema
                            .iter()
                            .filter(|c| !c.is_key)
                            .map(|c| c.name.clone()),
                    ),
                    None => closed = false,
                }
            }
            RuleCondition::Generator(generator) => body.extend(generator.outputs.iter().cloned()),
            _ => {}
        }
    }
    (body, closed)
}

fn check_clause(
    rule: &str,
    def: &RuleDefinition,
    plan: Option<&ClauseBindingPlan>,
    compiled_rules: &HashMap<String, CompiledRule>,
    module_ctx: &ModuleContext,
) -> Result<(), LocyCompileError> {
    for fold in &def.fold {
        if !matches!(fold.aggregate, Expr::FunctionCall { .. }) {
            return Err(LocyCompileError::FoldNotAnAggregateCall {
                rule: rule.to_string(),
                name: fold.name.clone(),
            });
        }
    }

    let pattern_vars = extract_pattern_variables(&def.match_pattern);

    // Whether every referenced rule's value columns are known.
    let (body, closed) = body_scope(def, plan, &pattern_vars, compiled_rules, module_ctx);

    let along: HashSet<String> = def.along.iter().map(|a| a.name.clone()).collect();
    let folds: HashSet<String> = def.fold.iter().map(|f| f.name.clone()).collect();
    let fold_names: HashSet<&str> = folds.iter().map(String::as_str).collect();
    let yield_items = match &def.output {
        RuleOutput::Yield(yc) => yc.items.as_slice(),
        RuleOutput::Derive(_) => &[],
    };
    let yield_names: HashSet<String> = resolve_yield_column_names(yield_items)
        .into_iter()
        .collect();
    // What the folded batch holds: the KEY columns under their YIELD names,
    // and the FOLD outputs under their own names and their YIELD aliases. A
    // computed YIELD column does not exist yet when the post-FOLD stages run.
    let folded: HashSet<String> = resolve_yield_column_names(yield_items)
        .into_iter()
        .zip(yield_items)
        .filter(|(_, item)| {
            item.is_key || matches!(&item.expr, Expr::Variable(v) if folds.contains(v))
        })
        .map(|(name, _)| name)
        .chain(folds.iter().cloned())
        .chain(key_variables(yield_items).map(|(variable, _)| variable.to_string()))
        .collect();
    let union = |sets: &[&HashSet<String>]| -> HashSet<String> {
        sets.iter().flat_map(|s| s.iter().cloned()).collect()
    };

    let mut along_exprs = Vec::new();
    for binding in &def.along {
        collect_cypher_parts(&binding.expr, &mut along_exprs);
    }
    let (post_fold_yield, pre_fold_yield): (Vec<&Expr>, Vec<&Expr>) = yield_items
        .iter()
        .map(|item| &item.expr)
        .partition(|expr| mentions_any(expr, &fold_names));
    let derive_exprs: Vec<&Expr> = match &def.output {
        RuleOutput::Derive(DeriveClause::Patterns(patterns)) => patterns
            .iter()
            .flat_map(|p| {
                [
                    &p.source.properties,
                    &p.edge.properties,
                    &p.target.properties,
                ]
            })
            .filter_map(Option::as_ref)
            .collect(),
        _ => Vec::new(),
    };

    let slots = [
        Slot {
            name: "WHERE",
            exprs: def
                .where_conditions
                .iter()
                .filter_map(|c| match c {
                    RuleCondition::Expression(e) => Some(e),
                    _ => None,
                })
                .collect(),
            visible: body.clone(),
        },
        Slot {
            name: "generator arguments",
            exprs: def
                .where_conditions
                .iter()
                .flat_map(|c| match c {
                    RuleCondition::Generator(g) => g.args.iter().collect(),
                    _ => Vec::new(),
                })
                .collect(),
            visible: body.clone(),
        },
        Slot {
            name: "ALONG",
            exprs: along_exprs,
            visible: union(&[&body, &along]),
        },
        Slot {
            name: "FOLD",
            exprs: def.fold.iter().map(|f| &f.aggregate).collect(),
            visible: union(&[&body, &along]),
        },
        Slot {
            name: "YIELD",
            exprs: pre_fold_yield,
            visible: union(&[&body, &along]),
        },
        Slot {
            name: "YIELD",
            exprs: post_fold_yield,
            visible: folded.clone(),
        },
        Slot {
            name: "DERIVE",
            exprs: derive_exprs,
            visible: union(&[&body, &along]),
        },
        Slot {
            name: "BEST BY",
            exprs: def
                .best_by
                .iter()
                .flat_map(|b| b.items.iter().map(|i| &i.expr))
                .collect(),
            visible: union(&[&body, &along, &folds, &yield_names]),
        },
        Slot {
            name: "post-FOLD WHERE",
            exprs: def.having.iter().collect(),
            visible: folded.clone(),
        },
        Slot {
            name: "REQUIRE",
            exprs: def.require.iter().collect(),
            visible: folded,
        },
    ];

    for slot in &slots {
        for expr in &slot.exprs {
            // An open scope may hold any name but `prev`.
            let refused = |name: &str| {
                !slot.visible.contains(name)
                    && (closed || (name == "prev" && !pattern_vars.contains("prev")))
            };
            let Some(variable) = unbound_name(expr, |name| !refused(name)) else {
                continue;
            };
            if variable == "prev" && !pattern_vars.contains("prev") {
                return Err(LocyCompileError::PrevOutsideAlong {
                    rule: rule.to_string(),
                    slot: slot.name.to_string(),
                });
            }
            let mut available: Vec<String> = slot.visible.iter().cloned().collect();
            available.sort();
            return Err(LocyCompileError::UnboundVariable {
                rule: rule.to_string(),
                slot: slot.name.to_string(),
                variable,
                available,
            });
        }
    }
    Ok(())
}

/// The Cypher expressions inside an ALONG expression: the parts that are not
/// `prev.<column>` or Locy arithmetic over it.
fn collect_cypher_parts<'a>(expr: &'a LocyExpr, out: &mut Vec<&'a Expr>) {
    match expr {
        LocyExpr::PrevRef(_) => {}
        LocyExpr::Cypher(e) => out.push(e),
        LocyExpr::BinaryOp { left, right, .. } => {
            collect_cypher_parts(left, out);
            collect_cypher_parts(right, out);
        }
        LocyExpr::UnaryOp(_, inner) => collect_cypher_parts(inner, out),
    }
}

/// The body variables that are a KEY themselves, each with the KEY's column.
pub(crate) fn key_variables(items: &[LocyYieldItem]) -> impl Iterator<Item = (&str, String)> {
    resolve_yield_column_names(items)
        .into_iter()
        .zip(items)
        .filter(|(_, item)| item.is_key)
        .filter_map(|(column, item)| match &item.expr {
            Expr::Variable(variable) => Some((variable.as_str(), column)),
            _ => None,
        })
}

fn mentions_any(expr: &Expr, names: &HashSet<&str>) -> bool {
    !reads_of(expr, names.iter().copied()).is_empty()
}
