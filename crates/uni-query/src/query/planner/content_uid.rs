// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The refusal of a statement that reads `n._uid`.
//!
//! The content UID of a row is a column of the storage layer, which a scan does
//! not read into a statement. `n._uid` was null for every node, so a statement
//! that looked one up found nothing, for a UID that exists as well.

// Rust guideline compliant

use uni_cypher::visit::{walk_node_pattern, walk_relationship_pattern};

use super::*;
use crate::query::scope::{bind_pattern, infer_with_output_type, rebind};

/// The name of the storage column.
const CONTENT_UID: &str = "_uid";

/// Refuses `expr` if it reads the content UID of a node or relationship.
///
/// A key of that name in a map is data and is read as such. A subquery is
/// checked when it is planned.
///
/// # Errors
///
/// `SyntaxError: UndefinedProperty`, which says what to use instead.
pub(super) fn refuse_reads(expr: &Expr, scope: &[VariableInfo]) -> Result<()> {
    let names_uid = |index: &Expr| matches!(index, Expr::Literal(CypherLiteral::String(key)) if key == CONTENT_UID);
    let read = match expr {
        Expr::Property(base, name) if name == CONTENT_UID => Some(base),
        Expr::ArrayIndex { array, index } if names_uid(index) => Some(array),
        Expr::MapProjection { base, items }
            if items.iter().any(
                |item| matches!(item, MapProjectionItem::Property(name) if name == CONTENT_UID),
            ) =>
        {
            Some(base)
        }
        _ => None,
    };
    if let Some(base) = read {
        let var_type = infer_with_output_type(base, scope);
        if matches!(var_type, VariableType::Node | VariableType::Edge) {
            return Err(refusal(base, var_type));
        }
    }

    match expr {
        Expr::ListComprehension {
            variable,
            list,
            where_clause,
            map_expr,
        } => {
            refuse_reads(list, scope)?;
            let inner = with_item(scope, variable, list);
            if let Some(condition) = where_clause {
                refuse_reads(condition, &inner)?;
            }
            refuse_reads(map_expr, &inner)
        }
        Expr::Quantifier {
            variable,
            list,
            predicate,
            ..
        } => {
            refuse_reads(list, scope)?;
            refuse_reads(predicate, &with_item(scope, variable, list))
        }
        Expr::Reduce {
            accumulator,
            init,
            variable,
            list,
            expr,
        } => {
            refuse_reads(init, scope)?;
            refuse_reads(list, scope)?;
            let mut inner = with_item(scope, variable, list);
            rebind(&mut inner, accumulator, VariableType::Scalar);
            refuse_reads(expr, &inner)
        }
        Expr::PatternComprehension {
            path_variable,
            pattern,
            where_clause,
            map_expr,
        } => {
            let mut inner = scope.to_vec();
            bind_pattern(&mut inner, pattern);
            if let Some(path) = path_variable {
                rebind(&mut inner, path, VariableType::Path);
            }
            refuse_in_matched(pattern, &inner)?;
            if let Some(condition) = where_clause {
                refuse_reads(condition, &inner)?;
            }
            refuse_reads(map_expr, &inner)
        }
        _ => {
            let mut result = Ok(());
            expr.for_each_child(&mut |child| {
                if result.is_ok() {
                    result = refuse_reads(child, scope);
                }
            });
            result
        }
    }
}

/// Refuses a clause that reads the content UID where no expression check looks:
/// in its pattern, the list of an `UNWIND` or `FOREACH`, or a procedure argument.
///
/// Projections, conditions and `SET` items are checked with every other
/// expression, in the scope they have there.
///
/// # Errors
///
/// As [`refuse_reads`].
pub(super) fn refuse_in_clause(clause: &Clause, scope: &[VariableInfo]) -> Result<()> {
    let bound = |pattern: &Pattern| {
        let mut inner = scope.to_vec();
        bind_pattern(&mut inner, pattern);
        inner
    };
    match clause {
        Clause::Match(clause) => refuse_in_matched(&clause.pattern, &bound(&clause.pattern)),
        // A key of a pattern that writes is refused as a reserved name.
        Clause::Create(clause) => refuse_in_pattern(&clause.pattern, &bound(&clause.pattern)),
        Clause::Merge(clause) => refuse_in_pattern(&clause.pattern, &bound(&clause.pattern)),
        Clause::Unwind(clause) => refuse_reads(&clause.expr, scope),
        Clause::Foreach(clause) => {
            refuse_reads(&clause.expr, scope)?;
            let inner = with_item(scope, &clause.variable, &clause.expr);
            clause
                .body
                .iter()
                .try_for_each(|clause| refuse_in_clause(clause, &inner))
        }
        Clause::Call(clause) => match &clause.kind {
            CallKind::Procedure { arguments, .. } => arguments
                .iter()
                .try_for_each(|argument| refuse_reads(argument, scope)),
            CallKind::Subquery(_) => Ok(()),
        },
        _ => Ok(()),
    }
}

/// `scope` with `variable` bound to an item of `list`.
fn with_item(scope: &[VariableInfo], variable: &str, list: &Expr) -> Vec<VariableInfo> {
    let mut inner = scope.to_vec();
    rebind(&mut inner, variable, infer_unwind_output_type(list, scope));
    inner
}

/// As [`refuse_in_pattern`], and refuses the UID as a key of a property map.
fn refuse_in_matched(pattern: &Pattern, scope: &[VariableInfo]) -> Result<()> {
    check_pattern(pattern, scope, true)
}

/// Refuses a read of the content UID in an expression of `pattern`.
fn refuse_in_pattern(pattern: &Pattern, scope: &[VariableInfo]) -> Result<()> {
    check_pattern(pattern, scope, false)
}

fn check_pattern(pattern: &Pattern, scope: &[VariableInfo], keys_too: bool) -> Result<()> {
    let mut check = PatternCheck {
        scope,
        keys_too,
        result: Ok(()),
    };
    check.visit_pattern(pattern);
    check.result
}

/// Checks the expressions of a pattern, until one is refused.
struct PatternCheck<'s> {
    scope: &'s [VariableInfo],
    /// Whether a key of a property map is a read, as in a `MATCH`.
    keys_too: bool,
    result: Result<()>,
}

impl PatternCheck<'_> {
    fn check_keys(&mut self, name: Option<&str>, properties: Option<&Expr>, kind: VariableType) {
        if self.keys_too
            && self.result.is_ok()
            && let Some(Expr::Map(entries)) = properties
            && entries.iter().any(|(key, _)| key == CONTENT_UID)
        {
            self.result = Err(refusal_of(name, kind));
        }
    }
}

impl Visitor for PatternCheck<'_> {
    fn visit_expr(&mut self, expr: &Expr) {
        if self.result.is_ok() {
            self.result = refuse_reads(expr, self.scope);
        }
    }

    fn visit_node_pattern(&mut self, node: &NodePattern) {
        self.check_keys(
            node.variable.as_deref(),
            node.properties.as_ref(),
            VariableType::Node,
        );
        walk_node_pattern(self, node);
    }

    fn visit_relationship_pattern(&mut self, relationship: &RelationshipPattern) {
        self.check_keys(
            relationship.variable.as_deref(),
            relationship.properties.as_ref(),
            VariableType::Edge,
        );
        walk_relationship_pattern(self, relationship);
    }
}

fn refusal(base: &Expr, kind: VariableType) -> anyhow::Error {
    let name = match base {
        Expr::Variable(name) => Some(name.as_str()),
        _ => None,
    };
    refusal_of(name, kind)
}

fn refusal_of(name: Option<&str>, kind: VariableType) -> anyhow::Error {
    let name = as_written(name.filter(|name| !name.is_empty()).unwrap_or("n")).into_owned();
    let instead = if kind == VariableType::Edge {
        format!("id({name}) or a property of your own")
    } else {
        format!("id({name}), {name}.ext_id or a property of your own")
    };
    anyhow!(
        "SyntaxError: UndefinedProperty - {name}.{CONTENT_UID} cannot be read in a query: the \
         engine keeps the content UID for comparing and promoting forks; use {instead}"
    )
}
