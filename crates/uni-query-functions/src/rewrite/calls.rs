//! The one walk over every function call of a query.
//!
//! Both passes that change calls use it: the rule-driven rewrite
//! ([`crate::rewrite::walker::ExpressionWalker`]) and the name substitution
//! ([`crate::rewrite::function_rename`]). They used to walk separately, and the
//! first skipped `MERGE`, `CALL`, `FOREACH` and `WITH RECURSIVE`, so
//! `uni.temporal.overlaps(..)` was an unknown function there.

// Rust guideline compliant

use anyhow::Result;
use uni_cypher::ast::{
    CallKind, Clause, Expr, PathPattern, Pattern, PatternElement, Query, RemoveItem, ReturnItem,
    SetItem, SortItem,
};

/// Replaces one [`Expr::FunctionCall`], whose arguments are already mapped.
pub(crate) type OnCall<'f> = dyn FnMut(Expr) -> Result<Expr> + 'f;

/// Maps every function call of `query`, arguments first, subqueries included.
///
/// # Errors
///
/// The first error `on_call` returns; the walk stops there and `query` is left
/// partly mapped.
pub(crate) fn map_calls_in_query(query: &mut Query, on_call: &mut OnCall<'_>) -> Result<()> {
    match query {
        Query::Single(statement) => statement
            .clauses
            .iter_mut()
            .try_for_each(|clause| in_clause(clause, on_call)),
        Query::Union { left, right, .. } => {
            map_calls_in_query(left, on_call)?;
            map_calls_in_query(right, on_call)
        }
        Query::Explain(inner) => map_calls_in_query(inner, on_call),
        // Resolved before any rewrite, and DDL has no call to rewrite.
        Query::Schema(_) | Query::TimeTravel { .. } => Ok(()),
    }
}

/// Maps every function call of `expr`, itself included, arguments first.
///
/// # Errors
///
/// As [`map_calls_in_query`].
pub(crate) fn map_calls_in_expr(expr: &mut Expr, on_call: &mut OnCall<'_>) -> Result<()> {
    // What `Expr::map_children` leaves out: other variable scopes.
    match expr {
        Expr::Exists { query, .. } | Expr::CountSubquery(query) | Expr::CollectSubquery(query) => {
            map_calls_in_query(query, on_call)?;
        }
        Expr::PatternComprehension { pattern, .. } => in_pattern(pattern, on_call)?,
        _ => {}
    }
    let mut result = Ok(());
    *expr = std::mem::replace(expr, Expr::Wildcard).map_children(&mut |mut child| {
        if result.is_ok() {
            result = map_calls_in_expr(&mut child, on_call);
        }
        child
    });
    result?;
    if matches!(expr, Expr::FunctionCall { .. }) {
        *expr = on_call(std::mem::replace(expr, Expr::Wildcard))?;
    }
    Ok(())
}

fn in_exprs<'e>(
    exprs: impl IntoIterator<Item = &'e mut Expr>,
    on_call: &mut OnCall<'_>,
) -> Result<()> {
    exprs
        .into_iter()
        .try_for_each(|e| map_calls_in_expr(e, on_call))
}

/// Maps the calls of one clause. Exhaustive, so a new clause cannot be skipped.
#[deny(clippy::wildcard_enum_match_arm)]
fn in_clause(clause: &mut Clause, on_call: &mut OnCall<'_>) -> Result<()> {
    match clause {
        Clause::Match(m) => {
            in_pattern(&mut m.pattern, on_call)?;
            in_exprs(&mut m.where_clause, on_call)
        }
        Clause::Create(c) => in_pattern(&mut c.pattern, on_call),
        Clause::Merge(m) => {
            in_pattern(&mut m.pattern, on_call)?;
            in_set_items(&mut m.on_match, on_call)?;
            in_set_items(&mut m.on_create, on_call)
        }
        Clause::With(w) => {
            in_projection(&mut w.items, &mut w.order_by, on_call)?;
            in_exprs(&mut w.skip, on_call)?;
            in_exprs(&mut w.limit, on_call)?;
            in_exprs(&mut w.where_clause, on_call)
        }
        Clause::Return(r) => {
            in_projection(&mut r.items, &mut r.order_by, on_call)?;
            in_exprs(&mut r.skip, on_call)?;
            in_exprs(&mut r.limit, on_call)
        }
        Clause::Unwind(u) => map_calls_in_expr(&mut u.expr, on_call),
        Clause::Set(s) => in_set_items(&mut s.items, on_call),
        Clause::Remove(r) => {
            for item in &mut r.items {
                match item {
                    RemoveItem::Property(expr) => map_calls_in_expr(expr, on_call)?,
                    RemoveItem::Labels { .. } => {}
                }
            }
            Ok(())
        }
        Clause::Delete(d) => in_exprs(&mut d.items, on_call),
        Clause::Foreach(f) => {
            map_calls_in_expr(&mut f.expr, on_call)?;
            f.body.iter_mut().try_for_each(|c| in_clause(c, on_call))
        }
        Clause::Call(call) => {
            match &mut call.kind {
                CallKind::Procedure { arguments, .. } => in_exprs(arguments, on_call)?,
                CallKind::Subquery(query) => map_calls_in_query(query, on_call)?,
            }
            in_exprs(&mut call.where_clause, on_call)
        }
        Clause::WithRecursive(w) => {
            map_calls_in_query(&mut w.query, on_call)?;
            in_projection(&mut w.items, &mut None, on_call)
        }
    }
}

fn in_set_items(items: &mut [SetItem], on_call: &mut OnCall<'_>) -> Result<()> {
    for item in items {
        match item {
            SetItem::Property { expr, value } => {
                map_calls_in_expr(expr, on_call)?;
                map_calls_in_expr(value, on_call)?;
            }
            SetItem::Variable { value, .. } | SetItem::VariablePlus { value, .. } => {
                map_calls_in_expr(value, on_call)?;
            }
            SetItem::Labels { .. } => {}
        }
    }
    Ok(())
}

fn in_projection(
    items: &mut [ReturnItem],
    order_by: &mut Option<Vec<SortItem>>,
    on_call: &mut OnCall<'_>,
) -> Result<()> {
    for item in items {
        match item {
            ReturnItem::Expr { expr, .. } => map_calls_in_expr(expr, on_call)?,
            ReturnItem::All => {}
        }
    }
    in_exprs(
        order_by.iter_mut().flatten().map(|item| &mut item.expr),
        on_call,
    )
}

fn in_pattern(pattern: &mut Pattern, on_call: &mut OnCall<'_>) -> Result<()> {
    pattern
        .paths
        .iter_mut()
        .try_for_each(|path| in_path(path, on_call))
}

fn in_path(path: &mut PathPattern, on_call: &mut OnCall<'_>) -> Result<()> {
    for element in &mut path.elements {
        match element {
            PatternElement::Node(n) => {
                in_exprs(&mut n.properties, on_call)?;
                in_exprs(&mut n.where_clause, on_call)?;
            }
            PatternElement::Relationship(r) => {
                in_exprs(&mut r.properties, on_call)?;
                in_exprs(&mut r.where_clause, on_call)?;
            }
            PatternElement::Parenthesized { pattern, .. } => in_path(pattern, on_call)?,
        }
    }
    Ok(())
}
