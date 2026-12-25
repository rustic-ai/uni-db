// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! An expression as text that parses back to it.
//!
//! [`Expr::to_string_repr`] is for people: it drops the grouping of nested
//! operators and does not escape. Text that is stored and parsed again, as the
//! expression of an index is, comes from [`Expr::to_source`].

// Rust guideline compliant

use uni_common::core::names::as_written;
use uni_common::cypher_text::{quote_identifier, quote_string};

use crate::ast::{CypherLiteral, Expr, UnaryOp};

impl Expr {
    /// Text that parses to this expression, or `None` if there is none.
    ///
    /// The result has been parsed and compared, so it is never a different
    /// expression. An expression with a subquery, a pattern, a comprehension or
    /// a parameter has no such text.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_cypher::parse_expression;
    ///
    /// let expr = parse_expression(r#"(a + b) * 2 = size("it's")"#).unwrap();
    /// let text = expr.to_source().unwrap();
    /// assert_eq!(text, r"((a + b) * 2) = size('it\'s')");
    /// assert_eq!(parse_expression(&text).unwrap(), expr);
    /// ```
    #[must_use]
    pub fn to_source(&self) -> Option<String> {
        let text = write(self)?;
        let parses_back = [
            crate::parse_expression,
            crate::grammar::parse_statement_expression,
        ]
        .iter()
        .any(|parse| parse(&text).is_ok_and(|expr| expr == *self));
        parses_back.then_some(text)
    }
}

fn write(expr: &Expr) -> Option<String> {
    Some(match expr {
        Expr::Literal(CypherLiteral::String(s)) => quote_string(s),
        // Debug keeps the point of a whole number: `1.0`, not `1`.
        Expr::Literal(CypherLiteral::Float(f)) => format!("{f:?}"),
        Expr::Literal(CypherLiteral::Bytes(_)) => return None,
        Expr::Literal(literal) => literal.to_string(),
        Expr::Variable(name) => identifier(&as_written(name)),
        Expr::Property(base, name) => format!("{}.{}", operand(base)?, identifier(name)),
        Expr::List(items) => format!("[{}]", list(items)?),
        Expr::Map(entries) => {
            let entries = entries
                .iter()
                .map(|(k, v)| Some(format!("{}: {}", identifier(k), write(v)?)))
                .collect::<Option<Vec<_>>>()?;
            format!("{{{}}}", entries.join(", "))
        }
        Expr::FunctionCall {
            name,
            args,
            distinct: false,
            window_spec: None,
        } => format!("{name}({})", list(args)?),
        Expr::BinaryOp { left, op, right } => {
            format!("{} {op} {}", operand(left)?, operand(right)?)
        }
        Expr::UnaryOp { op, expr } => match op {
            UnaryOp::Not => format!("NOT {}", operand(expr)?),
            UnaryOp::Neg => format!("-{}", operand(expr)?),
        },
        Expr::Case {
            expr,
            when_then,
            else_expr,
        } => {
            let mut text = "CASE".to_owned();
            if let Some(e) = expr {
                text += &format!(" {}", operand(e)?);
            }
            for (when, then) in when_then {
                text += &format!(" WHEN {} THEN {}", operand(when)?, operand(then)?);
            }
            if let Some(e) = else_expr {
                text += &format!(" ELSE {}", operand(e)?);
            }
            text + " END"
        }
        Expr::IsNull(e) => format!("{} IS NULL", operand(e)?),
        Expr::IsNotNull(e) => format!("{} IS NOT NULL", operand(e)?),
        Expr::In { expr, list } => format!("{} IN {}", operand(expr)?, operand(list)?),
        Expr::ArrayIndex { array, index } => format!("{}[{}]", operand(array)?, write(index)?),
        Expr::ArraySlice { array, start, end } => {
            let bound =
                |e: &Option<Box<Expr>>| e.as_ref().map_or(Some(String::new()), |e| write(e));
            format!("{}[{}..{}]", operand(array)?, bound(start)?, bound(end)?)
        }
        _ => return None,
    })
}

fn list(exprs: &[Expr]) -> Option<String> {
    let exprs = exprs.iter().map(write).collect::<Option<Vec<_>>>()?;
    Some(exprs.join(", "))
}

/// `expr` as part of a larger expression.
fn operand(expr: &Expr) -> Option<String> {
    let text = write(expr)?;
    Some(match expr {
        Expr::BinaryOp { .. }
        | Expr::UnaryOp { .. }
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::In { .. } => format!("({text})"),
        _ => text,
    })
}

/// `name` as written, unless it has to be quoted. A keyword that needs it is
/// caught by the comparison in [`Expr::to_source`].
fn identifier(name: &str) -> String {
    let plain = name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if plain {
        name.to_owned()
    } else {
        quote_identifier(name)
    }
}

#[cfg(test)]
mod tests {
    use crate::parse_expression;

    #[test]
    fn text_parses_back_to_the_expression() {
        for (source, want) in [
            ("lower(email)", "lower(email)"),
            ("m.a + 1", "m.a + 1"),
            ("(a + b) * 2", "(a + b) * 2"),
            ("a + b * 2", "a + (b * 2)"),
            ("a - (b - c)", "a - (b - c)"),
            ("1.0 * x", "1.0 * x"),
            ("x + 1e300", "x + 1e300"),
            ("replace(s, 'a.b', \"\\\"\")", "replace(s, 'a.b', '\"')"),
            ("s + '\\\\' + '\\n'", "(s + '\\\\') + '\n'"),
            ("lower(`odd ``name`)", "lower(`odd ``name`)"),
            ("NOT (a AND b)", "NOT (a AND b)"),
            (
                "CASE WHEN a THEN 1 ELSE [1, {k: 2}] END",
                "CASE WHEN a THEN 1 ELSE [1, {k: 2}] END",
            ),
            ("xs[1..] IS NULL", "xs[1..] IS NULL"),
        ] {
            let expr = parse_expression(source).unwrap();
            assert_eq!(expr.to_source().as_deref(), Some(want), "{source}");
        }
    }

    #[test]
    fn an_expression_without_exact_text_has_none() {
        for source in ["$p + 1", "[x IN xs | x]", "COUNT { MATCH (n) }"] {
            assert_eq!(parse_expression(source).unwrap().to_source(), None);
        }
    }
}
