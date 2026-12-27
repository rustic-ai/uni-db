// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The text of an expression, where it must stand for that expression only.
//!
//! [`Expr::to_string_repr`] is for people: it drops the grouping of nested
//! operators, writes `1.0` as `1` and does not escape. Text that is stored and
//! parsed again, as the expression of an index is, comes from
//! [`Expr::to_source`]; text that identifies an expression, as the name of a
//! column that holds its value does, from [`Expr::identity`].

// Rust guideline compliant

use std::borrow::Cow;

use uni_common::core::names::{as_written, computed_column};
use uni_common::cypher_text::{quote_identifier, quote_string};

use crate::ast::{CypherLiteral, Expr, MapProjectionItem, SortItem, UnaryOp};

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
        if !is_storable(self) {
            return None;
        }
        let text = Text { source: true }.write(self);
        let parses_back = [
            crate::parse_expression,
            crate::grammar::parse_statement_expression,
        ]
        .iter()
        .any(|parse| parse(&text).is_ok_and(|expr| expr == *self));
        parses_back.then_some(text)
    }

    /// Text that two expressions share only if they are the same.
    ///
    /// The same means the same syntax tree, but for the case of an undotted
    /// function name, which has no meaning. The text is not for people and not
    /// for the parser.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_cypher::parse_expression;
    ///
    /// let identity = |text: &str| parse_expression(text).unwrap().identity();
    /// assert_eq!(identity("COUNT( n.a+1 )"), identity("count(n.a + 1)"));
    /// assert_ne!(identity("(a + b) * c"), identity("a + b * c"));
    /// assert_ne!(identity("x + 1"), identity("x + 1.0"));
    /// ```
    #[must_use]
    pub fn identity(&self) -> String {
        Text { source: false }.write(self)
    }

    /// The name of the column of a plan that holds this expression's value.
    ///
    /// A variable `n` is the column `n` and its property `n.a` the column
    /// `n.a`. Any other expression has a column of its [`identity`], which is
    /// no variable's and no property's.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_cypher::ast::Expr;
    /// use uni_cypher::parse_expression;
    ///
    /// assert_eq!(parse_expression("n.a").unwrap().column_name(), "n.a");
    /// assert_ne!(
    ///     parse_expression("count(n)").unwrap().column_name(),
    ///     Expr::Variable("count(n)".to_owned()).column_name()
    /// );
    /// ```
    ///
    /// [`identity`]: Self::identity
    #[must_use]
    pub fn column_name(&self) -> String {
        if let Self::Variable(name) = self {
            return name.clone();
        }
        if let Self::Property(base, property) = self
            && let Self::Variable(name) = &**base
        {
            return format!("{name}.{property}");
        }
        computed_column(&self.identity())
    }

    /// Whether this is a variable or a property of one, whose column has a
    /// name of its own.
    #[must_use]
    pub fn is_named_column(&self) -> bool {
        match self {
            Self::Variable(_) => true,
            Self::Property(base, _) => matches!(**base, Self::Variable(_)),
            _ => false,
        }
    }

    /// Whether `other` is the same expression; see [`identity`](Self::identity).
    #[must_use]
    pub fn is_same(&self, other: &Self) -> bool {
        self == other
            || std::mem::discriminant(self) == std::mem::discriminant(other)
                && self.identity() == other.identity()
    }
}

/// Whether an index may keep `expr` as text.
fn is_storable(expr: &Expr) -> bool {
    let mut storable = match expr {
        Expr::Literal(literal) => !matches!(literal, CypherLiteral::Bytes(_)),
        Expr::FunctionCall {
            distinct,
            window_spec,
            ..
        } => !distinct && window_spec.is_none(),
        Expr::Variable(_)
        | Expr::Property(..)
        | Expr::List(_)
        | Expr::Map(_)
        | Expr::BinaryOp { .. }
        | Expr::UnaryOp { .. }
        | Expr::Case { .. }
        | Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::In { .. }
        | Expr::ArrayIndex { .. }
        | Expr::ArraySlice { .. } => true,
        Expr::Parameter(_)
        | Expr::Wildcard
        | Expr::Exists { .. }
        | Expr::CountSubquery(_)
        | Expr::CollectSubquery(_)
        | Expr::IsUnique(_)
        | Expr::Quantifier { .. }
        | Expr::Reduce { .. }
        | Expr::ListComprehension { .. }
        | Expr::PatternComprehension { .. }
        | Expr::ValidAt { .. }
        | Expr::MapProjection { .. }
        | Expr::LabelCheck { .. } => false,
    };
    expr.for_each_child(&mut |child| storable = storable && is_storable(child));
    storable
}

/// Writes expressions as text, every operand that is an operator in
/// parentheses.
#[derive(Clone, Copy)]
struct Text {
    /// Whether the text is for the parser, with the names of the statement. If
    /// not it keeps the names of the plan, which tell a computed column from a
    /// variable.
    source: bool,
}

impl Text {
    fn write(self, expr: &Expr) -> String {
        match expr {
            Expr::Literal(CypherLiteral::String(s)) => quote_string(s),
            // Debug keeps the point of a whole number: `1.0`, not `1`.
            Expr::Literal(CypherLiteral::Float(f)) => format!("{f:?}"),
            Expr::Literal(CypherLiteral::Bytes(bytes)) => format!("<bytes {bytes:?}>"),
            Expr::Literal(literal) => literal.to_string(),
            Expr::Parameter(name) => format!("${}", identifier(name)),
            Expr::Variable(name) => self.name(name),
            Expr::Wildcard => "*".to_owned(),
            Expr::Property(base, name) => format!("{}.{}", self.operand(base), identifier(name)),
            Expr::List(items) => format!("[{}]", self.list(items)),
            Expr::Map(entries) => {
                let entries: Vec<_> = entries.iter().map(|(k, v)| self.entry(k, v)).collect();
                format!("{{{}}}", entries.join(", "))
            }
            Expr::FunctionCall {
                name,
                args,
                distinct,
                window_spec,
            } => {
                let name = self.function(name);
                let distinct = if *distinct { "DISTINCT " } else { "" };
                let call = format!("{name}({distinct}{})", self.list(args));
                let Some(window) = window_spec else {
                    return call;
                };
                format!(
                    "{call} OVER (PARTITION BY {} ORDER BY {})",
                    self.list(&window.partition_by),
                    self.sort_items(&window.order_by)
                )
            }
            Expr::BinaryOp { left, op, right } => {
                format!("{} {op} {}", self.operand(left), self.operand(right))
            }
            Expr::UnaryOp { op, expr } => match (op, &**expr) {
                (UnaryOp::Not, _) => format!("NOT {}", self.operand(expr)),
                // `-1` is also the text of a literal.
                (UnaryOp::Neg, Expr::Literal(_)) if !self.source => {
                    format!("-({})", self.write(expr))
                }
                (UnaryOp::Neg, _) => format!("-{}", self.operand(expr)),
            },
            Expr::Case {
                expr,
                when_then,
                else_expr,
            } => {
                let mut text = "CASE".to_owned();
                if let Some(e) = expr {
                    text += &format!(" {}", self.operand(e));
                }
                for (when, then) in when_then {
                    text += &format!(" WHEN {} THEN {}", self.operand(when), self.operand(then));
                }
                if let Some(e) = else_expr {
                    text += &format!(" ELSE {}", self.operand(e));
                }
                text + " END"
            }
            // The tree of a query is told apart by its `Debug` text, which has
            // every field and escapes what it quotes.
            Expr::Exists {
                query,
                from_pattern_predicate,
            } => format!("EXISTS {{{from_pattern_predicate} {query:?}}}"),
            Expr::CountSubquery(query) => format!("COUNT {{{query:?}}}"),
            Expr::CollectSubquery(query) => format!("COLLECT {{{query:?}}}"),
            Expr::IsNull(e) => format!("{} IS NULL", self.operand(e)),
            Expr::IsNotNull(e) => format!("{} IS NOT NULL", self.operand(e)),
            Expr::IsUnique(e) => format!("{} IS UNIQUE", self.operand(e)),
            Expr::In { expr, list } => {
                format!("{} IN {}", self.operand(expr), self.operand(list))
            }
            Expr::ArrayIndex { array, index } => {
                format!("{}[{}]", self.operand(array), self.write(index))
            }
            Expr::ArraySlice { array, start, end } => {
                let bound =
                    |e: &Option<Box<Expr>>| e.as_ref().map_or(String::new(), |e| self.write(e));
                format!("{}[{}..{}]", self.operand(array), bound(start), bound(end))
            }
            Expr::Quantifier {
                quantifier,
                variable,
                list,
                predicate,
            } => format!(
                "{quantifier}({} IN {} WHERE {})",
                self.name(variable),
                self.operand(list),
                self.write(predicate)
            ),
            Expr::Reduce {
                accumulator,
                init,
                variable,
                list,
                expr,
            } => format!(
                "REDUCE({} = {}, {} IN {} | {})",
                self.name(accumulator),
                self.operand(init),
                self.name(variable),
                self.operand(list),
                self.write(expr)
            ),
            Expr::ListComprehension {
                variable,
                list,
                where_clause,
                map_expr,
            } => format!(
                "[{} IN {}{} | {}]",
                self.name(variable),
                self.operand(list),
                self.filter(where_clause.as_deref()),
                self.write(map_expr)
            ),
            Expr::PatternComprehension {
                path_variable,
                pattern,
                where_clause,
                map_expr,
            } => format!(
                "[{path_variable:?} = {pattern:?}{} | {}]",
                self.filter(where_clause.as_deref()),
                self.write(map_expr)
            ),
            Expr::ValidAt {
                entity,
                timestamp,
                start_prop,
                end_prop,
            } => format!(
                "{} VALID_AT ({}, {start_prop:?}, {end_prop:?})",
                self.operand(entity),
                self.write(timestamp)
            ),
            Expr::MapProjection { base, items } => {
                let items: Vec<_> = items
                    .iter()
                    .map(|item| match item {
                        MapProjectionItem::Property(name) => format!(".{}", identifier(name)),
                        MapProjectionItem::AllProperties => ".*".to_owned(),
                        MapProjectionItem::LiteralEntry(key, value) => self.entry(key, value),
                        MapProjectionItem::Variable(name) => self.name(name),
                    })
                    .collect();
                format!("{}{{{}}}", self.operand(base), items.join(", "))
            }
            Expr::LabelCheck { expr, labels } => {
                let mut text = self.operand(expr);
                for label in labels {
                    text += &format!(":{}", identifier(label));
                }
                text
            }
        }
    }

    fn list(self, exprs: &[Expr]) -> String {
        let exprs: Vec<_> = exprs.iter().map(|expr| self.write(expr)).collect();
        exprs.join(", ")
    }

    fn sort_items(self, items: &[SortItem]) -> String {
        let items: Vec<_> = items
            .iter()
            .map(|item| {
                let order = if item.ascending { "ASC" } else { "DESC" };
                format!("{} {order}", self.operand(&item.expr))
            })
            .collect();
        items.join(", ")
    }

    fn entry(self, key: &str, value: &Expr) -> String {
        format!("{}: {}", identifier(key), self.write(value))
    }

    fn filter(self, predicate: Option<&Expr>) -> String {
        predicate.map_or(String::new(), |e| format!(" WHERE {}", self.write(e)))
    }

    /// `expr` as part of a larger expression.
    fn operand(self, expr: &Expr) -> String {
        let text = self.write(expr);
        match expr {
            Expr::BinaryOp { .. }
            | Expr::UnaryOp { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsUnique(_)
            | Expr::In { .. }
            | Expr::ValidAt { .. }
            | Expr::LabelCheck { .. } => format!("({text})"),
            _ => text,
        }
    }

    /// The name of a variable.
    fn name(self, name: &str) -> String {
        if self.source {
            identifier(&as_written(name))
        } else {
            identifier(name)
        }
    }

    /// The name of a function, which may have dots.
    fn function(self, name: &str) -> Cow<'_, str> {
        if self.source {
            return name.into();
        }
        if !name.split('.').all(is_plain) {
            return quote_identifier(name).into();
        }
        if name.contains('.') {
            return name.into();
        }
        name.to_lowercase().into()
    }
}

/// `name` as written, unless it has to be quoted.
///
/// A literal has the text of no name. Any other keyword that has to be quoted
/// is caught by the comparison in [`Expr::to_source`].
fn identifier(name: &str) -> String {
    let literal = ["null", "true", "false", "nan", "inf"]
        .iter()
        .any(|word| name.eq_ignore_ascii_case(word));
    if is_plain(name) && !literal {
        name.to_owned()
    } else {
        quote_identifier(name)
    }
}

/// Whether `name` is made of ASCII letters, digits and underscores.
fn is_plain(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

#[cfg(test)]
mod tests {
    use crate::ast::{CypherLiteral, Expr, UnaryOp};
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

    #[test]
    fn no_two_expressions_share_an_identity() {
        let sources = [
            "(a + b) * c",
            "a + b * c",
            "a + (b * c) * d",
            "a - (b - c)",
            "a - b - c",
            "a < b",
            "a <= b",
            "NOT a = b",
            "(NOT a) = b",
            "a IS NULL",
            "a IS NOT NULL",
            "(a = b) IS NULL",
            "a = (b IS NULL)",
            "x + 1",
            "x + 1.0",
            "x + '1'",
            "x + `1`",
            "x + $p",
            "x + p",
            "x + '$p'",
            "x + null",
            "x + 'null'",
            "x + `null`",
            "x + true",
            "x + `true`",
            "x + 'a, b'",
            "[1, 2]",
            "['1, 2']",
            "['1', '2']",
            "[\"1', '2\"]",
            "f('a', 'b')",
            "f(\"a', 'b\")",
            "f('a\\'')",
            "f(DISTINCT a)",
            "f(a)",
            "g(a)",
            "F.a(a)",
            "f.a(a)",
            "(m.a).b",
            "m.`a.b`",
            "m['a'].b",
            "{a: 1}",
            "{`a: 1, b`: 1}",
            "{a: 1, b: 1}",
            "count(*) OVER (PARTITION BY a, b)",
            "count(*) OVER (PARTITION BY a ORDER BY b)",
            "count(*) OVER (ORDER BY a, b)",
            "count(*) OVER (ORDER BY a DESC, b)",
            "xs[1]",
            "xs[1..]",
            "xs[..1]",
            "[x IN xs]",
            "[x IN xs | x]",
            "[x IN xs WHERE x | x]",
            "[x IN xs | y]",
            "any(x IN xs WHERE x)",
            "all(x IN xs WHERE x)",
            "COUNT { MATCH (n) }",
            "COUNT { MATCH (m) }",
            "COUNT { MATCH (n) WHERE n.a = 1 }",
            "COUNT { MATCH (n) WHERE n.a = 1.0 }",
            "EXISTS { MATCH (n) }",
            "[(a)-->(b) | b.x]",
            "[(a)<--(b) | b.x]",
            "n {.a}",
            "n {.a, .b}",
            "n {a: a}",
            "n {a}",
            "n:A",
            "n:A:B",
            "n:`A:B`",
            "CASE WHEN a THEN b ELSE c END",
            "CASE a WHEN b THEN c END",
        ];
        let mut seen = std::collections::HashMap::new();
        for source in sources {
            let expr = parse_expression(source).unwrap_or_else(|e| panic!("{source}: {e}"));
            // Two spellings that are one tree are one expression.
            if let Some((other, twin)) = seen.insert(expr.identity(), (source, expr.clone())) {
                assert_eq!(expr, twin, "{source} and {other}");
            }
        }
        assert!(seen.len() > sources.len() - 3, "{}", seen.len());
    }

    #[test]
    fn spaces_and_the_case_of_a_function_do_not_matter() {
        let identity = |source: &str| parse_expression(source).unwrap().identity();
        for (one, other) in [
            ("n.a+1", "n . a  +  1"),
            ("(n.a) + (1)", "n.a + 1"),
            ("COUNT(n)", "count( n )"),
            ("toUpper('A')", "TOUPPER(\"A\")"),
            ("a AND b", "a and b"),
            ("`n`.`a`", "n.a"),
        ] {
            assert_eq!(identity(one), identity(other), "{one}");
        }
        assert_ne!(identity("f(N)"), identity("f(n)"));
    }

    #[test]
    fn a_computed_column_is_no_name_of_a_statement() {
        let call = parse_expression("count(n)").unwrap();
        let variable = Expr::Variable("count(n)".to_owned());
        assert_ne!(call.column_name(), variable.column_name());
        // Beside others, too: `count(n) + 1` over the column, or the variable.
        let column = Expr::Variable(call.column_name());
        assert_ne!(column.identity(), variable.identity());
        assert_eq!(column.column_name(), call.column_name());

        let one = Box::new(Expr::Literal(CypherLiteral::Integer(1)));
        let negated = Expr::UnaryOp {
            op: UnaryOp::Neg,
            expr: one,
        };
        let literal = Expr::Literal(CypherLiteral::Integer(-1));
        assert_ne!(negated.column_name(), literal.column_name());
    }
}
