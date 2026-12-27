// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Filter text from outside the engine, checked before it joins a filter.
//!
//! The `filter` argument of `uni.vector.query` and its siblings is SQL text for
//! the storage layer, and is combined with the conditions that hide deleted and
//! later rows: `({user}) AND (_deleted = false) AND ..`. Text that closes the
//! parenthesis or comments out the rest (`true) --`) removed those conditions.
//! [`FilterExpr::from_text`] accepts one complete expression only, read by the
//! dialect the storage layer reads it with.

// Rust guideline compliant

use std::any::TypeId;
use std::ops::ControlFlow;

use sqlparser::ast::{Expr, visit_expressions};
use sqlparser::dialect::{Dialect, GenericDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer, Whitespace};
use uni_common::UniError;

use super::types::FilterExpr;

/// Functions that build a result as large as a number they are given.
///
/// The storage layer runs them with no memory limit: `repeat('x', 1e12)` in a
/// filter aborted the process.
const UNBOUNDED: &[&str] = &[
    "array_repeat",
    "array_resize",
    "generate_series",
    "list_repeat",
    "list_resize",
    "lpad",
    "range",
    "repeat",
    "rpad",
];

/// The storage layer's own dialect: generic, but only a backtick quotes a name.
#[derive(Debug)]
struct FilterDialect(GenericDialect);

impl Dialect for FilterDialect {
    fn dialect(&self) -> TypeId {
        self.0.dialect()
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '`'
    }

    fn supports_bitwise_shift_operators(&self) -> bool {
        self.0.supports_bitwise_shift_operators()
    }
}

impl FilterExpr {
    /// The filter `text` spells, as text given by a caller.
    ///
    /// # Errors
    ///
    /// `UniError::InvalidArgument` for `filter` unless `text` is one complete
    /// expression, without comments, and calls no function whose result is as
    /// large as an argument asks.
    ///
    /// # Examples
    ///
    /// ```
    /// use uni_store::backend::types::FilterExpr;
    ///
    /// assert!(FilterExpr::from_text("price < 10 AND name = 'a -- b'").is_ok());
    /// assert!(FilterExpr::from_text("true) --").is_err());
    /// ```
    pub fn from_text(text: &str) -> Result<Self, UniError> {
        check(text).map_err(|why| UniError::InvalidArgument {
            arg: "filter".into(),
            message: format!("a filter is one SQL expression over the label's columns: {why}"),
        })?;
        Ok(FilterExpr::Raw(text.to_owned()))
    }
}

fn check(text: &str) -> Result<(), String> {
    let dialect = FilterDialect(GenericDialect {});
    let mut tokens = Tokenizer::new(&dialect, text)
        .tokenize()
        .map_err(|e| e.to_string())?;
    if tokens.iter().any(|t| {
        matches!(
            t,
            Token::Whitespace(
                Whitespace::SingleLineComment { .. } | Whitespace::MultiLineComment(_)
            )
        )
    }) {
        return Err("it contains a comment".into());
    }
    // The storage layer reads `==` as `=`.
    tokens.dedup_by(|b, a| (&*a, &*b) == (&Token::Eq, &Token::Eq));
    let mut parser = Parser::new(&dialect).with_tokens(tokens);
    let expr = parser.parse_expr().map_err(|e| e.to_string())?;
    let rest = parser.peek_token();
    if rest.token != Token::EOF {
        return Err(format!("unexpected `{rest}` after it"));
    }
    let unbounded = visit_expressions(&expr, |e| match e {
        Expr::Function(call) => {
            let name = call.name.to_string().to_lowercase();
            match UNBOUNDED.contains(&name.trim_matches('`')) {
                true => ControlFlow::Break(name),
                false => ControlFlow::Continue(()),
            }
        }
        _ => ControlFlow::Continue(()),
    });
    match unbounded {
        ControlFlow::Break(name) => Err(format!("it may not call {name}()")),
        ControlFlow::Continue(()) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_expression_is_kept_as_written() {
        for text in [
            "price < 10.0",
            "category = \"Electronics\"",
            "a == 1 and not (b is null)",
            "name = 'it''s -- /* not */ a comment)'",
            "`odd ) name` IN ('x', 'y') OR lower(name) LIKE 'a%'",
            "array_contains(tags, 'x')",
            "  true\n",
        ] {
            assert_eq!(
                FilterExpr::from_text(text).unwrap(),
                FilterExpr::Raw(text.to_owned())
            );
        }
    }

    #[test]
    fn anything_else_is_refused() {
        for text in [
            "",
            "  ",
            "true) --",
            "true) OR (true",
            "true -- all",
            "true /* all */",
            "true; true",
            "true, true",
            "(true",
            "true GROUP BY x",
            "true UNION SELECT 1",
            "name = 'open",
            "name = `open",
            "repeat('x', 1000000000000) = name",
            "length(RPAD(name, 1000000000000)) > 1",
            "`repeat`('x', 1000000000000) = name",
        ] {
            let e = FilterExpr::from_text(text).expect_err(text);
            assert!(
                matches!(&e, UniError::InvalidArgument { arg, .. } if arg == "filter"),
                "{text}: {e}"
            );
        }
    }
}
