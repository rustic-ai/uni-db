// Rust guideline compliant
//! The value of a declared body for one call.
//!
//! A body is an expression over the declared arguments, which it names as
//! parameters. It means what it would in a `RETURN`: the operators and
//! functions are those of [`uni_query_functions::row_eval`], which every row
//! evaluated expression goes through.
//!
//! A pattern, a subquery and a window need more than the arguments and are
//! refused with [`EvalError::Unsupported`]. A function that is not built in,
//! or a wrong number of arguments, is refused when the body is declared.

use std::borrow::Cow;
use std::collections::HashMap;

use thiserror::Error;
use uni_common::Value;
use uni_cypher::ast::Expr;
use uni_query_functions::df_expr::unknown_function;
use uni_query_functions::functions;
use uni_query_functions::row_eval::{self, RowEnv, Unsupported};

/// Errors produced by the expression evaluator.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EvalError {
    /// The expression references an unbound parameter.
    #[error("unbound parameter `${0}` in declared expression")]
    UnboundParameter(String),

    /// The expression needs more than the arguments of the call.
    #[error("declared expression uses unsupported Cypher feature: {0}")]
    Unsupported(String),

    /// An operator or a function of the expression failed.
    #[error(transparent)]
    Evaluation(anyhow::Error),
}

/// The arguments of one call.
struct Arguments<'a>(&'a HashMap<String, Value>);

impl RowEnv for Arguments<'_> {
    fn variable(&self, name: &str) -> anyhow::Result<Cow<'_, Value>> {
        Err(anyhow::Error::new(EvalError::Unsupported(format!(
            "the variable `{name}`: an argument is written `${name}`"
        ))))
    }

    fn parameter(&self, name: &str) -> anyhow::Result<Cow<'_, Value>> {
        self.0
            .get(name)
            .map(Cow::Borrowed)
            .ok_or_else(|| anyhow::Error::new(EvalError::UnboundParameter(name.to_owned())))
    }
}

/// Evaluate a parsed Cypher expression against a parameter binding.
///
/// # Errors
///
/// Returns [`EvalError`] when the expression references an unbound
/// parameter, uses an unsupported Cypher construct, or one of its operators
/// or functions fails.
pub fn eval_expr(expr: &Expr, params: &HashMap<String, Value>) -> Result<Value, EvalError> {
    row_eval::eval(expr, &Arguments(params))
        .map(Cow::into_owned)
        .map_err(|e| match e.downcast::<EvalError>() {
            Ok(own) => own,
            Err(e) => match e.downcast::<Unsupported>() {
                Ok(e) => EvalError::Unsupported(e.to_string()),
                Err(e) => EvalError::Evaluation(e),
            },
        })
}

/// Checks the function calls of a body that is being declared.
///
/// # Errors
///
/// For a name that is not a built-in function, and for one called with too
/// few or too many arguments.
pub(crate) fn check_calls(expr: &Expr) -> anyhow::Result<()> {
    if let Expr::FunctionCall { name, args, .. } = expr {
        if !functions::is_function(name) {
            return Err(anyhow::Error::new(unknown_function(name)));
        }
        functions::check_arity(name, args.len())?;
    }
    let mut result = Ok(());
    expr.for_each_child(&mut |child| {
        if result.is_ok() {
            result = check_calls(child);
        }
    });
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use uni_cypher::parse_expression;

    fn ev(src: &str, params: &[(&str, Value)]) -> Value {
        let expr = parse_expression(src).expect("parse");
        let p: HashMap<String, Value> = params
            .iter()
            .map(|(k, v)| ((*k).to_owned(), v.clone()))
            .collect();
        eval_expr(&expr, &p).expect("eval")
    }

    #[test]
    fn string_concat_with_params() {
        let v = ev(
            "$first + ' ' + $last",
            &[
                ("first", Value::String("Ada".to_owned())),
                ("last", Value::String("Lovelace".to_owned())),
            ],
        );
        assert_eq!(v, Value::String("Ada Lovelace".to_owned()));
    }

    #[test]
    fn integer_arithmetic() {
        let v = ev("$a * $b + 1", &[("a", Value::Int(3)), ("b", Value::Int(4))]);
        assert_eq!(v, Value::Int(13));
    }

    #[test]
    fn boolean_short_circuit_via_eval() {
        let v = ev("$x > 0 AND $x < 10", &[("x", Value::Int(5))]);
        assert_eq!(v, Value::Bool(true));
    }

    #[test]
    fn case_when_branch() {
        let v = ev(
            "CASE WHEN $x > 0 THEN 'pos' WHEN $x < 0 THEN 'neg' ELSE 'zero' END",
            &[("x", Value::Int(-3))],
        );
        assert_eq!(v, Value::String("neg".to_owned()));
    }

    #[test]
    fn unbound_parameter_errors() {
        let expr = parse_expression("$missing + 1").unwrap();
        let err = eval_expr(&expr, &HashMap::new()).unwrap_err();
        assert!(matches!(err, EvalError::UnboundParameter(ref n) if n == "missing"));
    }

    #[test]
    fn null_propagates_through_arithmetic() {
        let v = ev("$x + 1", &[("x", Value::Null)]);
        assert_eq!(v, Value::Null);
    }

    #[test]
    fn toupper_function() {
        let v = ev("toUpper($s)", &[("s", Value::String("hello".to_owned()))]);
        assert_eq!(v, Value::String("HELLO".to_owned()));
    }

    #[test]
    fn a_body_means_what_it_does_in_a_statement() {
        let text = |s: &str| Value::String(s.to_owned());
        for (body, x, expected) in [
            ("reverse($x)", text("ab"), text("ba")),
            ("$x IN [1, 2]", Value::Int(2), Value::Bool(true)),
            (
                "size([y IN $x WHERE y > 1])",
                list(&[1, 2, 3]),
                Value::Int(2),
            ),
            ("$x[0]", list(&[7]), Value::Int(7)),
            ("$x.a", map("a", 1), Value::Int(1)),
            ("[1] = $x", list(&[1]), Value::Bool(true)),
            ("toString($x)", Value::Null, Value::Null),
        ] {
            assert_eq!(ev(body, &[("x", x)]), expected, "{body}");
        }
    }

    #[test]
    fn an_operand_out_of_range_is_an_error() {
        for (body, x) in [
            ("-$x", Value::Int(i64::MIN)),
            ("abs($x)", Value::Int(i64::MIN)),
            ("$x + 1", Value::Int(i64::MAX)),
            ("$x AND true", Value::String("true".to_owned())),
            ("CASE WHEN $x THEN 1 END", Value::String("true".to_owned())),
        ] {
            let expr = parse_expression(body).expect("parse");
            let params = HashMap::from([("x".to_owned(), x)]);
            let result = eval_expr(&expr, &params);
            assert!(
                matches!(result, Err(EvalError::Evaluation(_))),
                "{body}: {result:?}"
            );
        }
    }

    #[test]
    fn a_body_over_more_than_its_arguments_is_unsupported() {
        for body in ["x", "EXISTS { (a)-->(b) }"] {
            let expr = parse_expression(body).expect("parse");
            let result = eval_expr(&expr, &HashMap::new());
            assert!(
                matches!(result, Err(EvalError::Unsupported(_))),
                "{body}: {result:?}"
            );
        }
    }

    #[test]
    fn a_call_is_checked_when_it_is_declared() {
        for (body, accepted) in [
            ("toUpper($x)", true),
            ("[y IN $x | abs(y)]", true),
            ("md5($x)", false),
            ("[y IN $x | md5(y)]", false),
            ("toUpper($x, 1)", false),
            ("count($x)", false),
        ] {
            let expr = parse_expression(body).expect("parse");
            assert_eq!(check_calls(&expr).is_ok(), accepted, "{body}");
        }
    }

    fn list(items: &[i64]) -> Value {
        Value::List(items.iter().copied().map(Value::Int).collect())
    }

    fn map(key: &str, value: i64) -> Value {
        Value::Map(HashMap::from([(key.to_owned(), Value::Int(value))]))
    }
}
