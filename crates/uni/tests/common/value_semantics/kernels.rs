// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! One kernel per function, whichever plan an argument reaches it through:
//! `functions` asks every evaluator over an undeclared property, this module
//! asks the columnar one over a declared column, over a constant, and over an
//! argument the library's planner cannot compile (a list comprehension).

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use super::*;

enum Want {
    Is(Value),
    Fails,
}
use Want::{Fails, Is};

fn text(s: &str) -> Want {
    Is(Value::String(s.to_string()))
}
fn int(i: i64) -> Want {
    Is(Value::Int(i))
}
fn float(f: f64) -> Want {
    Is(Value::Float(f))
}
fn null() -> Want {
    Is(Value::Null)
}
fn yes() -> Want {
    Is(Value::Bool(true))
}
fn texts(items: &[&str]) -> Want {
    Is(Value::List(
        items
            .iter()
            .map(|s| Value::String((*s).to_string()))
            .collect(),
    ))
}

/// `(expression over @, value of @, answer)`. Pages are OC9's.
fn cases() -> Vec<(&'static str, &'static str, Want)> {
    const MIN: &str = "-9223372036854775808";
    const MAX: &str = "9223372036854775807";
    vec![
        // pp. 184-192. Text a function returns is text: equal to equal text,
        // found in a list, ordered and concatenated as such.
        ("left(@, 2)", "'abc'", text("ab")),
        ("left(@, 2) = 'ab'", "'abc'", yes()),
        ("left(@, 2) <> 'zz'", "'abc'", yes()),
        ("left(@, 2) < 'zz'", "'abc'", yes()),
        ("left(@, 2) IN ['ab']", "'abc'", yes()),
        ("left(@, 2) + 'x'", "'abc'", text("abx")),
        ("reverse(@) + 'x'", "'abc'", text("cbax")),
        ("size(@) + 9223372036854775807", "'abc'", Fails),
        ("right(@, 2) = 'bc'", "'abc'", yes()),
        ("right(@, 2)", "'a\u{e9}\u{2003}'", text("\u{e9}\u{2003}")),
        ("left(@, 2)", "'\u{e9}\u{2003}a'", text("\u{e9}\u{2003}")),
        ("left(@, 0)", "'abc'", text("")),
        ("right(@, 0)", "'abc'", text("")),
        ("right(@, 9)", "'abc'", text("abc")),
        ("left(@, 2.0)", "'abc'", Fails),
        ("left(@, -1)", "'abc'", Fails),
        ("left(null, null)", "'abc'", null()),
        ("toUpper(@) = 'ABC'", "'abc'", yes()),
        ("toLower(@) = 'abc'", "'ABC'", yes()),
        ("toUpper(@)", "'stra\u{df}e'", text("STRASSE")),
        ("trim(@) = 'abc'", "' abc\t'", yes()),
        ("lTrim(@) = 'abc '", "' abc '", yes()),
        ("rTrim(@) = ' abc'", "' abc '", yes()),
        ("replace(@, 'b', 'x') = 'axc'", "'abc'", yes()),
        ("replace(@, 'z', 'x')", "'abc'", text("abc")),
        ("replace(@, null, 'x')", "'abc'", null()),
        ("substring(@, 1) = 'bc'", "'abc'", yes()),
        ("substring(@, 1, 1) = 'b'", "'abc'", yes()),
        ("substring(@, null)", "'abc'", Fails),
        ("reverse(@) = 'cba'", "'abc'", yes()),
        ("split(@, 'b')", "'abc'", texts(&["a", "c"])),
        ("toString(@) = 'abc'", "'abc'", yes()),
        ("lpad(@, 4, 'x') = 'xabc'", "'abc'", yes()),
        ("rpad(@, 4, 'x') = 'abcx'", "'abc'", yes()),
        // Each takes text.
        ("trim(@)", "5", Fails),
        ("toUpper(@)", "5", Fails),
        ("left(@, 1)", "5", Fails),
        ("replace(@, 'a', 'b')", "5", Fails),
        // pp. 168-181.
        ("abs(@)", "-5", int(5)),
        ("abs(@)", "-2.5", float(2.5)),
        ("abs(@)", MIN, Fails),
        ("ceil(@)", "0.1", float(1.0)),
        ("floor(@)", "0.9", float(0.0)),
        ("round(@)", "3.141592", float(3.0)),
        ("sign(@)", "-17", int(-1)),
        ("sign(@)", "0.0", int(0)),
        ("exp(@)", "0", float(1.0)),
        ("log(@)", "1", float(0.0)),
        ("log(@)", "-1", null()),
        ("log10(@)", "100", float(2.0)),
        ("log10(@)", "-1", null()),
        ("sqrt(@)", "256", float(16.0)),
        ("sqrt(@)", "-1.5", null()),
        ("asin(@)", "1.5", null()),
        ("acos(@)", "1", float(0.0)),
        ("atan(@)", "0", float(0.0)),
        ("atan2(@, 1)", "0", float(0.0)),
        ("sin(@)", "0", float(0.0)),
        ("cos(@)", "0", float(1.0)),
        ("tan(@)", "0", float(0.0)),
        ("degrees(@)", "0", float(0.0)),
        ("radians(@)", "0", float(0.0)),
        ("haversin(@)", "0", float(0.0)),
        ("sqrt(@)", "'x'", Fails),
        // Extensions.
        ("ln(@)", "1", float(0.0)),
        ("pow(@, 3)", "2", float(8.0)),
        ("nullIf(@, 1.0)", "1", null()),
        ("nullIf(@, 'a')", "1", int(1)),
        ("nullIf(@, null)", "1", int(1)),
        // Literals2 [9], [10]: an integer the type cannot hold is an error.
        ("-(@)", MIN, Fails),
        ("-(@)", "5", int(-5)),
        ("-(@)", "1.5", float(-1.5)),
        ("@ / -1", MIN, Fails),
        ("@ % -1", MIN, int(0)),
        ("@ / 0", "1", Fails),
        ("@ % 0", "1", Fails),
        ("@ + 1", MAX, Fails),
        ("@ - 1", MIN, Fails),
        ("@ * 2", MAX, Fails),
        // p. 142.
        ("length(@)", "{a: 1}", Fails),
        ("size([null, 1.0 + 1.0])", "1", int(2)),
        ("[null, 1.0 + 1.0][1]", "1", float(2.0)),
        ("[null, toUpper(@)][1]", "'a'", text("A")),
        ("[toUpper(@), null][0]", "'a'", text("A")),
        ("[null, @ + 1][1]", "1", int(2)),
        // One argument, two or three: not more.
        ("toUpper(@, 'b')", "'a'", Fails),
        ("trim(@, 'a')", "'a'", Fails),
        ("left(@, 1, 1)", "'a'", Fails),
        ("replace(@, 'a', 'b', 'c')", "'a'", Fails),
        ("reverse(@, 'b')", "'a'", Fails),
        ("substring(@, 0, 1, 1)", "'a'", Fails),
        ("split(@, 'a', 'b')", "'a'", Fails),
        ("size(@, 1)", "'a'", Fails),
        ("toString(@, 1)", "'a'", Fails),
        ("toInteger(@, 1)", "1", Fails),
        ("abs(@, 1)", "1", Fails),
        ("sqrt(@, 1)", "1", Fails),
        ("log(@, 10)", "1", Fails),
        ("ceil(@, 1)", "1", Fails),
        ("nullIf(@, 2, 3)", "1", Fails),
        ("pow(@, 2, 3)", "1", Fails),
        ("head([@], 1)", "1", Fails),
        ("pi(@)", "1", Fails),
        ("rand(@)", "1", Fails),
        ("count(@, 1)", "1", Fails),
        ("sum(@, 1)", "1", Fails),
        ("collect(@, 1)", "1", Fails),
    ]
}

fn declared(value: &Value) -> Option<(&'static str, DataType)> {
    Some(match value {
        Value::String(_) => ("s", DataType::String),
        Value::Int(_) => ("i", DataType::Int64),
        Value::Float(_) => ("f", DataType::Float64),
        _ => return None,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_answers_alike_whatever_plan_its_argument_needs() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("Typed")
        .property_nullable("s", DataType::String)
        .property_nullable("i", DataType::Int64)
        .property_nullable("f", DataType::Float64)
        .apply()
        .await?;
    commit(&db, "CREATE (:Typed)", &Params::new()).await?;
    let mut wrong = String::new();
    for (template, argument, want) in cases() {
        let value = eval(&db, argument).await?;
        let mut operands = vec![
            ("constant", format!("({argument})")),
            ("comprehension", format!("head([y IN [{argument}] | y])")),
        ];
        if let Some((name, _)) = declared(&value) {
            commit(
                &db,
                &format!("MATCH (n:Typed) SET n.{name} = $x"),
                &Params::from([("x".into(), value)]),
            )
            .await?;
            operands.push(("declared", format!("n.{name}")));
        }
        for (carrier, operand) in operands {
            let e = template.replace('@', &operand);
            let got = ask(
                &db.session(),
                &format!("MATCH (n:Typed) RETURN {e} AS v"),
                &Params::new(),
            )
            .await;
            let expect = match &want {
                Is(v) => Expect::Is(v.clone()),
                Fails => Expect::Error,
            };
            if !expect.met_by(&got) {
                wrong +=
                    &format!("{template} of {argument} ({carrier}): {got:?}, not {expect:?}\n");
            }
        }
    }
    anyhow::ensure!(
        wrong.is_empty(),
        "{} wrong:\n{wrong}",
        wrong.lines().count()
    );
    Ok(())
}

/// Openings of an expression that nest, and what closes them.
const NESTINGS: &[(&str, &str, &str)] = &[
    ("(", "-9223372036854775808", ")"),
    ("[", "-9223372036854775808", "]"),
];

/// The smallest integer is one value, in parentheses or not; its magnitude
/// alone is none (Literals2 \[8\]-\[10\]).
#[tokio::test]
async fn the_smallest_integer_parses_in_parentheses() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    for (open, inner, close) in NESTINGS {
        for depth in 1..4 {
            let e = format!("{}{inner}{}", open.repeat(depth), close.repeat(depth));
            let got = eval(&db, &e).await?;
            let mut value = &got;
            while let Value::List(items) = value {
                value = &items[0];
            }
            assert_eq!(value, &Value::Int(i64::MIN), "{e}");
        }
    }
    Ok(())
}

/// `SKIP` and `LIMIT` take the answer the same expression has elsewhere.
#[tokio::test]
async fn a_limit_computes_as_any_expression_does() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let rows = |limit: &'static str| {
        let session = db.session();
        async move {
            let query = format!("UNWIND range(1, 9) AS x RETURN x LIMIT {limit}");
            session.query(&query).await.map(|rows| rows.len())
        }
    };
    for (limit, want) in [("7 / 2", 3), ("7 % 4", 3), ("abs(-2)", 2), ("-(-4)", 4)] {
        assert_eq!(rows(limit).await?, want, "LIMIT {limit}");
    }
    for limit in [
        "1 % 0",
        "1 / 0",
        "9223372036854775807 + 1",
        "-(-9223372036854775808)",
        "abs(-9223372036854775808)",
    ] {
        assert!(rows(limit).await.is_err(), "LIMIT {limit}");
    }
    Ok(())
}
