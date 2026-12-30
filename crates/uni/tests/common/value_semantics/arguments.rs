// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a function and a list expression do with a null and with an argument of
//! a wrong type.
//!
//! openCypher 9: an expression over a null list is null, a list expression takes
//! a list and nothing else, and a function of a wrong type is an error. `RETURN`
//! evaluates columns and `SET` one row at a time; each had rules of its own, so
//! `reduce(t = 0, x IN null | ..)` was 0, `all(x IN 5 WHERE ..)` true and
//! `date.truncate('month', null)` the month of today.
//!
//! The matrix at the end replaces each argument of each function by a null and
//! by eight types and holds both ways to one answer. [`EXEMPT`] lists the
//! functions that are not in it, each with the reason; the label of `hasLabel`
//! stays as it is, since it is a literal.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use super::*;

/// One `(:F)-[:R]->(:D)` with a value of every type; `n.missing` is a null.
async fn values() -> Result<Uni> {
    let db = database().await?;
    db.schema()
        .label("D")
        .property_nullable("v", DataType::Vector { dimensions: 2 })
        .property_nullable("m", DataType::CypherValue)
        .property_nullable("l", DataType::CypherValue)
        .property_nullable("none", DataType::CypherValue)
        .property_nullable("r", DataType::CypherValue)
        .apply()
        .await?;
    commit(
        &db,
        "CREATE (:F {i: 5, f: 1.5, s: 'abc', b: true, li: [1, 2], dt: date('2020-01-01')})\
         -[:R {w: 1}]->(:D {m: {a: 1}, v: [1.0, 2.0], l: [1, 2]})",
        &Params::new(),
    )
    .await?;
    Ok(db)
}

const MATCH: &str = "MATCH p = (n:F)-[r:R]->(d:D)";

/// The answers of the column evaluator and of the row evaluator.
async fn both(session: &Session, expr: &str, params: &Params) -> [(&'static str, Answer); 2] {
    [
        (
            "RETURN",
            ask(session, &format!("{MATCH} RETURN {expr} AS v"), params).await,
        ),
        (
            "SET",
            ask_after(
                session,
                &format!("{MATCH} SET d.r = {expr}"),
                "MATCH (d:D) RETURN d.r AS v",
                params,
            )
            .await,
        ),
    ]
}

/// Holds each expression to its expected answer on both routes.
async fn hold(cases: Vec<(String, Expect)>, params: &Params) -> Result<()> {
    let db = values().await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for (expr, want) in cases {
        for (route, got) in both(&session, &expr, params).await {
            if !want.met_by(&got) {
                wrong.push(format!("{route} {expr}: {got:?}, want {want:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

fn floats(items: &[f64]) -> Value {
    Value::List(items.iter().copied().map(Value::Float).collect())
}

fn ints(items: &[i64]) -> Value {
    Value::List(items.iter().copied().map(Value::Int).collect())
}

/// The expressions that go through a list, with their answers over `[1, 2]` and
/// over a vector of the same numbers.
fn over_a_list() -> Vec<(&'static str, Value, Value)> {
    let both = |b: bool| (Value::Bool(b), Value::Bool(b));
    let mut all = vec![
        ("[x IN @ | x]", ints(&[1, 2]), floats(&[1.0, 2.0])),
        ("[x IN @ WHERE x > 1]", ints(&[2]), floats(&[2.0])),
        (
            "reduce(t = 0, x IN @ | t + x)",
            Value::Int(3),
            Value::Float(3.0),
        ),
    ];
    for (form, answer) in [
        ("any(x IN @ WHERE x = 1)", true),
        ("all(x IN @ WHERE x = 1)", false),
        ("none(x IN @ WHERE x = 1)", false),
        ("single(x IN @ WHERE x = 1)", true),
    ] {
        let (list, vector) = both(answer);
        all.push((form, list, vector));
    }
    all
}

/// A null list gives null, a vector is the list of its numbers, and what is no
/// list is refused, on every route.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_list_expression_takes_a_list() -> Result<()> {
    let db = values().await?;
    let session = db.session();
    let params = Params::from([
        ("nothing".to_string(), Value::Null),
        ("five".to_string(), Value::Int(5)),
        ("list".to_string(), ints(&[1, 2])),
    ]);
    let mut wrong = Vec::new();
    for (form, of_list, of_vector) in over_a_list() {
        let mut cases = Vec::new();
        for source in ["[1, 2]", "$list", "n.li", "d.l"] {
            cases.push((source, Expect::Is(of_list.clone())));
        }
        cases.push(("d.v", Expect::Is(of_vector)));
        for source in ["null", "$nothing", "n.missing", "d.none"] {
            cases.push((source, Expect::Is(Value::Null)));
        }
        for source in [
            "5", "'abc'", "true", "$five", "n.i", "n.f", "n.s", "n.b", "n.dt", "d.m",
        ] {
            cases.push((source, Expect::Error));
        }
        for (source, want) in cases {
            let expr = form.replace('@', source);
            let mut answers = both(&session, &expr, &params).await.to_vec();
            answers.push((
                "UNWIND",
                ask(
                    &session,
                    &format!("{MATCH} UNWIND [{expr}] AS v RETURN v"),
                    &params,
                )
                .await,
            ));
            answers.push((
                "Locy body",
                locy_ask(
                    &session,
                    &format!(
                        "CREATE RULE one AS MATCH (n:F)-[r:R]->(d:D) YIELD KEY n, {expr} AS v\n\
                         QUERY one RETURN v"
                    ),
                    &params,
                )
                .await,
            ));
            for (route, got) in answers {
                if !want.met_by(&got) {
                    wrong.push(format!("{route} {expr}: {got:?}, want {want:?}"));
                }
            }
        }
        // A null and a list in one column.
        let query = format!(
            "UNWIND [null, [1, 2], null] AS l RETURN {} AS v",
            form.replace('@', "l")
        );
        let got = column(&session, &query, &params).await;
        let want = [Value::Null, of_list, Value::Null];
        let same = got
            .as_ref()
            .is_ok_and(|got| got.iter().map(canon).eq(want.iter().map(canon)));
        if !same {
            wrong.push(format!("{query}: {got:?}, want {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A `WHERE` over what is no list fails; it neither keeps nor drops the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_where_over_no_list_is_an_error() -> Result<()> {
    let db = values().await?;
    let session = db.session();
    let none = Params::new();
    for quantifier in ["all", "any", "none", "single"] {
        for source in ["n.i", "n.s", "n.b"] {
            let query = format!(
                "MATCH (n:F) WHERE {quantifier}(x IN {source} WHERE x > 0) RETURN count(n) AS v"
            );
            let got = ask(&session, &query, &none).await;
            assert!(Expect::Error.met_by(&got), "{query}: {got:?}");
        }
        // Over a null list it is null, which keeps no row.
        let query = format!(
            "MATCH (n:F) WHERE {quantifier}(x IN n.missing WHERE x > 0) RETURN count(n) AS v"
        );
        let got = ask(&session, &query, &none).await;
        assert_eq!(got, Ok(Value::Int(0)), "{query}");
    }
    Ok(())
}

/// A null argument is a null, never an argument left out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_null_is_no_omitted_argument() -> Result<()> {
    let mut cases = Vec::new();
    for (function, unit, value) in [
        ("date", "month", "date('2020-02-03')"),
        ("time", "hour", "time('10:11')"),
        ("localtime", "hour", "localtime('10:11')"),
        ("datetime", "month", "datetime('2020-02-03T01:01:01Z')"),
        (
            "localdatetime",
            "month",
            "localdatetime('2020-02-03T01:01:01')",
        ),
    ] {
        for null in ["null", "n.missing", "$nothing"] {
            for expr in [
                format!("{function}.truncate('{unit}', {null})"),
                format!("{function}.truncate({null}, {value})"),
            ] {
                cases.push((expr, Expect::Is(Value::Null)));
            }
        }
        // Without the argument it is the statement's own time.
        for unit in [unit, "day", "hour"] {
            if function == "date" && unit == "hour" {
                continue;
            }
            cases.push((
                format!(
                    "{function}.truncate('{unit}') = {function}.truncate('{unit}', {function}())"
                ),
                Expect::Is(Value::Bool(true)),
            ));
        }
    }
    for null in ["null", "n.missing", "$nothing"] {
        cases.push((
            format!("datetime.fromEpoch(1, {null})"),
            Expect::Is(Value::Null),
        ));
    }
    cases.push((
        "datetime.fromEpoch(1) = datetime.fromEpoch(1, 0)".to_string(),
        Expect::Is(Value::Bool(true)),
    ));
    let params = Params::from([("nothing".to_string(), Value::Null)]);
    hold(cases, &params).await?;

    let db = values().await?;
    let session = db.session();
    for function in ["percentileCont", "percentileDisc"] {
        for null in ["null", "$nothing"] {
            let query = format!("UNWIND [1, 2, 3] AS x RETURN {function}(x, {null}) AS v");
            let got = ask(&session, &query, &params).await;
            assert!(Expect::Error.met_by(&got), "{query}: {got:?}");
        }
    }
    Ok(())
}

/// Graph4 \[6\], Graph9 \[4\] to \[7\]: a function of a node, a relationship or
/// a map refuses everything else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_function_of_an_element_takes_no_other_value() -> Result<()> {
    let mut cases = Vec::new();
    for wrong in ["n.i", "n.f", "n.s", "n.b", "n.li", "n.dt", "d.v"] {
        for function in ["properties", "keys", "id", "elementId", "labels", "type"] {
            cases.push((format!("{function}({wrong})"), Expect::Error));
        }
    }
    for function in ["id", "elementId", "labels", "type"] {
        cases.push((format!("{function}(d.m)"), Expect::Error));
        cases.push((format!("{function}($five)"), Expect::Error));
    }
    for function in ["properties", "keys", "id", "elementId", "labels", "type"] {
        cases.push((format!("{function}(n.missing)"), Expect::Is(Value::Null)));
    }
    let map = Value::Map([("a".to_string(), Value::Int(1))].into_iter().collect());
    cases.push(("properties(d.m)".to_string(), Expect::Is(map.clone())));
    // Access to a parameter follows the rule of any other value.
    cases.push(("$five.a".to_string(), Expect::Error));
    cases.push(("$map.a".to_string(), Expect::Is(Value::Int(1))));
    cases.push(("$nothing.a".to_string(), Expect::Is(Value::Null)));
    let params = Params::from([
        ("nothing".to_string(), Value::Null),
        ("five".to_string(), Value::Int(5)),
        ("map".to_string(), map.clone()),
    ]);
    hold(cases, &params).await?;

    let db = values().await?;
    let session = db.session();
    for function in ["startNode", "endNode"] {
        for wrong in ["n.i", "n.s", "n.li", "d.m"] {
            let query = format!("{MATCH} RETURN {function}({wrong}) AS v");
            let got = ask(&session, &query, &params).await;
            assert!(Expect::Error.met_by(&got), "{query}: {got:?}");
        }
    }
    let query = "WITH {a: 1} AS m RETURN properties(m) AS v";
    assert_eq!(ask(&session, query, &params).await, Ok(map), "{query}");
    Ok(())
}

/// A projection of a null is null: it has no map to take from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_projection_of_a_null_is_null() -> Result<()> {
    let db = values().await?;
    let session = db.session();
    let none = Params::new();
    for projection in ["{.a}", "{.*}", "{.a, q: 1}"] {
        for query in [
            format!("OPTIONAL MATCH (z:Zip) RETURN z{projection} AS v"),
            format!("WITH null AS z RETURN z{projection} AS v"),
        ] {
            let got = ask(&session, &query, &none).await;
            assert_eq!(got, Ok(Value::Null), "{query}");
        }
        let write =
            format!("MATCH (d:D) OPTIONAL MATCH (z:Zip) SET d.r = coalesce(z{projection}, 'null')");
        let got = ask_after(&session, &write, "MATCH (d:D) RETURN d.r AS v", &none).await;
        assert_eq!(got, Ok(Value::String("null".into())), "{write}");
    }
    let query = "MATCH (d:D) WITH d.m AS z RETURN z{.a, .b} AS v";
    let kept = Value::Map(
        [
            ("a".to_string(), Value::Int(1)),
            ("b".to_string(), Value::Null),
        ]
        .into_iter()
        .collect(),
    );
    assert_eq!(ask(&session, query, &none).await, Ok(kept), "{query}");
    Ok(())
}

/// A vector is a list of its numbers to whatever takes a list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vector_is_a_list_of_numbers() -> Result<()> {
    let cases = [
        ("1.0 IN d.v", Value::Bool(true)),
        ("3.0 IN d.v", Value::Bool(false)),
        ("head(d.v)", Value::Float(1.0)),
        ("last(d.v)", Value::Float(2.0)),
        ("tail(d.v)", floats(&[2.0])),
        ("reverse(d.v)", floats(&[2.0, 1.0])),
        ("size(d.v)", Value::Int(2)),
        ("d.v[0]", Value::Float(1.0)),
    ];
    hold(
        cases
            .into_iter()
            .map(|(expr, want)| (expr.to_string(), Expect::Is(want)))
            .collect(),
        &Params::new(),
    )
    .await?;

    let db = values().await?;
    let write = "MATCH (d:D) FOREACH (x IN d.v | CREATE (:Made {x: x}))";
    let read = "MATCH (z:Made) WITH z.x AS x ORDER BY x RETURN collect(x) AS v";
    assert_eq!(
        ask_after(&db.session(), write, read, &Params::new()).await,
        Ok(floats(&[1.0, 2.0])),
        "{write}"
    );
    Ok(())
}

/// A null, then one value of each type.
const ARGUMENTS: [&str; 9] = [
    "n.missing",
    "n.i",
    "n.f",
    "n.s",
    "n.b",
    "n.li",
    "n.dt",
    "d.m",
    "d.v",
];

/// `(function, position)` pairs that take a null for "as it is".
///
/// `nullIf(1, null)` is 1, since a null equals nothing.
fn takes_a_null(function: &str, position: usize) -> bool {
    (function == "nullIf" && position == 1) || (function.ends_with(".truncate") && position == 2)
}

/// Runs each function with good arguments and with each one replaced by each of
/// [`ARGUMENTS`]. `RETURN` and `SET` must answer alike, and a null argument must
/// give null or an error.
async fn matrix(calls: &[Call]) -> Result<()> {
    let db = values().await?;
    let session = db.session();
    let none = Params::new();
    let mut wrong = Vec::new();
    for (function, good) in calls {
        let call = |args: &[&str]| {
            let call = format!("{function}({})", args.join(", "));
            // A property holds no nodes and relationships.
            match *function {
                "nodes" | "relationships" => format!("size({call})"),
                _ => call,
            }
        };
        let mut calls = vec![(call(good), false, true)];
        for position in 0..good.len() {
            if *function == "hasLabel" && position == 1 {
                continue;
            }
            for argument in ARGUMENTS {
                let mut args = good.to_vec();
                args[position] = argument;
                let null = argument == "n.missing" && !takes_a_null(function, position);
                calls.push((call(&args), null, false));
            }
        }
        for (expr, null, is_good) in calls {
            let [(_, columns), (_, row)] = both(&session, &expr, &none).await;
            let agree = match (&columns, &row) {
                (Ok(a), Ok(b)) => canon(a) == canon(b),
                (Err(_), Err(_)) => true,
                _ => false,
            };
            let null_kept = !null || columns.as_ref().map_or(true, Value::is_null);
            if !agree || !null_kept || (is_good && columns.is_err()) {
                wrong.push(format!("{expr}: RETURN {columns:?}, SET {row:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}: {wrong:#?}", wrong.len());
    Ok(())
}

/// A function and arguments it takes.
type Call = (&'static str, &'static [&'static str]);

const HALF: &[&str] = &["0.5"];
const TEXT: &[&str] = &["'a b'"];
const LIST: &[&str] = &["[1, 2]"];
const DATE: &[&str] = &["'2020-01-01'"];
const TIME: &[&str] = &["'10:00'"];
const DATETIME: &[&str] = &["'2020-01-01T10:00:00'"];
const INSTANT: &[&str] = &["datetime('2020-01-01T10:00:00Z')"];
const DATES: &[&str] = &["date('2020-01-01')", "date('2020-02-03')"];
const INTERVAL: &[&str] = &["btic('2020')"];
const TWO_INTERVALS: &[&str] = &["btic('2020')", "btic('2021')"];

const NUMBERS: &[Call] = &[
    ("sqrt", HALF),
    ("log", HALF),
    ("log10", HALF),
    ("asin", HALF),
    ("acos", HALF),
    ("exp", HALF),
    ("ceil", HALF),
    ("floor", HALF),
    ("sin", HALF),
    ("cos", HALF),
];

const MORE_NUMBERS: &[Call] = &[
    ("ln", HALF),
    ("tan", HALF),
    ("atan", HALF),
    ("degrees", HALF),
    ("radians", HALF),
    ("haversin", HALF),
    ("sign", HALF),
    ("abs", HALF),
    ("round", HALF),
    ("round", &["1.55", "1"]),
    ("pow", &["2", "3"]),
    ("atan2", &["1", "1"]),
];

const TEXTS: &[Call] = &[
    ("trim", TEXT),
    ("lTrim", TEXT),
    ("rTrim", TEXT),
    ("toUpper", TEXT),
    ("toLower", TEXT),
    ("reverse", TEXT),
    ("size", TEXT),
    ("left", &["'abc'", "1"]),
    ("right", &["'abc'", "1"]),
];

const PARTS_OF_TEXTS: &[Call] = &[
    ("replace", &["'abc'", "'a'", "'x'"]),
    ("lpad", &["'abc'", "5", "'x'"]),
    ("rpad", &["'abc'", "5", "'x'"]),
    ("substring", &["'abc'", "1", "1"]),
    ("split", &["'abc'", "'b'"]),
];

const LISTS: &[Call] = &[
    ("head", LIST),
    ("last", LIST),
    ("tail", LIST),
    ("reverse", LIST),
    ("size", LIST),
    ("range", &["0", "2", "1"]),
];

const ELEMENTS: &[Call] = &[
    ("id", &["n"]),
    ("elementId", &["n"]),
    ("labels", &["n"]),
    ("properties", &["n"]),
    ("keys", &["n"]),
    ("type", &["r"]),
    ("length", &["p"]),
    ("nodes", &["p"]),
    ("relationships", &["p"]),
    ("hasLabel", &["n", "'F'"]),
];

const CONVERSIONS: &[Call] = &[
    ("toInteger", &["'1'"]),
    ("toFloat", &["'1'"]),
    ("toString", &["'1'"]),
    ("toBoolean", &["'true'"]),
    ("nullIf", &["1", "2"]),
    (
        "crdt_values",
        &[r#"'{"t": "lr", "d": {"value": "a", "timestamp": 1}}'"#],
    ),
];

const BITS: &[Call] = &[
    ("uni.bitwise.or", &["1", "2"]),
    ("uni.bitwise.and", &["1", "2"]),
    ("uni.bitwise.xor", &["1", "2"]),
    ("uni.bitwise.shiftLeft", &["1", "2"]),
    ("uni.bitwise.shiftRight", &["1", "2"]),
    ("uni.bitwise.not", &["1"]),
];

const CLOCKS: &[Call] = &[
    ("date", DATE),
    ("date.statement", DATE),
    ("date.transaction", DATE),
    ("date.realtime", DATE),
    ("time", TIME),
    ("time.statement", TIME),
    ("time.transaction", TIME),
    ("time.realtime", TIME),
    ("localtime", TIME),
    ("localtime.statement", TIME),
    ("localtime.transaction", TIME),
    ("localtime.realtime", TIME),
];

const DATED_CLOCKS: &[Call] = &[
    ("datetime", DATETIME),
    ("datetime.statement", DATETIME),
    ("datetime.transaction", DATETIME),
    ("datetime.realtime", DATETIME),
    ("localdatetime", DATETIME),
    ("localdatetime.statement", DATETIME),
    ("localdatetime.transaction", DATETIME),
    ("localdatetime.realtime", DATETIME),
];

const PARTS_OF_DATES: &[Call] = &[
    ("year", INSTANT),
    ("month", INSTANT),
    ("day", INSTANT),
    ("hour", INSTANT),
    ("minute", INSTANT),
    ("second", INSTANT),
    ("datetime.fromEpoch", &["1", "1"]),
    ("datetime.fromEpochMillis", &["1"]),
];

const DURATIONS: &[Call] = &[
    ("duration", &["'P1D'"]),
    ("duration.between", DATES),
    ("duration.inMonths", DATES),
    ("duration.inDays", DATES),
    ("duration.inSeconds", DATES),
];

const TRUNCATIONS: &[Call] = &[
    (
        "date.truncate",
        &["'month'", "date('2020-02-03')", "{day: 2}"],
    ),
    ("time.truncate", &["'hour'", "time('10:11')", "{minute: 2}"]),
    (
        "localtime.truncate",
        &["'hour'", "localtime('10:11')", "{minute: 2}"],
    ),
    (
        "datetime.truncate",
        &["'month'", "datetime('2020-02-03T01:01:01Z')", "{day: 2}"],
    ),
    (
        "localdatetime.truncate",
        &[
            "'month'",
            "localdatetime('2020-02-03T01:01:01')",
            "{day: 2}",
        ],
    ),
];

const INTERVALS: &[Call] = &[
    ("btic", &["'2020'"]),
    ("btic_lo", INTERVAL),
    ("btic_hi", INTERVAL),
    ("btic_duration", INTERVAL),
    ("btic_is_instant", INTERVAL),
    ("btic_is_unbounded", INTERVAL),
    ("btic_is_finite", INTERVAL),
    ("btic_granularity", INTERVAL),
    ("btic_lo_granularity", INTERVAL),
    ("btic_hi_granularity", INTERVAL),
    ("btic_certainty", INTERVAL),
    ("btic_lo_certainty", INTERVAL),
    ("btic_hi_certainty", INTERVAL),
];

const RELATIONS_OF_INTERVALS: &[Call] = &[
    ("btic_overlaps", TWO_INTERVALS),
    ("btic_contains", TWO_INTERVALS),
    ("btic_before", TWO_INTERVALS),
    ("btic_after", TWO_INTERVALS),
    ("btic_meets", TWO_INTERVALS),
    ("btic_adjacent", TWO_INTERVALS),
    ("btic_disjoint", TWO_INTERVALS),
];

const MORE_RELATIONS_OF_INTERVALS: &[Call] = &[
    ("btic_equals", TWO_INTERVALS),
    ("btic_starts", TWO_INTERVALS),
    ("btic_during", TWO_INTERVALS),
    ("btic_finishes", TWO_INTERVALS),
    ("btic_intersection", TWO_INTERVALS),
    ("btic_span", TWO_INTERVALS),
    ("btic_gap", TWO_INTERVALS),
    (
        "btic_contains_point",
        &["btic('2020')", "datetime('2020-02-03T01:01:01Z')"],
    ),
];

const POINTS_AND_VECTORS: &[Call] = &[
    ("point", &["{x: 1.0, y: 2.0}"]),
    ("distance", &["point({x: 1, y: 2})", "point({x: 1, y: 3})"]),
    (
        "point.withinBBox",
        &[
            "point({x: 1, y: 2})",
            "point({x: 0, y: 0})",
            "point({x: 3, y: 3})",
        ],
    ),
    ("vector_distance", &["[1.0, 2.0]", "[1.0, 3.0]", "'l2'"]),
    ("vector_similarity", &["[1.0, 2.0]", "[1.0, 3.0]"]),
    (
        "sparse_similar_to",
        &[
            "{indices: [1], values: [0.5]}",
            "{indices: [1], values: [2.0]}",
        ],
    ),
];

/// Every group. Each has a test of its own, so that none runs long.
const MATRIX: &[&[Call]] = &[
    NUMBERS,
    MORE_NUMBERS,
    TEXTS,
    PARTS_OF_TEXTS,
    LISTS,
    ELEMENTS,
    CONVERSIONS,
    BITS,
    CLOCKS,
    DATED_CLOCKS,
    PARTS_OF_DATES,
    DURATIONS,
    TRUNCATIONS,
    INTERVALS,
    RELATIONS_OF_INTERVALS,
    MORE_RELATIONS_OF_INTERVALS,
    POINTS_AND_VECTORS,
];

/// Functions the matrix leaves out, and why.
const EXEMPT: &[(&str, &str)] = &[
    ("coalesce", "a null argument is what it is for"),
    ("rand", "takes no argument"),
    ("e", "takes no argument"),
    ("pi", "takes no argument"),
    ("startNode", "reads the graph; see the test of elements"),
    ("endNode", "reads the graph; see the test of elements"),
    ("created_at", "reads the graph and is refused in SET"),
    ("updated_at", "reads the graph and is refused in SET"),
    (
        "uni.temporal.validAt",
        "a condition: no element is valid at no time, so a null is false",
    ),
    (
        "similar_to",
        "scores a property with its index and model, which SET does not have",
    ),
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_numbers() -> Result<()> {
    matrix(NUMBERS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_more_numbers() -> Result<()> {
    matrix(MORE_NUMBERS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_texts() -> Result<()> {
    matrix(TEXTS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_parts_of_texts() -> Result<()> {
    matrix(PARTS_OF_TEXTS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_lists() -> Result<()> {
    matrix(LISTS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_elements() -> Result<()> {
    matrix(ELEMENTS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_conversions() -> Result<()> {
    matrix(CONVERSIONS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_bits() -> Result<()> {
    matrix(BITS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_clocks() -> Result<()> {
    matrix(CLOCKS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_dated_clocks() -> Result<()> {
    matrix(DATED_CLOCKS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_parts_of_dates() -> Result<()> {
    matrix(PARTS_OF_DATES).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_durations() -> Result<()> {
    matrix(DURATIONS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_truncations() -> Result<()> {
    matrix(TRUNCATIONS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_intervals() -> Result<()> {
    matrix(INTERVALS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_relations_of_intervals() -> Result<()> {
    matrix(RELATIONS_OF_INTERVALS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_more_relations_of_intervals() -> Result<()> {
    matrix(MORE_RELATIONS_OF_INTERVALS).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_evaluators_agree_on_points_and_vectors() -> Result<()> {
    matrix(POINTS_AND_VECTORS).await
}

/// A function added to the table needs a line in the matrix, or a reason.
#[test]
fn the_matrix_misses_no_function() {
    let covered: Vec<String> = MATRIX
        .iter()
        .flat_map(|calls| calls.iter().map(|(name, _)| *name))
        .chain(EXEMPT.iter().map(|(name, _)| *name))
        .map(str::to_ascii_lowercase)
        .collect();
    let known: Vec<&[&str]> = uni_query_functions::functions::names().collect();
    let missing: Vec<_> = known
        .iter()
        .filter(|names| !names.iter().any(|name| covered.iter().any(|c| c == name)))
        .collect();
    assert!(missing.is_empty(), "in no group: {missing:?}");
    let unknown: Vec<_> = covered
        .iter()
        .filter(|name| !known.iter().any(|names| names.contains(&name.as_str())))
        .collect();
    assert!(unknown.is_empty(), "no built-in function: {unknown:?}");
}
