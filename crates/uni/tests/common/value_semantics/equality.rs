// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Pairs of values through every construct that decides whether two values are
//! the same.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, Value};

use super::*;

/// How two values compare under the four operators (OC9 pp. 26-28).
#[derive(Clone, Copy, PartialEq)]
enum Order {
    Equal,
    /// Less or greater.
    Apart,
    /// A number and NaN: every operator is false (Comparison2 \[5\]).
    Unordered,
    /// Every operator is null.
    Null,
    /// openCypher does not say.
    Open,
}
use Order::{Apart, Equal, Null, Open, Unordered};

const T: Option<bool> = Some(true);
const F: Option<bool> = Some(false);

/// Two values and their relations.
struct Pair {
    a: &'static str,
    b: &'static str,
    /// `a = b`.
    equal: Option<bool>,
    /// Whether `DISTINCT`, grouping and `UNION` see one value (OC9 p. 31:
    /// equality, except that null is null and NaN is NaN).
    same: bool,
    order: Order,
    /// Its row in the design.
    row: &'static str,
}

const fn pair(
    a: &'static str,
    b: &'static str,
    equal: Option<bool>,
    same: bool,
    order: Order,
    row: &'static str,
) -> Pair {
    Pair {
        a,
        b,
        equal,
        same,
        order,
        row,
    }
}

const NUM: &str = "R1 numbers";
const ZONE: &str = "R1 zoned instants";
const NEST: &str = "R1 nested values";
const KIND: &str = "R1 kinds";
const DATE_TEXT: &str = "R1 date-like text";
const POINT: &str = "R1 points";
const NAN: &str = "R1 NaN and null";
const DUR: &str = "R1 durations";

/// A null written to a column of any value is not null once it is flushed.
const STORED_NULL: Owner = Owner("unplanned", "a flushed null in a column of any value");

const PAIRS: &[Pair] = &[
    // Numbers compare by exact value: OC9 p. 26, Comparison1 [8], [10]-[13].
    pair("1", "1.0", T, true, Equal, NUM),
    pair("1", "2", F, false, Apart, NUM),
    pair("0.0", "-0.0", T, true, Equal, NUM),
    pair("0", "-0.0", T, true, Equal, NUM),
    pair(
        "9007199254740993",
        "9007199254740992.0",
        F,
        false,
        Apart,
        NUM,
    ),
    pair(
        "9223372036854775807",
        "9223372036854775808.0",
        F,
        false,
        Apart,
        NUM,
    ),
    // NaN and null: Comparison1 [8], [15]; Comparison2 [5]; OC9 p. 31.
    pair("0.0 / 0.0", "0.0 / 0.0", F, true, Unordered, NAN),
    pair("0.0 / 0.0", "1", F, false, Unordered, NAN),
    pair("0.0 / 0.0", "'a'", F, false, Null, NAN),
    pair("null", "null", None, true, Null, NAN),
    pair("null", "1", None, false, Null, NAN),
    pair("[0.0 / 0.0]", "[0.0 / 0.0]", F, true, Unordered, NAN),
    // Two kinds are never equal, and compare to null: Comparison1 [9],
    // Comparison2 [3].
    pair("1", "'1'", F, false, Null, KIND),
    pair("true", "'true'", F, false, Null, KIND),
    pair("1", "true", F, false, Null, KIND),
    pair("['1']", "[1]", F, false, Null, KIND),
    // Text is text: Comparison3 [5]-[8].
    pair("'a'", "'A'", F, false, Apart, KIND),
    pair("'\u{e9}'", "'e\u{301}'", F, false, Apart, KIND),
    pair(
        "date('2020-01-01')",
        "'2020-01-01'",
        F,
        false,
        Null,
        DATE_TEXT,
    ),
    pair(
        "'2020-01-01T10:00Z'",
        "'2020-01-01T10:00:00Z'",
        F,
        false,
        Apart,
        DATE_TEXT,
    ),
    // Lists: Comparison1 [6], Comparison2 [4], OC9 p. 27.
    pair("[1, 2]", "[1.0, 2]", T, true, Equal, NEST),
    pair("[1, 2]", "[2, 1]", F, false, Apart, NEST),
    pair("[1, 2]", "[1]", F, false, Apart, NEST),
    pair("[]", "[]", T, true, Equal, NEST),
    pair("[1, null]", "[1, null]", None, true, Null, NEST),
    pair("[1, null]", "[2, null]", F, false, Apart, NEST),
    pair("[[1], [2, 3]]", "[[1], [null]]", F, false, Null, NEST),
    pair(
        "['a,s:b']",
        "['a', 'b']",
        F,
        false,
        Apart,
        "R1 row DISTINCT over text",
    ),
    // Maps: Comparison1 [7], OC9 p. 28.
    pair("{k: 1}", "{k: 1.0}", T, true, Equal, NEST),
    pair("{k: 1, l: 2}", "{l: 2, k: 1}", T, true, Equal, NEST),
    pair("{k: null}", "{k: null}", None, true, Null, NEST),
    pair("{k: null}", "{}", F, false, Null, NEST),
    pair(
        "{k: 1, l: null}",
        "{k: null, l: 1}",
        None,
        false,
        Null,
        NEST,
    ),
    pair(
        "{k: [1, {l: 2}]}",
        "{k: [1.0, {l: 2.0}]}",
        T,
        true,
        Equal,
        NEST,
    ),
    // Zoned values compare by instant: Temporal7 [3], [5] with OC9 p. 25.
    pair(
        "datetime('2020-01-01T10:00Z')",
        "datetime('2020-01-01T11:00+01:00')",
        T,
        true,
        Equal,
        ZONE,
    ),
    pair(
        "datetime('2020-01-01T10:00Z')",
        "datetime('2020-01-01T11:00[Europe/Berlin]')",
        T,
        true,
        Equal,
        ZONE,
    ),
    pair(
        "datetime('2020-01-01T10:00Z')",
        "datetime('2020-01-01T10:00+01:00')",
        F,
        false,
        Apart,
        ZONE,
    ),
    pair(
        "time('10:00Z')",
        "time('11:00+01:00')",
        T,
        true,
        Equal,
        ZONE,
    ),
    pair(
        "[datetime('2020-01-01T10:00Z')]",
        "[datetime('2020-01-01T11:00+01:00')]",
        T,
        true,
        Equal,
        ZONE,
    ),
    pair(
        "{t: time('10:00Z')}",
        "{t: time('11:00+01:00')}",
        T,
        true,
        Equal,
        ZONE,
    ),
    // Durations: Temporal7 [6]. Two that differ do not compare, or `<=` and
    // `>=` would say they are equal.
    pair(
        "duration('PT70S')",
        "duration('PT1M10S')",
        T,
        true,
        Equal,
        DUR,
    ),
    pair(
        "duration({days: 13, hours: 40})",
        "duration({days: 14, hours: 16})",
        F,
        false,
        Null,
        DUR,
    ),
    // An extension type (OC9 p. 28): equal by its present coordinates.
    pair(
        "point({x: 1, y: 2})",
        "point({x: 1, y: 2})",
        T,
        true,
        Equal,
        POINT,
    ),
    pair(
        "point({x: 1, y: 2})",
        "point({x: 1, y: 3})",
        F,
        false,
        Open,
        POINT,
    ),
];

/// The column type both values of a pair fit, or one for any value.
fn column_type(a: &Value, b: &Value) -> DataType {
    use uni_common::TemporalValue as Temporal;
    let of = |v: &Value| match v {
        Value::Bool(_) => DataType::Bool,
        Value::Int(_) => DataType::Int64,
        Value::Float(_) => DataType::Float64,
        Value::String(_) => DataType::String,
        Value::Temporal(Temporal::DateTime { .. }) => DataType::DateTime,
        Value::Temporal(Temporal::Time { .. }) => DataType::Time,
        Value::Temporal(Temporal::Duration { .. }) => DataType::Duration,
        _ => DataType::CypherValue,
    };
    let (a, b) = (of(a), of(b));
    if a == b { a } else { DataType::CypherValue }
}

/// Where the two values of a pair are when an engine compares them.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Carrier {
    Literal,
    Parameter,
    DeclaredFlushed,
    DeclaredUnflushed,
    Schemaless,
}

impl Carrier {
    fn name(self) -> &'static str {
        match self {
            Carrier::Literal => "literal",
            Carrier::Parameter => "parameter",
            Carrier::DeclaredFlushed => "declared flushed",
            Carrier::DeclaredUnflushed => "declared unflushed",
            Carrier::Schemaless => "schemaless",
        }
    }

    fn stored(self) -> bool {
        !matches!(self, Carrier::Literal | Carrier::Parameter)
    }
}

/// A database with one label `P{i}` for each pair: a node `k: 'pair'` with both
/// values as `a` and `b`, and a node for each value as `v`, `k: 'a'` and `'b'`.
async fn store(carrier: Carrier, values: &[(Value, Value)]) -> Result<Uni> {
    // A timed flush would turn the unflushed carriers into flushed ones on a
    // slow machine, and a flushed null is answered differently.
    let db = Uni::in_memory()
        .config(uni_db::UniConfig {
            auto_flush_interval: None,
            ..Default::default()
        })
        .build()
        .await?;
    if matches!(
        carrier,
        Carrier::DeclaredFlushed | Carrier::DeclaredUnflushed
    ) {
        let mut schema = db.schema().label("One").done();
        for (i, (a, b)) in values.iter().enumerate() {
            let both = column_type(a, b);
            schema = schema
                .label(&format!("P{i}"))
                .property_nullable("k", DataType::String)
                .property_nullable("a", column_type(a, a))
                .property_nullable("b", column_type(b, b))
                .property_nullable("v", both)
                .done();
        }
        schema.apply().await?;
    }
    commit(&db, "CREATE (:One {i: 1})", &Params::new()).await?;
    for (i, (a, b)) in values.iter().enumerate() {
        if !carrier.stored()
            || carrier == Carrier::Schemaless && (needs_declaration(a) || needs_declaration(b))
        {
            continue;
        }
        let params = Params::from([("a".into(), a.clone()), ("b".into(), b.clone())]);
        commit(
            &db,
            &format!(
                "CREATE (:P{i} {{k: 'pair', a: $a, b: $b}}), (:P{i} {{k: 'a', v: $a}}), \
                 (:P{i} {{k: 'b', v: $b}})"
            ),
            &params,
        )
        .await?;
    }
    if carrier == Carrier::DeclaredFlushed {
        db.flush().await?;
    }
    Ok(db)
}

fn negate(t: Option<bool>) -> Option<bool> {
    t.map(|t| !t)
}

/// Every construct over one pair, from one carrier.
async fn check(
    sheet: &mut Sheet,
    db: &Uni,
    i: usize,
    p: &Pair,
    carrier: Carrier,
    v: &(Value, Value),
) {
    let s = &db.session();
    let none = Params::new();
    let given = Params::from([("a".into(), v.0.clone()), ("b".into(), v.1.clone())]);
    let params = if carrier == Carrier::Parameter {
        &given
    } else {
        &none
    };
    // The clause before an expression, and the two operands in it.
    let (from, a, b) = match carrier {
        Carrier::Literal => (String::new(), format!("({})", p.a), format!("({})", p.b)),
        Carrier::Parameter => (String::new(), "$a".into(), "$b".into()),
        _ => (
            format!("MATCH (n:P{i} {{k: 'pair'}}) "),
            "n.a".to_string(),
            "n.b".to_string(),
        ),
    };
    // Two rows, each with one of the values as `x`.
    let rows = if carrier.stored() {
        format!("MATCH (n:P{i}) WHERE n.k <> 'pair' WITH n.v AS x ")
    } else {
        format!("UNWIND [{a}, {b}] AS x ")
    };
    // A statement that calls an administrative procedure runs on the row
    // executor as a whole.
    let row_plan = "CALL uni.admin.compactionStatus() YIELD l1_runs ";
    let case = format!("{} ~ {}", p.a, p.b);
    let stored_null = carrier == Carrier::DeclaredFlushed && (p.a == "null" || p.b == "null");
    let mut put = |package: &'static str, route: &str, expect: Expect, answer: Answer| {
        sheet.cell(
            if stored_null {
                STORED_NULL
            } else {
                Owner(package, p.row)
            },
            &case,
            route,
            carrier.name(),
            &expect,
            &answer,
        );
    };

    // `=` and its uses: OC9 p. 25; IN is a disjunction of `=` (OC9 p. 23,
    // List5); a simple CASE compares with `=` (OC9 p. 36, Conditional2 [1]).
    let equal = Expect::truth(p.equal);
    let ordered = Expect::truth(match p.order {
        Equal => T,
        Apart | Unordered => F,
        Null | Open => None,
    });
    let branch = Expect::Is(Value::String(
        if p.equal == T { "same" } else { "other" }.into(),
    ));
    let expressions = [
        ("=", format!("{a} = {b}"), equal.clone()),
        ("<>", format!("{a} <> {b}"), Expect::truth(negate(p.equal))),
        ("IN", format!("{a} IN [{b}]"), equal.clone()),
        ("list =", format!("[{a}] = [{b}]"), equal.clone()),
        ("map =", format!("{{m: {a}}} = {{m: {b}}}"), equal),
        ("<= and >=", format!("{a} <= {b} AND {a} >= {b}"), ordered),
        (
            "CASE",
            format!("CASE {a} WHEN {b} THEN 'same' ELSE 'other' END"),
            branch,
        ),
    ];
    for (name, expr, expect) in expressions {
        if name == "<= and >=" && p.order == Open {
            continue;
        }
        let got = ask(s, &format!("{from}RETURN {expr} AS v"), params).await;
        put("B2", &format!("RETURN {name}"), expect.clone(), got);
        // The row evaluator computes the value a write stores.
        let write = if carrier.stored() {
            format!("{from}SET n.r = {expr}")
        } else {
            format!("MATCH (n:One) SET n.r = {expr}")
        };
        let read = if carrier.stored() {
            format!("MATCH (n:P{i} {{k: 'pair'}}) RETURN n.r AS v")
        } else {
            "MATCH (n:One) RETURN n.r AS v".to_string()
        };
        let got = ask_after(s, &write, &read, params).await;
        let package = if name == "CASE" { "B4b" } else { "B2" };
        put(package, &format!("SET {name}"), expect.clone(), got);
        let rule = if carrier.stored() {
            format!("MATCH (n:P{i} {{k: 'pair'}})")
        } else {
            "MATCH (n:One)".to_string()
        };
        let program =
            format!("CREATE RULE one AS {rule} YIELD KEY n\nQUERY one RETURN {expr} AS v");
        let got = locy_ask(s, &program, params).await;
        let package = if name == "CASE" { "B4b" } else { "B3" };
        put(package, &format!("Locy {name}"), expect, got);
    }
    let where_true = Expect::count(i64::from(p.equal == T));
    let clause = if from.is_empty() {
        "MATCH (n:One) "
    } else {
        &from
    };
    let got = ask(
        s,
        &format!("{clause}WHERE {a} = {b} RETURN count(*) AS v"),
        params,
    )
    .await;
    put("B2", "WHERE =", where_true.clone(), got);

    // Equivalence: OC9 p. 31.
    let groups = Expect::count(if p.same { 1 } else { 2 });
    let nulls = i64::from(p.a == "null") + i64::from(p.b == "null");
    let not_null = Expect::count(match nulls {
        0 if p.same => 1,
        0 => 2,
        n => 2 - n,
    });
    for (engine, prefix) in [("", ""), ("row plan ", row_plan)] {
        for (name, tail, expect) in [
            ("DISTINCT", "WITH DISTINCT x RETURN count(*) AS v", &groups),
            (
                "GROUP BY",
                "WITH x, count(*) AS c RETURN count(*) AS v",
                &groups,
            ),
            (
                "count(DISTINCT)",
                "RETURN count(DISTINCT x) AS v",
                &not_null,
            ),
        ] {
            let got = ask(s, &format!("{prefix}{rows}{tail}"), params).await;
            put("B2", &format!("{engine}{name}"), expect.clone(), got);
        }
    }
    let peers = guarded(async {
        let ranks = column(
            s,
            &format!("{rows}RETURN rank() OVER (ORDER BY x) AS v"),
            params,
        )
        .await?;
        let first = ranks.iter().filter(|r| **r == Value::Int(1)).count();
        Ok(Value::Int(3 - first as i64))
    })
    .await;
    put("B2", "window peers", groups.clone(), peers);
    let union = guarded(async {
        let cypher = if carrier.stored() {
            format!(
                "MATCH (n:P{i} {{k: 'a'}}) RETURN n.v AS x UNION MATCH (n:P{i} {{k: 'b'}}) RETURN n.v AS x"
            )
        } else {
            format!("RETURN {a} AS x UNION RETURN {b} AS x")
        };
        Ok(Value::Int(column(s, &cypher, params).await?.len() as i64))
    })
    .await;
    put("B2", "UNION", groups.clone(), union);

    if !carrier.stored() {
        return;
    }
    let got = ask(
        s,
        &format!(
            "MATCH (l:P{i} {{k: 'a'}}), (r:P{i} {{k: 'b'}}) WHERE l.v = r.v RETURN count(*) AS v"
        ),
        params,
    )
    .await;
    put("B2", "join on =", where_true, got);
    // MERGE matches with `=` (Merge1); a null in a pattern is refused.
    if nulls == 0 {
        let got = ask_after(
            s,
            &format!("MERGE (n:P{i} {{v: $b}})"),
            &format!("MATCH (n:P{i}) RETURN count(*) AS v"),
            &given,
        )
        .await;
        // Three nodes are stored, one of them with `b`, which matches unless it
        // differs from itself.
        let b_matches = p.b != "0.0 / 0.0" && !p.b.contains("null") && p.b != "[0.0 / 0.0]";
        put(
            "B2",
            "MERGE",
            Expect::count(if b_matches { 3 } else { 4 }),
            got,
        );
        let got = ask_after(
            s,
            &format!("MERGE (n:P{i} {{k: 'a', v: $b}})"),
            &format!("MATCH (n:P{i} {{k: 'a'}}) RETURN count(*) AS v"),
            &given,
        )
        .await;
        put(
            "B2",
            "MERGE on the other",
            Expect::count(if p.equal == T { 1 } else { 2 }),
            got,
        );
    }
    // Locy: a fact is one row of a relation, so equivalent keys are one fact.
    let facts = format!("CREATE RULE f AS MATCH (n:P{i}) WHERE n.k <> 'pair' ");
    let got = locy_count(
        s,
        &format!("{facts}YIELD KEY n.v AS x\nQUERY f RETURN x"),
        params,
    )
    .await;
    put("B3", "Locy KEY", groups.clone(), got);
    let got = locy_count(
        s,
        &format!("{facts}FOLD c = COUNT(*) YIELD KEY n.v AS x, c\nQUERY f RETURN x, c"),
        params,
    )
    .await;
    put("B3", "Locy FOLD", groups.clone(), got);
    let got = locy_count(
        s,
        &format!("{facts}YIELD KEY n, n.v AS x\nQUERY f RETURN DISTINCT x"),
        params,
    )
    .await;
    put("B3", "Locy QUERY DISTINCT", groups, got);
    // `b` is not known when only an equal `a` is; a value that equals nothing
    // has no agreed answer under negation.
    if p.equal != None && (p.equal == T) == p.same {
        let program = format!(
            "CREATE RULE vals AS MATCH (n:P{i} {{k: 'b'}}) YIELD KEY n, n.v AS x\n\
             CREATE RULE known AS MATCH (o:One), (n:P{i} {{k: 'a'}}) YIELD KEY o, KEY n.v AS x\n\
             CREATE RULE free AS MATCH (o:One), (n:P{i} {{k: 'b'}}) \
             WHERE n IS vals TO x, o IS NOT known TO x YIELD KEY n\n\
             QUERY free RETURN n"
        );
        let got = locy_count(s, &program, params).await;
        put(
            "B3",
            "Locy IS NOT",
            Expect::count(i64::from(p.equal != T)),
            got,
        );
    }
}

async fn run(carrier: Carrier) -> Result<Sheet> {
    let calc = Uni::in_memory().build().await?;
    let mut values = Vec::new();
    for p in PAIRS {
        values.push((eval(&calc, p.a).await?, eval(&calc, p.b).await?));
    }
    let db = store(carrier, &values).await?;
    let mut sheet = Sheet::new("equality");
    for (i, p) in PAIRS.iter().enumerate() {
        let (a, b) = &values[i];
        if carrier == Carrier::Schemaless && (needs_declaration(a) || needs_declaration(b)) {
            continue;
        }
        check(&mut sheet, &db, i, p, carrier, &values[i]).await;
    }
    Ok(sheet)
}

/// Five carriers side by side, each with a database of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 5)]
async fn every_engine_agrees_on_which_values_are_the_same() -> Result<()> {
    let mut runs = tokio::task::JoinSet::new();
    for carrier in [
        Carrier::Literal,
        Carrier::Parameter,
        Carrier::DeclaredFlushed,
        Carrier::DeclaredUnflushed,
        Carrier::Schemaless,
    ] {
        runs.spawn(run(carrier));
    }
    let mut all = Sheet::new("equality");
    while let Some(sheet) = runs.join_next().await {
        let sheet = sheet??;
        all.seen.extend(sheet.seen);
        all.failed.extend(sheet.failed);
    }
    all.finish()
}
