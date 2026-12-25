// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! A window function reads any expression and stands in any expression, or is
//! refused before anything runs.
//!
//! openCypher has no `OVER`, so the oracle is openCypher without one: over a
//! partition of one row `max(e)` is `e`, the rows that `count(*)` counts in a
//! partition by `e` are those with an equivalent `e`, `row_number()` ordered
//! by `e` follows `ORDER BY e`, and an expression around a window whose value
//! is 3 is that expression around the literal `3`.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Session, Uni, Value};

use super::*;

/// One expression of each kind, over a node `n`.
const OPERANDS: &[&str] = &[
    "n.i",
    "n.s",
    "-n.i",
    "n.i * 2 + $two",
    "[n.g, n.i][0]",
    "{a: n.g}.a",
    "n.l[0]",
    "size(n.l[1..])",
    "CASE WHEN n.i > 1 THEN 'big' ELSE n.s END",
    "CASE n.g WHEN 1 THEN 'odd' END",
    "n.i > 1 AND n.g = 1",
    "NOT n.i IN [1, 2]",
    "n.gone IS NULL",
    "n.gone IS NOT NULL",
    "coalesce(n.gone, n.i)",
    "coalesce(n.s, null)",
    "toString(date({year: 2000 + n.i}))",
    "size([x IN n.l WHERE x > n.i | x * 2])",
    "any(x IN n.l WHERE x = n.i)",
    "reduce(t = n.i, x IN n.l | t + x)",
    "size([(n)-[:R]->(m) | m.i])",
    "COUNT { MATCH (n)-[:R]->(m) }",
    "EXISTS { MATCH (n)-[:R]->(:W {i: 1}) }",
    "size(COLLECT { MATCH (n)-[:R]->(m) RETURN m.i })",
    "size(keys(n {.i, .gone}))",
    "CASE WHEN n:Odd THEN 1 ELSE 0 END",
    "labels(n)[0]",
    "properties(n).i",
];

/// Three nodes: `i` is 1, 2 and 3, `g` is `i % 2`.
async fn stored(declared: bool, flushed: bool) -> Result<Uni> {
    let db = Uni::temporary().build().await?;
    if declared {
        db.schema()
            .label("W")
            .property_nullable("i", DataType::Int64)
            .property_nullable("g", DataType::Int64)
            .property_nullable("s", DataType::String)
            .property_nullable("l", DataType::List(Box::new(DataType::Int64)))
            .property_nullable("gone", DataType::Int64)
            .label("Odd")
            .edge_type("R", &["W"], &["W"])
            .apply()
            .await?;
    }
    commit(
        &db,
        "CREATE (a:W:Odd {i: 1, g: 1, s: 'x', l: [1, 2, 3]}), (b:W {i: 2, g: 0, s: 'y', l: [2]}), \
                (c:W:Odd {i: 3, g: 1, s: 'x', l: [5, 3]}), \
                (a)-[:R]->(b), (a)-[:R]->(c), (b)-[:R]->(a)",
        &Params::new(),
    )
    .await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

fn parameters() -> Params {
    Params::from([("two".to_owned(), Value::Int(2))])
}

async fn values(session: &Session, query: &str) -> Result<Vec<Value>> {
    column(session, query, &parameters())
        .await
        .map_err(|e| anyhow::anyhow!("{query}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_reads_every_kind_of_expression() -> Result<()> {
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (false, true), (true, false), (true, true)] {
        let db = stored(declared, flushed).await?;
        let session = db.session();
        for e in OPERANDS {
            let plain = format!("MATCH (n:W) RETURN {e} AS v ORDER BY n.i");
            let answers = values(&session, &plain).await?;
            let counts: Vec<Value> = answers
                .iter()
                .map(|a| Value::Int(answers.iter().filter(|b| *b == a).count() as i64))
                .collect();
            let ordered = values(
                &session,
                &format!("MATCH (n:W) RETURN n.i AS v ORDER BY {e}, n.i"),
            )
            .await?;
            for (window, want, sort) in [
                (format!("max({e}) OVER (PARTITION BY n.i)"), &answers, "i"),
                (
                    format!("first_value({e}) OVER (PARTITION BY n.i ORDER BY n.i)"),
                    &answers,
                    "i",
                ),
                (format!("count(*) OVER (PARTITION BY {e})"), &counts, "i"),
                (
                    format!("row_number() OVER (ORDER BY {e}, n.i)"),
                    &ordered,
                    "v",
                ),
            ] {
                // Ranked rows are compared by the `i` of each rank.
                let shown = if sort == "v" { "i" } else { "v" };
                for query in [
                    format!(
                        "MATCH (n:W) WITH {window} AS v, n.i AS i RETURN {shown} ORDER BY {sort}"
                    ),
                    format!(
                        "CALL {{ MATCH (n:W) RETURN {window} AS v, n.i AS i }} \
                         RETURN {shown} ORDER BY {sort}"
                    ),
                ] {
                    match values(&session, &query).await {
                        Ok(got) if got == *want => {}
                        got => wrong.push(format!("{query}: {got:?}, not {want:?}")),
                    }
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_stands_in_every_kind_of_expression() -> Result<()> {
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (true, true)] {
        let db = stored(declared, flushed).await?;
        let session = db.session();
        for around in [
            "<w>",
            "-<w>",
            "<w> + n.i",
            "NOT (<w> > n.i)",
            "[<w>, n.i][1]",
            "{a: <w>}.a + n.i",
            "CASE WHEN <w> = n.i THEN 'last' ELSE n.s END",
            "CASE n.i WHEN <w> THEN <w> END",
            "<w> IS NULL",
            "<w> IS NOT NULL",
            "n.i IN [<w>, 1]",
            "<w> IN n.l",
            "n.l[<w> - 3]",
            "size(n.l[..<w> - n.i])",
            "coalesce(null, <w>)",
            "toString(<w>)",
            "size([x IN range(n.i, <w>) WHERE x > n.g])",
            "any(x IN range(1, <w>) WHERE x = n.i + 1)",
            "reduce(t = <w>, x IN n.l | t + x)",
            "[n {.i, w: <w>}][0].w",
            "<w> * size([(n)-[:R]->(m) | m.i])",
            "<w> + COUNT { MATCH (n)-[:R]->(m) }",
        ] {
            for clauses in [
                "RETURN <e> AS v ORDER BY n.i",
                "WITH <e> AS v, n RETURN v ORDER BY n.i",
                "WITH n, <e> AS v WHERE v IS NOT NULL RETURN v ORDER BY n.i",
                "RETURN n.i AS v ORDER BY <e>, n.i DESC",
                "WITH n.i AS v, n ORDER BY <e>, n.i DESC LIMIT 2 RETURN v ORDER BY v",
                "RETURN DISTINCT <e> AS v ORDER BY <e>",
                "WITH DISTINCT <e> AS v ORDER BY v LIMIT 2 RETURN v ORDER BY v",
            ] {
                let of = |w: &str| {
                    let clauses = clauses.replace("<e>", &around.replace("<w>", w));
                    format!("MATCH (n:W) {clauses}")
                };
                let want = values(&session, &of("3")).await?;
                let query = of("max(n.i) OVER ()");
                match values(&session, &query).await {
                    Ok(got) if got == want => {}
                    got => wrong.push(format!("{query}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The integer a window or an aggregate counts, ranks or picks is an integer
/// like any other, below zero too, in whatever reads it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_integer_a_window_or_an_aggregate_hands_out_is_signed() -> Result<()> {
    // Each function, and what it answers for each of the three nodes.
    let functions = [
        ("row_number() OVER (ORDER BY n.i)", "n.i"),
        ("rank() OVER (ORDER BY n.i)", "n.i"),
        ("dense_rank() OVER (ORDER BY n.i)", "n.i"),
        ("ntile(3) OVER (ORDER BY n.i)", "n.i"),
        ("lag(n.i + 1, 1, 1) OVER (ORDER BY n.i)", "n.i"),
        ("lead(n.i - 1, 1, 3) OVER (ORDER BY n.i)", "n.i"),
        ("first_value(n.i) OVER (PARTITION BY n.i)", "n.i"),
        ("last_value(n.i) OVER (PARTITION BY n.i)", "n.i"),
        ("nth_value(n.i, 1) OVER (PARTITION BY n.i)", "n.i"),
        ("count(*) OVER (ORDER BY n.i)", "n.i"),
        ("count(n) OVER (ORDER BY n.i)", "n.i"),
        ("count(DISTINCT n.i) OVER (PARTITION BY n.i)", "1"),
        ("sum(n.i) OVER (PARTITION BY n.i)", "n.i"),
        ("min(n.i) OVER (PARTITION BY n.i)", "n.i"),
        ("max(n.i) OVER (ORDER BY n.i)", "n.i"),
        ("max(id(n)) OVER (PARTITION BY n.i)", "id(n)"),
        ("count(*)", "1"),
        ("count(n)", "1"),
        ("count(DISTINCT n.s)", "1"),
        ("sum(n.i)", "n.i"),
        ("min(n.i)", "n.i"),
        ("max(n.i)", "n.i"),
        ("percentileDisc(n.i, 0.5)", "n.i"),
        ("size(collect(n.i))", "1"),
    ];
    let around = [
        "<f>",
        "-<f>",
        "<f> * -1",
        "-1 * <f>",
        "<f> + -5",
        "<f> - 5",
        "<f> / -1",
        "<f> % 2",
        "abs(<f> * -1)",
        "<f> = -1",
        "-1 = <f>",
        "<f> <> -1",
        "<f> > -1",
        "-1 >= <f>",
        "<f> < 1.5",
        "CASE WHEN n.i > 1 THEN <f> ELSE -1 END",
        "CASE WHEN n.i > 1 THEN -1 ELSE <f> END",
        "CASE <f> WHEN -1 THEN 0 ELSE <f> END",
        "<f> IN [-1, 1]",
        "-1 IN [<f>, 1]",
        "[<f>, -1]",
        "coalesce(<f>, -1)",
    ]
    .join(", ");
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (true, true)] {
        let db = stored(declared, flushed).await?;
        let session = db.session();
        for (function, answer) in functions {
            for clauses in [
                "RETURN [<e>] AS v ORDER BY n.i",
                "RETURN [<e>] AS v, n.i AS i ORDER BY i",
                "WITH n.i AS i, <f> AS x WITH {i: i} AS n, x RETURN [<x>] AS v ORDER BY n.i",
                "RETURN n.i AS v, <f> AS x ORDER BY <e>, n.i DESC",
                "RETURN DISTINCT n.i AS v, <f> AS x ORDER BY x * -1, v",
            ] {
                // Without `n.i` beside it an aggregate has but one group.
                if !function.contains("OVER") && clauses.ends_with("AS v ORDER BY n.i") {
                    continue;
                }
                let of = |f: &str| {
                    let clauses = clauses
                        .replace("<e>", &around)
                        .replace("<x>", &around.replace("<f>", "x"))
                        .replace("<f>", f);
                    format!("MATCH (n:W) {clauses}")
                };
                let want = values(&session, &of(answer)).await?;
                let query = of(function);
                match values(&session, &query).await {
                    Ok(got) if got == want => {}
                    got => wrong.push(format!("{query}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The default of `lag` and `lead` is returned as written, whatever the type of
/// the values beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_default_of_lag_and_lead_keeps_its_type() -> Result<()> {
    let params = Params::from([
        ("int".to_owned(), Value::Int(-2)),
        ("float".to_owned(), Value::Float(2.5)),
        ("text".to_owned(), Value::String("none".to_owned())),
        ("none".to_owned(), Value::Null),
        (
            "list".to_owned(),
            Value::List(vec![Value::Int(1), Value::String("a".to_owned())]),
        ),
    ]);
    let defaults = [
        "0",
        "-1",
        "0.5",
        "2.0",
        "true",
        "'none'",
        "null",
        "1 + 1",
        "[1, 'a']",
        "{a: 1}",
        "date('2020-01-01')",
        "datetime('2020-01-01T00:00:00Z')",
        "duration('P1D')",
        "$int",
        "$float",
        "$text",
        "$none",
        "$list",
    ];
    let mut wrong = Vec::new();
    for (declared, flushed) in [(false, false), (true, true)] {
        let db = stored(declared, flushed).await?;
        let session = db.session();
        let ask = async |query: &str| {
            column(&session, query, &params)
                .await
                .map_err(|e| anyhow::anyhow!("{query}: {e}"))
        };
        for operand in [
            "n.i",
            "n.i * 1.5",
            "n.s",
            "n.i > 1",
            "n.l",
            "n.gone",
            "null",
            "date({year: 2000 + n.i})",
            "datetime({year: 2000 + n.i})",
            "duration({days: n.i})",
        ] {
            let rows = ask(&format!("MATCH (n:W) RETURN {operand} AS v ORDER BY n.i")).await?;
            for default in defaults {
                let written = ask(&format!("RETURN {default} AS v")).await?;
                let lag = [&written[..], &rows[..2]].concat();
                let lead = [&rows[1..], &written[..]].concat();
                for (function, want) in [("lag", lag), ("lead", lead)] {
                    for before in ["", "CALL uni.admin.compactionStatus() YIELD l1_runs "] {
                        let query = format!(
                            "{before}MATCH (n:W) RETURN {function}({operand}, 1, {default}) \
                             OVER (ORDER BY n.i) AS v ORDER BY n.i"
                        );
                        // By their texts, in which 1 is not 1.0.
                        let want = format!("{want:?}");
                        match ask(&query).await {
                            Ok(got) if format!("{got:?}") == want => {}
                            got => wrong.push(format!("{query}: {got:?}, not {want}")),
                        }
                    }
                }
            }
        }
        let query = "MATCH (n:W) RETURN lag(n.i, 1, 0.5) OVER (ORDER BY n.i) + 1 AS v ORDER BY n.i";
        let want = [Value::Float(1.5), Value::Int(2), Value::Int(3)];
        assert_eq!(ask(query).await?, want, "{query}");
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// What a `DISTINCT` projects can be sorted on as it is written, whole or as a
/// part, whether it is computed for a row, a group or a window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_after_distinct_repeats_any_projected_expression() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let mut wrong = Vec::new();
    for expr in [
        "n.i * 2",
        "size([x IN n.l WHERE x > n.i]) + n.i * 10",
        "reduce(t = n.i, x IN [1, 2] | t + x)",
        "CASE WHEN n.i > 2 THEN 9 ELSE n.i END",
        "sum(n.i)",
        "sum(n.i) + count(*)",
        "size([x IN collect(n.i) WHERE x > 0]) + sum(n.i)",
        "rank() OVER (ORDER BY n.i)",
        "row_number() OVER (ORDER BY n.i) * 3",
        "max(n.i) OVER (PARTITION BY n.i)",
        "n.i + max(n.i) OVER ()",
        "sum(count(*)) OVER (ORDER BY n.i)",
    ] {
        for (order, whole, want) in [
            ("<e>", true, [1, 2, 3]),
            ("<e> DESC", true, [3, 2, 1]),
            ("v DESC", true, [3, 2, 1]),
            ("-(<e>)", false, [3, 2, 1]),
            ("(<e>) * -1 + 0 * v", false, [3, 2, 1]),
        ] {
            let order = order.replace("<e>", expr);
            let mut queries = vec![
                format!(
                    "MATCH (n:W) WITH DISTINCT n.i AS i, {expr} AS v ORDER BY {order} RETURN i"
                ),
                format!("MATCH (n:W) RETURN n.i AS i, {expr} AS v ORDER BY {order}"),
                format!("MATCH (n:W) WITH n.i AS i, {expr} AS v ORDER BY {order} RETURN i"),
            ];
            // `RETURN DISTINCT` leaves `n` out of scope, so only a whole
            // projected expression can name it.
            if whole {
                queries.push(format!(
                    "MATCH (n:W) RETURN DISTINCT n.i AS i, {expr} AS v ORDER BY {order}"
                ));
            }
            for query in queries {
                match values(&session, &query).await {
                    Ok(got) if got == want.map(Value::Int) => {}
                    got => wrong.push(format!("{query}: {got:?}, not {want:?}")),
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A window beside an aggregate runs over the groups; `g` is 0 for one node
/// and 1 for two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_over_groups_stands_in_an_expression() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    for (expr, want) in [
        ("sum(count(*)) OVER () + 1", [4, 4]),
        ("count(*) * 10 + sum(count(*)) OVER ()", [13, 23]),
        ("n.g + sum(count(*)) OVER ()", [3, 4]),
        (
            "max(size([x IN collect(n.i) WHERE x > n.g | x])) OVER ()",
            [1, 1],
        ),
        ("rank() OVER (ORDER BY -n.g)", [2, 1]),
        (
            "CASE WHEN rank() OVER (ORDER BY count(*) DESC) = 1 THEN 7 ELSE n.g END",
            [0, 7],
        ),
        // The grouping key inside each scope of a window's parts.
        (
            "max(reduce(t = n.g, x IN collect(n.i) | t + x)) OVER (PARTITION BY n.g)",
            [2, 5],
        ),
        (
            "count(*) OVER (PARTITION BY any(x IN collect(n.i) WHERE x = n.g))",
            [1, 1],
        ),
        (
            "count(*) OVER (PARTITION BY [x IN [1, 2] | x + n.g])",
            [1, 1],
        ),
        (
            "rank() OVER (ORDER BY size([x IN collect(n.i) WHERE x > n.g]) DESC, n.g DESC)",
            [2, 1],
        ),
        (
            "rank() OVER (ORDER BY CASE WHEN none(x IN collect(n.i) WHERE x = n.g) \
             THEN n.g + 2 ELSE n.g END)",
            [2, 1],
        ),
        // The name of the key bound anew is not the key.
        (
            "max(size([n IN collect({g: n.i}) WHERE n.g > 1])) OVER (PARTITION BY n.g)",
            [1, 1],
        ),
    ] {
        for query in [
            format!("MATCH (n:W) RETURN {expr} AS v, n.g AS g, count(*) AS c ORDER BY g"),
            format!("MATCH (n:W) WITH {expr} AS v, n.g AS g, count(*) AS c RETURN v ORDER BY g"),
            format!(
                "MATCH (n:W) RETURN {expr} AS v, n.g, count(*) ORDER BY rank() OVER (ORDER BY n.g)"
            ),
        ] {
            assert_eq!(
                values(&session, &query).await?,
                want.map(Value::Int),
                "{query}"
            );
        }
    }
    Ok(())
}

/// An expression with an aggregate and no window reads the groups' columns too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expression_over_groups_reads_the_keys_in_every_scope() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let maps = "UNWIND [{i: 1, g: 1}, {i: 2, g: 0}, {i: 3, g: 1}] AS n";
    let row_plan = format!("CALL uni.admin.compactionStatus() YIELD l1_runs {maps}");
    for (expr, want) in [
        ("size([x IN collect(n.i) WHERE x > n.g | x])", [1, 1]),
        ("reduce(t = n.g, x IN collect(n.i) | t + x)", [2, 5]),
        ("size([x IN [0, 1] WHERE x = n.g]) + count(*)", [2, 3]),
        (
            "CASE WHEN any(x IN collect(n.i) WHERE x = n.g) THEN n.g ELSE -1 END",
            [-1, 1],
        ),
        (
            "CASE n.g WHEN 0 THEN count(*) ELSE n.g + count(*) END",
            [1, 3],
        ),
        ("size([n IN collect({g: n.i}) WHERE n.g > 1])", [1, 1]),
        // The keys' columns are not the loop variable's, whatever binds it.
        (
            "CASE WHEN any(n IN collect({g: n.i}) WHERE n.g > 2) THEN 1 ELSE 0 END",
            [0, 1],
        ),
        ("reduce(t = 0, n IN collect({g: n.i}) | t + n.g)", [2, 4]),
        (
            "(reduce(n = {g: 10}, x IN collect(n.i) | {g: n.g + x})).g",
            [12, 14],
        ),
        (
            "size([n IN collect({g: n.i}) WHERE any(x IN [n.g] WHERE x = 2)])",
            [1, 0],
        ),
        ("size([n IN [{g: n.g}] WHERE n.g = 1]) + count(*)", [1, 3]),
        // A property of a computed value.
        (
            "[n IN collect({g: n.i}) WHERE n.g > 1 | {g: n.g * 2}][0].g",
            [4, 6],
        ),
        ("head(collect({g: 7})).g + n.g", [7, 8]),
    ] {
        for rows in ["MATCH (n:W)", maps, &row_plan] {
            for clause in [
                format!("RETURN {expr} AS v, n.g AS g, count(*) AS c ORDER BY g"),
                format!("RETURN {expr} AS v, n.g ORDER BY n.g"),
                format!("RETURN {expr} AS v, n.g AS g ORDER BY {expr} * 0, n.g * 2"),
                format!("WITH {expr} AS v, n.g AS g RETURN v ORDER BY g"),
            ] {
                let query = format!("{rows} {clause}");
                assert_eq!(
                    values(&session, &query).await?,
                    want.map(Value::Int),
                    "{query}"
                );
            }
        }
    }
    // What the value reads must still be a key.
    let query = "MATCH (n:W) RETURN head([{g: n.i}]).g + count(*) AS v, n.g AS g";
    let got = column(&session, query, &Params::new()).await;
    assert!(
        matches!(&got, Err(e) if e.contains("AmbiguousAggregationExpression")),
        "{query}: {got:?}"
    );
    Ok(())
}

/// An expression with an aggregate reads, in the bodies it holds too, only
/// grouping keys and the names bound inside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_body_beside_an_aggregate_reads_only_keys() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let nodes = "MATCH (n:W)";
    let maps = "UNWIND [{i: 1, g: 1}, {i: 2, g: 0}, {i: 3, g: 1}] AS n";
    let admin = "CALL uni.admin.compactionStatus() YIELD l1_runs";
    let (admin_nodes, admin_maps) = (format!("{admin} {nodes}"), format!("{admin} {maps}"));
    let sources = [nodes, maps, &admin_nodes, &admin_maps];
    let mut wrong = Vec::new();
    for expr in [
        "size([x IN collect(n.i) WHERE x > n.i])",
        "[x IN collect(n.i) | x + n.i]",
        "any(x IN collect(n.i) WHERE x = n.i)",
        "reduce(t = 0, x IN collect(n.i) | t + x + n.i)",
        "[x IN collect(n.i) | [y IN [x] | y + n.i]]",
        "size(collect(n.i)) + size([x IN [1, 2] WHERE x > n.i])",
        "[x IN collect(n.i) | n{.i}]",
        "[x IN collect(n.i) WHERE COUNT { MATCH (m:W) WHERE m.i = n.i } > 0]",
        "count(*) + size([(a:W)-->(b:W) WHERE a.i = n.i | b.i])",
        "count(*) + size([(a:W {i: n.i})-->(b:W) | b.i])",
        // The outer `n` in the list, the loop's own in the body.
        "[n IN collect({g: n.i}) | [x IN [n.g] | x + l1]]",
    ] {
        for clause in [
            format!("WITH n, n.i AS l1 RETURN {expr} AS v, n.g AS g"),
            format!("WITH n, n.i AS l1 WITH {expr} AS v, n.g AS g RETURN v"),
            format!(
                "WITH n, n.i AS l1 \
                 RETURN n.g AS g, collect(n.i) AS l, collect({{g: n.i}}) AS m, count(*) AS c \
                 ORDER BY {expr}"
            ),
            format!(
                "WITH n, n.i AS l1 \
                 WITH n.g AS g, collect(n.i) AS l, collect({{g: n.i}}) AS m, count(*) AS c \
                 ORDER BY {expr} RETURN g"
            ),
            format!("WITH n, n.i AS l1 RETURN count({expr}) OVER () AS v, n.g AS g"),
            format!(
                "WITH n, n.i AS l1 \
                 RETURN n.g AS g, count(*) AS c ORDER BY rank() OVER (ORDER BY {expr})"
            ),
        ] {
            for rows in sources {
                let query = format!("{rows} {clause}");
                let got = column(&session, &query, &Params::new()).await;
                if !matches!(&got, Err(e) if e.contains("AmbiguousAggregationExpression")) {
                    wrong.push(format!("{query}: {got:?}, want a refusal"));
                }
            }
        }
    }
    // Which node a pattern starts from is no more known than its property.
    let query = "MATCH (n:W) RETURN count(*) + size([(n)-->(b) | b.i]) AS v, n.g AS g";
    let got = column(&session, query, &Params::new()).await;
    if !matches!(&got, Err(e) if e.contains("AmbiguousAggregationExpression")) {
        wrong.push(format!("{query}: {got:?}, want a refusal"));
    }

    let mut check = async |query: String, want: &[i64]| {
        let want: Vec<Value> = want.iter().copied().map(Value::Int).collect();
        match values(&session, &query).await {
            Ok(got) if got == want => {}
            got => wrong.push(format!("{query}: {got:?}, want {want:?}")),
        }
    };
    let legal: [(&str, &[i64]); 7] = [
        // Without an aggregate the expression is a grouping key itself.
        (
            "RETURN size([x IN [1, 2] WHERE x > n.i]) AS v, count(*) AS c ORDER BY v",
            &[0, 1],
        ),
        // And its column can be read beside one.
        (
            "RETURN size([x IN [1, 2] WHERE x > n.i]) * 10 + count(*) AS c, \
             size([x IN [1, 2] WHERE x > n.i]) AS v ORDER BY v",
            &[2, 11],
        ),
        // The variable is a key, so its properties are known.
        (
            "RETURN size([x IN collect(n.i) WHERE x = n.i]) AS v, n",
            &[1, 1, 1],
        ),
        // An alias, and the key it names, in a body of `ORDER BY`.
        (
            "RETURN n.g AS g, collect(n.i) AS l \
             ORDER BY size([x IN collect(n.i) WHERE x > g - 1]) DESC, g",
            &[1, 0],
        ),
        (
            "RETURN n.g AS g, collect(n.i) AS l \
             ORDER BY size([x IN collect(n.i) WHERE x > n.g - 1]) DESC, g",
            &[1, 0],
        ),
        (
            "WITH n.g AS g, collect(n.i) AS l \
             ORDER BY size([x IN collect(n.i) WHERE x > g - 1]) DESC, g RETURN g",
            &[1, 0],
        ),
        (
            "WITH n.g AS g, collect(n.i) AS l, count(*) AS c \
             ORDER BY size([x IN l WHERE x > n.g - 1]) + count(*) * 0 DESC, g RETURN g",
            &[1, 0],
        ),
    ];
    for (clause, want) in legal {
        for rows in sources {
            check(format!("{rows} {clause}"), want).await;
        }
    }
    check(
        "MATCH (n:W) RETURN count(*) + size([(a:W)-->(b:W) | b.i]) AS v, n.g AS g ORDER BY g"
            .to_owned(),
        &[4, 5],
    )
    .await;
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// An `ORDER BY` after an aggregation sorts the groups, which have aliases,
/// grouping keys and aggregates only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn order_by_after_an_aggregation_reads_only_the_groups() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let nodes = "MATCH (n:W)";
    let maps = "UNWIND [{i: 1, g: 1}, {i: 2, g: 0}, {i: 3, g: 1}] AS n";
    let admin = "CALL uni.admin.compactionStatus() YIELD l1_runs";
    let (admin_nodes, admin_maps) = (format!("{admin} {nodes}"), format!("{admin} {maps}"));
    let sources = [nodes, maps, &admin_nodes, &admin_maps];
    let tails = ["", " SKIP 0", " LIMIT 5", " SKIP 0 LIMIT 5"];
    let mut wrong = Vec::new();

    let mut refused = vec![
        "RETURN n.g + 1 AS k, count(*) AS c ORDER BY n.g".to_owned(),
        "WITH n.g + 1 AS k, count(*) AS c ORDER BY n.g RETURN k".to_owned(),
        "RETURN count(*) AS c ORDER BY n.g".to_owned(),
        "WITH n.g AS g, count(*) AS c ORDER BY rank() OVER (ORDER BY count(*)) + n.i RETURN g"
            .to_owned(),
    ];
    for item in [
        "n.i",
        "n",
        "g, n.i DESC",
        "n.g + n.i",
        "abs(n.i)",
        "CASE WHEN n.i = 1 THEN 1 ELSE 2 END",
        "size([x IN [1, 2] WHERE x > n.i])",
        "COUNT { MATCH (m:W) WHERE m.i = n.i }",
        "rank() OVER (ORDER BY n.g) + n.i",
    ] {
        for tail in tails {
            refused.push(format!(
                "RETURN n.g AS g, count(*) AS c ORDER BY {item}{tail}"
            ));
            refused.push(format!(
                "WITH n.g AS g, count(*) AS c ORDER BY {item}{tail} RETURN g"
            ));
        }
        // DISTINCT refuses a window on its own account.
        if !item.contains("OVER") {
            refused.push(format!(
                "RETURN DISTINCT n.g AS g, count(*) AS c ORDER BY {item}"
            ));
            refused.push(format!(
                "WITH DISTINCT n.g AS g, count(*) AS c ORDER BY {item} RETURN g"
            ));
        }
    }
    for clause in &refused {
        for rows in sources {
            let query = format!("{rows} {clause}");
            let got = column(&session, &query, &Params::new()).await;
            if !matches!(&got, Err(e) if e.contains("UndefinedVariable") && e.contains("'n'")) {
                wrong.push(format!("{query}: {got:?}, want a refusal"));
            }
        }
    }

    let mut legal: Vec<(String, Vec<i64>)> = Vec::new();
    for (item, want) in [
        ("n.g", [0, 1]),
        ("n.g + 1 DESC", [1, 0]),
        ("g * 2 DESC", [1, 0]),
        ("c DESC", [1, 0]),
        ("count(*) DESC, n.g", [1, 0]),
        ("abs(n.g - 1)", [1, 0]),
        ("CASE WHEN n.g = 0 THEN 2 ELSE 1 END", [1, 0]),
        ("size([x IN [0, 1] WHERE x <= n.g]) DESC", [1, 0]),
        ("$two, g DESC", [1, 0]),
        ("rank() OVER (ORDER BY n.g) * -1", [1, 0]),
    ] {
        for tail in tails {
            legal.push((
                format!("RETURN n.g AS g, count(*) AS c ORDER BY {item}{tail}"),
                want.to_vec(),
            ));
            legal.push((
                format!("WITH n.g AS g, count(*) AS c ORDER BY {item}{tail} RETURN g"),
                want.to_vec(),
            ));
        }
    }
    for (clause, want) in [
        // A computed key is read as the expression it is.
        (
            "RETURN n.g + 1 AS k, count(*) AS c ORDER BY (n.g + 1) * -1",
            vec![2, 1],
        ),
        (
            "WITH n.g + 1 AS k, count(*) AS c ORDER BY (n.g + 1) * -1 RETURN k",
            vec![2, 1],
        ),
        // A variable that is a key has its properties.
        (
            "WITH n, count(*) AS c ORDER BY n.i DESC RETURN n.i",
            vec![3, 2, 1],
        ),
        (
            "WITH n AS m, count(*) AS c ORDER BY n.i DESC RETURN m.i",
            vec![3, 2, 1],
        ),
        (
            "WITH n, count(*) AS c ORDER BY n.i + count(*) DESC RETURN n.i",
            vec![3, 2, 1],
        ),
        // Without an aggregation the rows are still there to sort by.
        ("RETURN n.g AS g ORDER BY n.i DESC", vec![1, 0, 1]),
        ("WITH n.g AS g ORDER BY n.i RETURN g", vec![1, 0, 1]),
    ] {
        legal.push((clause.to_owned(), want));
    }
    for (clause, want) in &legal {
        let want: Vec<Value> = want.iter().copied().map(Value::Int).collect();
        for rows in sources {
            let query = format!("{rows} {clause}");
            match values(&session, &query).await {
                Ok(got) if got == want => {}
                got => wrong.push(format!("{query}: {got:?}, want {want:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A computed key has a column too, which a body that rebinds a name in it must
/// not read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loop_variable_hides_a_computed_key() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let maps = "UNWIND [{i: 1, g: 1}, {i: 2, g: 0}, {i: 3, g: 1}] AS n";
    let row_plan = format!("CALL uni.admin.compactionStatus() YIELD l1_runs {maps}");
    for rows in ["MATCH (n:W)", maps, &row_plan] {
        for (expr, want) in [
            ("size([n IN collect({g: n.i}) WHERE n.g + 1 > 2])", [1, 1]),
            (
                "reduce(t = 0, n IN collect({g: n.i}) | t + (n.g + 1))",
                [3, 6],
            ),
            ("size([x IN collect(n.i) WHERE x > n.g + 1])", [1, 1]),
        ] {
            let query = format!("{rows} RETURN {expr} AS v, n.g + 1 AS k ORDER BY k");
            assert_eq!(
                values(&session, &query).await?,
                want.map(Value::Int),
                "{query}"
            );
        }
        // The `n` of the subquery is the loop variable, so no key need hold it.
        let query = format!(
            "{rows} RETURN size([n IN collect({{g: n.i}}) \
             WHERE COUNT {{ MATCH (m:W) WHERE m.i = n.g }} = 1]) AS v, n.g AS g ORDER BY g"
        );
        assert_eq!(
            values(&session, &query).await?,
            [1, 2].map(Value::Int),
            "{query}"
        );
    }
    Ok(())
}

/// The innermost binding of a name is the one read, also where the outer one
/// has columns or parameters of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loop_variable_hides_the_variable_of_its_name() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let admin = "CALL uni.admin.compactionStatus() YIELD l1_runs";
    let node = "MATCH (n:W {i: 1})";
    let map = "UNWIND [{i: 1, g: 1}] AS n";
    let mut wrong = Vec::new();
    for (expr, want) in [
        ("[n IN [{g: 5}] | n.g][0]", 5),
        ("[n IN [{g: 5}] | n['g']][0]", 5),
        ("size([n IN [{g: 5}] WHERE n.g = 5])", 1),
        (
            "CASE WHEN all(n IN [{g: 5}] WHERE n.g = 5) THEN 1 ELSE 0 END",
            1,
        ),
        ("reduce(n = 2, x IN [3] | n + x)", 5),
        ("(reduce(n = {g: 2}, x IN [3] | {g: n.g + x})).g", 5),
        ("reduce(t = 0, n IN [{g: 5}] | t + n.g)", 5),
        // A parameter of the name is another thing than the variable.
        ("[two IN [7] | two + $two][0]", 9),
        // A subquery in the body reads the loop variable.
        (
            "[n IN [{g: 2}] | COUNT { MATCH (m:W) WHERE m.i >= n.g }][0]",
            2,
        ),
        // A body in a subquery binds the name of a variable outside of it.
        (
            "COUNT { MATCH (m:W) WHERE any(n IN [{g: 2}, {g: 3}] WHERE n.g = m.i) }",
            2,
        ),
        (
            "COUNT { MATCH (m:W) WHERE any(n IN [2, 3] WHERE n = m.i) }",
            2,
        ),
        (
            "COUNT { MATCH (m:W) WHERE any(n IN [{g: 2}] \
             WHERE EXISTS { MATCH (k:W) WHERE k.i >= n.g AND k.i = m.i }) }",
            2,
        ),
    ] {
        for rows in [
            node.to_owned(),
            map.to_owned(),
            format!("{admin} {node}"),
            format!("{admin} {map}"),
        ] {
            // Naming `n.g` gives the rows a column of that name.
            let query = format!("{rows} WITH n, n.g AS g RETURN {expr} AS v, n.g, g");
            match values(&session, &query).await {
                Ok(got) if got == [Value::Int(want)] => {}
                got => wrong.push(format!("{query}: {got:?}, want {want}")),
            }
        }
    }
    // A pattern comprehension in the body, which the row executor refuses.
    for rows in [node, map] {
        let query = format!(
            "{rows} RETURN [n IN [{{g: 5}}] | \
             size([(a:W)-[:R]->(b:W) WHERE a.i < n.g | b.i])][0] AS v, n.g"
        );
        match values(&session, &query).await {
            Ok(got) if got == [Value::Int(3)] => {}
            got => wrong.push(format!("{query}: {got:?}, want 3")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A subquery beside an aggregate is evaluated for each group.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subquery_stands_beside_an_aggregate() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    for (clause, want) in [
        (
            "RETURN count(*) + COUNT { MATCH (m:W) WHERE m.g = 1 } AS v, n.g AS g ORDER BY g",
            vec![3, 4],
        ),
        (
            "RETURN count(*) + COUNT { MATCH (n)-[:R]->() } AS v, n.i AS i, n ORDER BY i",
            vec![3, 2, 1],
        ),
        (
            "RETURN count(*) + size(COLLECT { MATCH (n)-[:R]->(m) RETURN m.i }) AS v, \
             n.i AS i, n ORDER BY i",
            vec![3, 2, 1],
        ),
        (
            "RETURN CASE WHEN EXISTS { MATCH (n)-[:R]->() } THEN count(*) ELSE 7 END AS v, \
             n.i AS i, n ORDER BY i",
            vec![1, 1, 7],
        ),
    ] {
        let query = format!("MATCH (n:W) {clause}");
        let want: Vec<Value> = want.into_iter().map(Value::Int).collect();
        assert_eq!(values(&session, &query).await?, want, "{query}");
    }
    for expr in [
        "count(*) + COUNT { MATCH (n)-[:R]->() }",
        "count(*) + size(COLLECT { MATCH (m:W) WHERE m.i > n.g RETURN m.i })",
        "CASE WHEN EXISTS { MATCH (n)-[:R]->() } THEN count(*) END",
    ] {
        let query = format!("MATCH (n:W) RETURN {expr} AS v, n.g AS g");
        let got = column(&session, &query, &Params::new()).await;
        assert!(
            matches!(&got, Err(e) if e.contains("AmbiguousAggregationExpression")),
            "{query}: {got:?}"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_of_order_by_reads_the_aliases() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    for (query, want) in [
        (
            "MATCH (n:W) RETURN n.i AS a ORDER BY rank() OVER (ORDER BY a DESC)",
            [3, 2, 1],
        ),
        (
            "MATCH (n:W) WITH n.i AS a ORDER BY rank() OVER (ORDER BY -a) LIMIT 3 RETURN a",
            [3, 2, 1],
        ),
        (
            "MATCH (n:W) RETURN n.i AS a, n.l AS l \
             ORDER BY max(size([x IN l WHERE x > a])) OVER (PARTITION BY a), a DESC",
            [2, 3, 1],
        ),
        // An aggregate name with `OVER` is no aggregate.
        (
            "MATCH (n:W) RETURN n.i AS a ORDER BY sum(n.i) OVER (PARTITION BY n.g), a",
            [2, 1, 3],
        ),
    ] {
        assert_eq!(
            values(&session, query).await?,
            want.map(Value::Int),
            "{query}"
        );
    }
    Ok(())
}

/// Two windows that print alike are two windows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn windows_are_told_apart_by_what_they_compute() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    let query = "MATCH (n:W) \
                 WITH sum((n.i + 1) * 2) OVER () AS a, sum(n.i + 1 * 2) OVER () AS b, \
                      max(COUNT { MATCH (n)-[:R]->() }) OVER () AS c, \
                      max(COUNT { MATCH (n)-[:R]->(:W {i: 1}) }) OVER () AS d \
                 RETURN DISTINCT [a, b, c, d] AS v";
    assert_eq!(
        values(&session, query).await?,
        [Value::List([18, 12, 2, 1].map(Value::Int).to_vec())]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_that_cannot_be_computed_is_refused() -> Result<()> {
    let db = stored(false, false).await?;
    let session = db.session();
    for (clauses, error) in [
        (
            "WHERE max(n.i) OVER () > 1 RETURN n",
            "InvalidWindowFunction",
        ),
        (
            "WITH n WHERE rank() OVER () = 1 RETURN n",
            "InvalidWindowFunction",
        ),
        (
            "UNWIND [rank() OVER ()] AS r RETURN r",
            "InvalidWindowFunction",
        ),
        ("RETURN n LIMIT max(1) OVER ()", "InvalidWindowFunction"),
        ("RETURN sum(max(n.i) OVER ()) AS v", "InvalidWindowFunction"),
        (
            "RETURN max(rank() OVER ()) OVER () AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN max(1) OVER (ORDER BY rank() OVER ()) AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN [x IN n.l | max(x) OVER ()] AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN all(x IN n.l WHERE max(x) OVER () > 1) AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN reduce(a = 0, x IN n.l | max(a) OVER ()) AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN [(n)-[:R]->(m) | max(m.i) OVER ()] AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN COUNT { MATCH (m) WHERE rank() OVER () = 1 } AS v",
            "InvalidWindowFunction",
        ),
        (
            "RETURN rank() OVER () AS r ORDER BY max(r) OVER ()",
            "InvalidWindowFunction",
        ),
        (
            "RETURN DISTINCT n.i AS a ORDER BY max(a) OVER ()",
            "InvalidWindowFunction",
        ),
        (
            "RETURN lag(n.i, n.g) OVER (ORDER BY n.i) AS v",
            "NonConstantExpression",
        ),
        (
            "RETURN ntile(n.i) OVER (ORDER BY n.i) AS v",
            "NonConstantExpression",
        ),
        (
            "RETURN max(n.i) OVER () AS v, count(*) AS c",
            "AmbiguousAggregationExpression",
        ),
        (
            "RETURN n.i + sum(count(*)) OVER () AS v",
            "AmbiguousAggregationExpression",
        ),
        (
            "RETURN max(COUNT { MATCH (n)-->() }) OVER () AS v, count(*) AS c",
            "AmbiguousAggregationExpression",
        ),
        (
            "RETURN max(n.i) OVER (PARTITION BY gone) AS v",
            "UndefinedVariable",
        ),
        (
            "RETURN max(n.i) OVER (ORDER BY gone.i) AS v",
            "UndefinedVariable",
        ),
        (
            "RETURN rank() OVER (ORDER BY toUpper()) AS v",
            "InvalidNumberOfArguments",
        ),
        (
            "RETURN rank() OVER (ORDER BY md5('a')) AS v",
            "UnknownFunction",
        ),
    ] {
        // Refused although no node has the label.
        for label in ["W", "Nothing"] {
            let query = format!("MATCH (n:{label}) {clauses}");
            let got = column(&session, &query, &Params::new()).await;
            assert!(
                matches!(&got, Err(e) if e.contains(error)),
                "{query}: {got:?}"
            );
        }
    }
    for write in [
        "MATCH (n:W) SET n.r = rank() OVER ()",
        "MATCH (n:W) CREATE (:Made {r: rank() OVER ()})",
        "MATCH (n:W) MERGE (:Made {r: rank() OVER ()})",
        "MATCH (n:W) FOREACH (x IN [rank() OVER ()] | SET n.r = x)",
    ] {
        let got = ask_after(&session, write, "RETURN 1 AS v", &Params::new()).await;
        assert!(
            matches!(&got, Err(e) if e.contains("InvalidWindowFunction")),
            "{write}: {got:?}"
        );
    }
    Ok(())
}

/// A statement with an administrative procedure runs in the row executor,
/// where an aggregate with `OVER` panicked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_row_executor_computes_the_same_windows() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let session = db.session();
    let rows = "UNWIND [3, 1, 2, 2] AS i";
    for (at, (window, want)) in [
        ("sum(i) OVER ()", vec![8, 8, 8, 8]),
        ("sum(i) OVER (ORDER BY i)", vec![1, 5, 5, 8]),
        ("sum(i) OVER (PARTITION BY i % 2)", vec![4, 4, 4, 4]),
        ("count(DISTINCT i) OVER ()", vec![3, 3, 3, 3]),
        ("count(*) OVER (ORDER BY i DESC)", vec![1, 3, 3, 4]),
        ("max(-i) OVER () + 1", vec![0, 0, 0, 0]),
        (
            "min(size([x IN [i, 2] WHERE x = 2])) OVER (PARTITION BY i)",
            vec![1, 1, 2, 2],
        ),
        ("rank() OVER (ORDER BY i)", vec![1, 2, 2, 4]),
    ]
    .into_iter()
    .enumerate()
    {
        let want: Vec<Value> = want.into_iter().map(Value::Int).collect();
        let read = format!("{rows} RETURN {window} AS v");
        let admin = format!(
            "CALL uni.schema.createLabel('L{at}', {{}}) YIELD success {rows} RETURN {window} AS v"
        );
        let mut got = values(&session, &read).await?;
        got.sort_by_key(|v| v.as_i64());
        assert_eq!(got, want, "{read}");
        let tx = session.tx().await?;
        let mut got: Vec<Value> = tx
            .query(&admin)
            .await?
            .rows()
            .iter()
            .map(|row| row.values()[0].clone())
            .collect();
        got.sort_by_key(|v| v.as_i64());
        assert_eq!(got, want, "{admin}");
        tx.rollback();
    }
    Ok(())
}
