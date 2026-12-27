// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every route evaluates an expression with the same functions and the same
//! rules: the clock, the calls that are refused before anything runs, and the
//! expressions a rule, a window, a procedure and a declared function may use.

// Rust guideline compliant

use anyhow::Result;
use uni_db::{Uni, Value};

use super::*;

async fn database() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    commit(
        &db,
        "CREATE (:One {i: 1, s: 'ab', l: [4, 5]})-[:R {w: 2}]->(:Two {i: 2})",
        &Params::new(),
    )
    .await?;
    Ok(db)
}

/// Temporal10 \[12\]: a statement measures no time between two of its readings.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_statement_has_one_clock() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let none = Params::new();
    commit(
        &db,
        "CALL uni.plugin.declareFunction('clock.now', 'toString(datetime())', 'string', '[]')",
        &none,
    )
    .await?;
    for query in [
        "UNWIND range(1, 3000) AS i CALL { WITH i RETURN datetime() AS t } \
         RETURN count(DISTINCT t) = 1 AS v",
        "MATCH (n:One) RETURN COLLECT { MATCH (m) RETURN datetime() }[0] = datetime() AS v",
        "MATCH (n:One) WHERE EXISTS { MATCH (m) WHERE datetime() = datetime() } \
         RETURN true AS v",
        "RETURN time() = time() AND date() = date() AND localdatetime() = localdatetime() AS v",
        "RETURN clock.now() = toString(datetime()) AS v",
        "MATCH (n:One) RETURN max(datetime()) OVER (PARTITION BY n.i) = datetime() AS v",
    ] {
        assert_eq!(
            ask(&session, query, &none).await,
            Ok(Value::Bool(true)),
            "{query}"
        );
    }
    let writes = "MATCH (n:One), (m:Two) SET n.t = datetime(), m.t = datetime() \
                  CREATE (:Three {t: datetime()})";
    let read = "MATCH (n) WHERE n.t IS NOT NULL RETURN count(DISTINCT n.t) = 1 AND \
                count(n) = 3 AS v";
    assert_eq!(
        ask_after(&session, writes, read, &none).await,
        Ok(Value::Bool(true))
    );
    // The declaration above has a node of its own, without an `i`.
    let program = "CREATE RULE one AS MATCH (n) WHERE n.i IS NOT NULL \
                   YIELD KEY n, datetime() AS t\n\
                   QUERY one RETURN t = datetime() AS v";
    let rows = locy(&session, program, &none)
        .await
        .map_err(anyhow::Error::msg)?;
    assert_eq!(rows.len(), 2);
    for row in rows {
        assert_eq!(row.get("v"), Some(&Value::Bool(true)), "{program}");
    }
    Ok(())
}

/// A call no function answers is refused whether or not a row reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_call_is_refused_before_anything_runs() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let none = Params::new();
    // No node has the label, so nothing is evaluated.
    for (call, detail) in [
        ("md5('a')", "UnknownFunction"),
        ("repeat('a', 2)", "UnknownFunction"),
        ("toUpper('a', 'b')", "InvalidNumberOfArguments"),
        ("toUpper()", "InvalidNumberOfArguments"),
        ("substring('a')", "InvalidNumberOfArguments"),
    ] {
        for query in [
            format!("MATCH (n:Nothing) RETURN {call} AS v"),
            format!("MATCH (n:Nothing) WHERE {call} = 'x' RETURN 1 AS v"),
            format!("MATCH (n:Nothing) RETURN max({call}) OVER (PARTITION BY n.i) AS v"),
        ] {
            let got = ask(&session, &query, &none).await;
            assert!(
                matches!(&got, Err(e) if e.contains(detail)),
                "{query}: {got:?}"
            );
        }
        for write in [
            format!("MATCH (n:Nothing) SET n.v = {call}"),
            format!("MATCH (n:Nothing) CREATE (:Made {{v: {call}}})"),
            format!("MATCH (n:Nothing) MERGE (:Made {{v: {call}}})"),
            format!("MATCH (n:Nothing) FOREACH (x IN [{call}] | SET n.v = x)"),
        ] {
            let got = ask_after(&session, &write, "RETURN 1 AS v", &none).await;
            assert!(
                matches!(&got, Err(e) if e.contains(detail)),
                "{write}: {got:?}"
            );
        }
        let body = call.replace('\'', "\\'");
        let declared = commit(
            &db,
            &format!("CALL uni.plugin.declareFunction('wrong.f', '{body}', 'string', '[]')"),
            &none,
        )
        .await;
        let error = format!("{:#}", declared.expect_err(call));
        assert!(error.contains(detail), "{call}: {error}");
    }
    Ok(())
}

/// OC9 p. 142: `length`, `nodes` and `relationships` are of a path, and a map
/// with the fields of one is a map.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_map_is_no_path() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let none = Params::new();
    for function in ["length", "nodes", "relationships"] {
        for argument in ["{nodes: [], relationships: []}", "{a: 1}"] {
            let call = format!("{function}({argument})");
            let read = ask(&session, &format!("RETURN {call} AS v"), &none).await;
            assert!(read.is_err(), "{call}: {read:?}");
            let write = ask_after(
                &session,
                &format!("MATCH (n:One) SET n.v = size([{call}])"),
                "MATCH (n:One) RETURN n.v AS v",
                &none,
            )
            .await;
            assert!(write.is_err(), "SET {call}: {write:?}");
        }
    }
    let of_a_path = "MATCH p = (:One)-[:R]->() RETURN length(p) + size(nodes(p)) AS v";
    assert_eq!(
        ask(&session, of_a_path, &none).await,
        Ok(Value::Int(3)),
        "{of_a_path}"
    );
    Ok(())
}

/// Expressions some of the routes used to refuse, with their values.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_route_evaluates_every_kind_of_expression() -> Result<()> {
    let db = database().await?;
    let session = db.session();
    let none = Params::new();
    for (expr, want) in [
        ("n.l[-1]", Value::Int(5)),
        ("size(n.l[1..])", Value::Int(1)),
        ("size([x IN n.l WHERE x > 4 | x * 2])", Value::Int(1)),
        ("reduce(t = 0, x IN n.l | t + x)", Value::Int(9)),
        (
            "CASE WHEN any(x IN n.l WHERE x = 5) THEN 1 ELSE 0 END",
            Value::Int(1),
        ),
        ("size(keys({a: n.i, b: null}))", Value::Int(2)),
        ("coalesce(null, n.i)", Value::Int(1)),
        ("size(keys(n {.i, .s}))", Value::Int(2)),
        ("size({a: 1})", Value::Null),
        ("CASE WHEN n:One THEN 1 ELSE 0 END", Value::Int(1)),
        ("toInteger(left('12', 1))", Value::Int(1)),
    ] {
        // `size` takes no map, which is an error wherever it stands.
        let expected = (!want.is_null()).then_some(want);
        let routes = [
            (
                "RETURN",
                ask(
                    &session,
                    &format!("MATCH (n:One) RETURN {expr} AS v"),
                    &none,
                )
                .await,
            ),
            (
                "SET",
                ask_after(
                    &session,
                    &format!("MATCH (n:One) SET n.v = {expr}"),
                    "MATCH (n:One) RETURN n.v AS v",
                    &none,
                )
                .await,
            ),
            (
                "UNWIND",
                ask(
                    &session,
                    &format!("MATCH (n:One) UNWIND [{expr}] AS v RETURN v"),
                    &none,
                )
                .await,
            ),
            (
                "window",
                ask(
                    &session,
                    &format!("MATCH (n:One) RETURN max({expr}) OVER (PARTITION BY n.i) AS v"),
                    &none,
                )
                .await,
            ),
            (
                "Locy body",
                locy_ask(
                    &session,
                    &format!(
                        "CREATE RULE one AS MATCH (n:One) YIELD KEY n, {expr} AS v\n\
                         QUERY one RETURN v"
                    ),
                    &none,
                )
                .await,
            ),
            (
                "Locy QUERY",
                locy_ask(
                    &session,
                    &format!(
                        "CREATE RULE one AS MATCH (n:One) YIELD KEY n\n\
                         QUERY one RETURN {expr} AS v"
                    ),
                    &none,
                )
                .await,
            ),
        ];
        for (route, got) in routes {
            match &expected {
                Some(want) => assert_eq!(got.as_ref(), Ok(want), "{route}: {expr}"),
                None => assert!(got.is_err(), "{route}: {expr}: {got:?}"),
            }
        }
    }
    Ok(())
}

/// Boolean1 \[8\] to Boolean4 \[4\]: the type of an operand is judged for each
/// row, and one that decides alone needs no other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_condition_that_is_no_boolean_fails_where_a_row_reaches_it() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("T")
        .property_nullable("s", uni_db::DataType::String)
        .property_nullable("b", uni_db::DataType::Bool)
        .apply()
        .await?;
    let none = Params::new();
    commit(
        &db,
        "CREATE (:T {s: 'true', b: true}), (:T {b: false})",
        &none,
    )
    .await?;
    let session = db.session();
    for query in [
        "MATCH (n:T) RETURN count(n.s AND true) AS v",
        "MATCH (n:T) RETURN count(NOT n.s) AS v",
        "MATCH (n:T) RETURN count(CASE WHEN n.s THEN 1 END) AS v",
        "MATCH (n:T) WHERE n.s RETURN count(n) AS v",
        "MATCH (n:T) RETURN count([x IN [1] WHERE n.s]) AS v",
    ] {
        let got = ask(&session, query, &none).await;
        assert!(got.is_err(), "{query}: {got:?}");
    }
    for (query, want) in [
        // The branch before it is taken, or no row has the text.
        (
            "MATCH (n:T) RETURN count(CASE WHEN n.b THEN 1 WHEN n.s THEN 2 END) AS v",
            1,
        ),
        (
            "MATCH (n:T) WHERE NOT n.b RETURN count(n.s OR true) AS v",
            1,
        ),
        ("MATCH (n:T) RETURN count(n.s OR true) AS v", 2),
        ("MATCH (n:T) WHERE null RETURN count(n) AS v", 0),
    ] {
        assert_eq!(
            ask(&session, query, &none).await,
            Ok(Value::Int(want)),
            "{query}"
        );
    }
    Ok(())
}
