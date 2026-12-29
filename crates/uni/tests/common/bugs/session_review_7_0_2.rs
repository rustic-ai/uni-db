// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every statement of a session reads the session's parameters.
//!
//! `$session.tenant` worked in `session.query`. In a transaction of the same
//! session it failed as a missing parameter, which made the transaction
//! rollback-only; prepared statements and `tx.locy` did not see it either. And
//! a parameter that the caller called `session` was replaced without a word.
//!
//! `shortestPath` and `allShortestPaths` refused an end that had neither a label
//! nor a binding, and an end without a name, which openCypher allows. The labels
//! of a bound end were not read at all.

// Rust guideline compliant

use std::collections::HashMap;

use anyhow::{Context, Result};
use uni_db::locy::{CommandResult, LocyResult};
use uni_db::{QueryResult, Session, Transaction, Uni, UniConfig, UniError, UniSync, Value};

const READ: &str = "MATCH (n:N) WHERE n.tenant = $session.tenant RETURN n.v AS v";
const PROGRAM: &str = "CREATE RULE r AS MATCH (n:N) WHERE n.tenant = $session.tenant \
                       YIELD KEY n, n.v AS v\nQUERY r RETURN v";

/// One `:N` per tenant: `A` has the value 1, `B` the value 2.
async fn fixture() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {v: 1, tenant: 'A'}), (:N {v: 2, tenant: 'B'})")
        .await?;
    tx.commit().await?;
    Ok(db)
}

fn tenant(name: &str) -> Value {
    Value::Map(HashMap::from([("tenant".to_owned(), Value::from(name))]))
}

fn values(result: &QueryResult) -> Vec<Value> {
    result
        .rows()
        .iter()
        .map(|r| r.values()[0].clone())
        .collect()
}

fn facts(result: &LocyResult) -> Vec<Value> {
    result
        .command_results
        .iter()
        .find_map(|command| match command {
            CommandResult::Query(rows) => Some(rows),
            _ => None,
        })
        .expect("the program has a QUERY")
        .iter()
        .map(|row| row["v"].clone())
        .collect()
}

/// What each way to run [`READ`] and [`PROGRAM`] on `session` answers, `extra`
/// bound where the route takes parameters.
async fn on_session(
    session: &Session,
    extra: Option<Value>,
) -> Result<Vec<(&'static str, Vec<Value>)>> {
    let mut answers = Vec::new();
    let bound: Vec<(&str, Value)> = extra.into_iter().map(|v| ("session", v)).collect();
    let query = || session.query_with(READ).params(bound.clone());
    let locy = || session.locy_with(PROGRAM).params(bound.clone());
    if bound.is_empty() {
        answers.push(("query", values(&session.query(READ).await?)));
        answers.push(("run", values(&session.run(READ).await?)));
        answers.push(("locy", facts(&session.locy(PROGRAM).await?)));
    }
    answers.push(("fetch_all", values(&query().fetch_all().await?)));
    let rows = query().cursor().await?.collect_remaining().await?;
    answers.push((
        "cursor",
        rows.iter().map(|r| r.values()[0].clone()).collect(),
    ));
    answers.push(("profile", values(&query().profile().await?.0)));
    query().explain().await?;
    let prepared = session.prepare(READ).await?;
    answers.push(("prepare", values(&prepared.execute(&bound).await?)));
    answers.push(("locy run", facts(&locy().run().await?)));
    answers.push(("locy profile", facts(&locy().profile().await?.0)));
    locy().explain()?;
    let prepared = session.prepare_locy(PROGRAM).await?;
    answers.push(("prepare_locy", facts(&prepared.execute(&bound).await?)));
    Ok(answers)
}

/// [`on_session`] for the routes of a transaction.
async fn on_transaction(
    tx: &Transaction,
    extra: Option<Value>,
) -> Result<Vec<(&'static str, Vec<Value>)>> {
    let mut answers = Vec::new();
    let bound: Vec<(&str, Value)> = extra.into_iter().map(|v| ("session", v)).collect();
    let query = || {
        bound
            .iter()
            .fold(tx.query_with(READ), |q, (name, v)| q.param(name, v.clone()))
    };
    let locy = || tx.locy_with(PROGRAM).params(bound.clone());
    if bound.is_empty() {
        answers.push(("tx.query", values(&tx.query(READ).await?)));
        answers.push(("tx.locy", facts(&tx.locy(PROGRAM).await?)));
    }
    answers.push(("tx.fetch_all", values(&query().fetch_all().await?)));
    let rows = query().cursor().await?.collect_remaining().await?;
    answers.push((
        "tx.cursor",
        rows.iter().map(|r| r.values()[0].clone()).collect(),
    ));
    answers.push(("tx.profile", values(&query().profile().await?.0)));
    let prepared = tx.prepare(READ).await?;
    answers.push(("tx.prepare", values(&prepared.execute(&bound).await?)));
    answers.push(("tx.locy run", facts(&locy().run().await?)));
    answers.push(("tx.locy profile", facts(&locy().profile().await?.0)));
    let prepared = tx.prepare_locy(PROGRAM).await?;
    answers.push(("tx.prepare_locy", facts(&prepared.execute(&bound).await?)));
    Ok(answers)
}

fn assert_all(answers: Vec<(&'static str, Vec<Value>)>, expected: i64) {
    let wrong: Vec<_> = answers
        .iter()
        .filter(|(_, answer)| *answer != [Value::Int(expected)])
        .collect();
    assert!(wrong.is_empty(), "expected {expected}: {wrong:?}");
}

#[tokio::test]
async fn every_route_reads_the_parameters_of_the_session() -> Result<()> {
    let db = fixture().await?;
    let session = db.session();
    session.params().set("tenant", "A");
    assert_all(on_session(&session, None).await?, 1);
    let tx = session.tx().await?;
    assert_all(on_transaction(&tx, None).await?, 1);
    tx.commit().await?;
    Ok(())
}

#[tokio::test]
async fn a_map_bound_as_session_wins_on_every_route() -> Result<()> {
    let db = fixture().await?;
    let session = db.session();
    session.params().set("tenant", "A");
    assert_all(on_session(&session, Some(tenant("B"))).await?, 2);
    let tx = session.tx().await?;
    assert_all(on_transaction(&tx, Some(tenant("B"))).await?, 2);
    Ok(())
}

#[tokio::test]
async fn a_map_bound_as_session_wins_key_by_key() -> Result<()> {
    let db = fixture().await?;
    let session = db.session();
    session.params().set("tenant", "A");
    session.params().set("limit", 7);
    let tx = session.tx().await?;
    let both = "RETURN [$session.tenant, $session.limit] AS v";
    let expected = vec![Value::List(vec![Value::from("B"), Value::Int(7)])];
    let on_session = session.query_with(both).param("session", tenant("B"));
    assert_eq!(values(&on_session.fetch_all().await?), expected);
    let in_tx = tx.query_with(both).param("session", tenant("B"));
    assert_eq!(values(&in_tx.fetch_all().await?), expected);
    Ok(())
}

/// A write reads them too, through each way to run one.
#[tokio::test]
async fn writes_of_a_transaction_read_them() -> Result<()> {
    const WRITE: &str = "CREATE (:W {tenant: $session.tenant})";
    let db = fixture().await?;
    let session = db.session();
    session.params().set("tenant", "A");
    let tx = session.tx().await?;
    tx.execute(WRITE).await?;
    tx.execute_with(WRITE).run().await?;
    tx.execute_with(WRITE).profile().await?;
    tx.query_with(WRITE).execute().await?;
    tx.prepare(WRITE).await?.execute(&[]).await?;
    tx.commit().await?;
    let written = session
        .query("MATCH (w:W) WHERE w.tenant = $session.tenant RETURN count(w) AS v")
        .await?;
    assert_eq!(values(&written), [Value::Int(5)]);
    Ok(())
}

/// A statement reads the values set when it starts, not when its transaction
/// began or it was prepared.
#[tokio::test]
async fn a_change_is_seen_by_the_next_statement() -> Result<()> {
    let db = fixture().await?;
    let session = db.session();
    session.params().set("tenant", "A");
    let tx = session.tx().await?;
    let prepared = session.prepare(READ).await?;
    let prepared_program = session.prepare_locy(PROGRAM).await?;
    let in_tx = tx.prepare(READ).await?;
    assert_eq!(values(&tx.query(READ).await?), [Value::Int(1)]);

    session.params().set("tenant", "B");
    assert_eq!(values(&tx.query(READ).await?), [Value::Int(2)]);
    assert_eq!(values(&in_tx.execute(&[]).await?), [Value::Int(2)]);
    assert_eq!(values(&prepared.execute(&[]).await?), [Value::Int(2)]);
    let derived = prepared_program.execute(&[]).await?;
    assert_eq!(facts(&derived), [Value::Int(2)]);

    session.params().unset("tenant");
    let missing = session.query(READ).await.expect_err("nothing is set");
    assert!(
        matches!(&missing, UniError::ParameterMissing { names } if names == &["session"]),
        "{missing:?}"
    );
    Ok(())
}

/// One of two values would be lost, so the statement is refused. Without
/// parameters of the session the name is the caller's.
#[tokio::test]
async fn a_session_parameter_that_is_no_map_is_refused() -> Result<()> {
    const ECHO: &str = "RETURN $session AS v";
    let db = fixture().await?;
    let session = db.session();
    let own = session.query_with(ECHO).param("session", 7);
    assert_eq!(values(&own.fetch_all().await?), [Value::Int(7)]);

    session.params().set("tenant", "A");
    let tx = session.tx().await?;
    let prepared = session.prepare(ECHO).await?;
    let refusals = [
        session
            .query_with(ECHO)
            .param("session", 7)
            .fetch_all()
            .await
            .err(),
        prepared.execute(&[("session", Value::Int(7))]).await.err(),
        session
            .locy_with(PROGRAM)
            .param("session", 7)
            .run()
            .await
            .err(),
        tx.query_with(ECHO)
            .param("session", 7)
            .fetch_all()
            .await
            .err(),
    ];
    for refusal in refusals {
        assert!(
            matches!(&refusal, Some(UniError::InvalidArgument { arg, .. }) if arg == "session"),
            "{refusal:?}"
        );
    }
    Ok(())
}

/// A plan is shared by the sessions of a database, and has its `LIMIT` in it.
#[tokio::test]
async fn a_limit_is_that_of_the_session_that_asks() -> Result<()> {
    const PAGE: &str = "UNWIND range(1, 5) AS v RETURN v SKIP $session.skip LIMIT $session.size";
    let db = fixture().await?;
    let sessions = [(0_i64, 1_i64), (1, 3), (0, 1)].map(|(skip, size)| {
        let session = db.session();
        session.params().set("skip", skip);
        session.params().set("size", size);
        (session, skip, size)
    });
    for (session, skip, size) in &sessions {
        let expected: Vec<Value> = (skip + 1..=skip + size).map(Value::Int).collect();
        assert_eq!(values(&session.query(PAGE).await?), expected);
        let tx = session.tx().await?;
        assert_eq!(values(&tx.query(PAGE).await?), expected);
        let prepared = session.prepare(PAGE).await?;
        assert_eq!(values(&prepared.execute(&[]).await?), expected);
    }
    let (session, ..) = &sessions[0];
    session.params().set("size", "many");
    let refused = session.query(PAGE).await.expect_err("a text is no count");
    assert!(
        refused.to_string().contains("InvalidArgumentType"),
        "{refused}"
    );
    Ok(())
}

/// A template sets them for the transactions of its sessions as well; a fork's
/// session has its own.
#[tokio::test]
async fn templates_and_forks() -> Result<()> {
    let db = fixture().await?;
    let session = db.session_template().param("tenant", "A").build()?.create();
    let tx = session.tx().await?;
    assert_all(on_transaction(&tx, None).await?, 1);
    tx.rollback();

    let fork = session.fork("own_parameters").await?;
    fork.params().set("tenant", "B");
    assert_all(on_session(&fork, None).await?, 2);
    let tx = fork.tx().await?;
    assert_all(on_transaction(&tx, None).await?, 2);
    assert_eq!(values(&session.query(READ).await?), [Value::Int(1)]);
    Ok(())
}

/// The blocking wrappers run the same statements.
#[test]
fn blocking_sessions_read_them() -> Result<()> {
    let db = UniSync::in_memory()?;
    let session = db.session();
    session.params().set("tenant", "A");
    let tx = session.tx()?;
    tx.execute("CREATE (:N {v: 1, tenant: $session.tenant})")?;
    assert_eq!(values(&tx.query(READ)?), [Value::Int(1)]);
    assert_eq!(facts(&tx.locy(PROGRAM)?), [Value::Int(1)]);
    tx.commit()?;
    assert_eq!(values(&session.query(READ)?), [Value::Int(1)]);
    Ok(())
}

/// `1:N -> 2:N -> 3:M` and `1:N -> 4:M -> 3:M` by `:R`, `3:M -> 5` by `:S`; the
/// node 5 has no label.
const GRAPH: &str = "CREATE (a:N {id: 1}), (b:N {id: 2}), (c:M {id: 3}), (d:M {id: 4}), \
     (e {id: 5}), (a)-[:R {k: 1}]->(b), (b)-[:R {k: 2}]->(c), (a)-[:R {k: 3}]->(d), \
     (d)-[:R {k: 4}]->(c), (c)-[:S {k: 5}]->(e)";

/// Statements over [`GRAPH`], with the rows openCypher's pattern matching gives.
const OPEN_ENDS: &[(&str, &[&str])] = &[
    // The target is open.
    (
        "MATCH (a {id: 1}) MATCH p = shortestPath((a)-[:R*]->(b)) RETURN b.id, length(p)",
        &["[Int(2), Int(1)]", "[Int(3), Int(2)]", "[Int(4), Int(1)]"],
    ),
    (
        "MATCH p = shortestPath((a:N {id: 1})-[*]->(b)) RETURN b.id, length(p)",
        &[
            "[Int(2), Int(1)]",
            "[Int(3), Int(2)]",
            "[Int(4), Int(1)]",
            "[Int(5), Int(3)]",
        ],
    ),
    // The source is open.
    (
        "MATCH (b {id: 3}) MATCH p = shortestPath((a)-[:R*]->(b)) RETURN a.id, length(p)",
        &["[Int(1), Int(2)]", "[Int(2), Int(1)]", "[Int(4), Int(1)]"],
    ),
    (
        "MATCH p = shortestPath((a)-[*]->(b:M {id: 4})) RETURN a.id, length(p)",
        &["[Int(1), Int(1)]"],
    ),
    // A path read from its end keeps its order, and so does its list.
    (
        "MATCH (b {id: 5}) MATCH p = allShortestPaths((a)-[r*]->(b)) WHERE a.id = 1 \
         RETURN [n IN nodes(p) | n.id] AS n, [e IN r | e.k] AS k",
        &[
            "[List([Int(1), Int(2), Int(3), Int(5)]), List([Int(1), Int(2), Int(5)])]",
            "[List([Int(1), Int(4), Int(3), Int(5)]), List([Int(3), Int(4), Int(5)])]",
        ],
    ),
    // Both are open.
    (
        "MATCH p = shortestPath((a)-[:S*]->(b)) RETURN a.id, b.id, length(p)",
        &["[Int(3), Int(5), Int(1)]"],
    ),
    (
        "MATCH p = allShortestPaths((a)-[*]->(b)) RETURN count(*)",
        &["[Int(11)]"],
    ),
    // An end without a name.
    (
        "MATCH p = shortestPath((:N {id: 2})-[*]->()) RETURN length(p)",
        &["[Int(1)]", "[Int(2)]"],
    ),
    (
        "MATCH p = shortestPath(()-[:S*]->()) RETURN length(p)",
        &["[Int(1)]"],
    ),
    // One variable at both ends is one node.
    (
        "MATCH p = shortestPath((a)-[*0..]->(a)) RETURN a.id, length(p)",
        &[
            "[Int(1), Int(0)]",
            "[Int(2), Int(0)]",
            "[Int(3), Int(0)]",
            "[Int(4), Int(0)]",
            "[Int(5), Int(0)]",
        ],
    ),
    // A bound end still has the labels the pattern asks for.
    (
        "MATCH (a {id: 1}), (b) MATCH p = shortestPath((a)-[*]->(b:M)) RETURN b.id",
        &["[Int(3)]", "[Int(4)]"],
    ),
    (
        "MATCH (a), (b {id: 5}) MATCH p = shortestPath((a:N)-[*]->(b)) RETURN a.id",
        &["[Int(1)]", "[Int(2)]"],
    ),
    // A filter on the open end, in the pattern and in the WHERE.
    (
        "MATCH (a {id: 1}) MATCH p = shortestPath((a)-[*]->(b {id: 5})) RETURN length(p)",
        &["[Int(3)]"],
    ),
    (
        "MATCH (a {id: 1}) MATCH p = shortestPath((a)-[*]->(b)) WHERE b.id > 3 RETURN b.id",
        &["[Int(4)]", "[Int(5)]"],
    ),
    // OPTIONAL MATCH answers a row that reaches nothing once.
    (
        "MATCH (a) OPTIONAL MATCH p = shortestPath((a)-[:R*]->(b)) RETURN a.id, b.id, length(p)",
        &[
            "[Int(1), Int(2), Int(1)]",
            "[Int(1), Int(3), Int(2)]",
            "[Int(1), Int(4), Int(1)]",
            "[Int(2), Int(3), Int(1)]",
            "[Int(3), Null, Null]",
            "[Int(4), Int(3), Int(1)]",
            "[Int(5), Null, Null]",
        ],
    ),
    (
        "MATCH (b:N) OPTIONAL MATCH p = shortestPath((a)-[*]->(b)) RETURN a.id, b.id, length(p)",
        &["[Int(1), Int(2), Int(1)]", "[Null, Int(1), Null]"],
    ),
    (
        "MATCH (a:M) OPTIONAL MATCH p = shortestPath((a)-[:R*]->(b)) WHERE b.id = 5 \
         RETURN a.id, b.id, p IS NULL",
        &["[Int(3), Null, Bool(true)]", "[Int(4), Null, Bool(true)]"],
    ),
    // Every row a bound pair entered with stays.
    (
        "MATCH (a {id: 2}), (b) OPTIONAL MATCH p = shortestPath((a)-[*]->(b)) \
         RETURN b.id, length(p)",
        &[
            "[Int(1), Null]",
            "[Int(2), Null]",
            "[Int(3), Int(1)]",
            "[Int(4), Null]",
            "[Int(5), Int(2)]",
        ],
    ),
    // Two equal rows are two rows.
    (
        "UNWIND [1, 1] AS x MATCH (a {id: 3}) MATCH p = shortestPath((a)-[*]->(b)) RETURN x, b.id",
        &["[Int(1), Int(5)]", "[Int(1), Int(5)]"],
    ),
    // An end that an earlier clause left null matches nothing.
    (
        "MATCH (c {id: 5}) OPTIONAL MATCH (c)-[:R]->(a) \
         MATCH p = shortestPath((a)-[*]->(b)) RETURN count(*)",
        &["[Int(0)]"],
    ),
];

/// A database with one commit, `cypher`, whose rows come `batch` at a time.
async fn graph(cypher: &str, batch: Option<usize>, flushed: bool) -> Result<Uni> {
    let config = UniConfig {
        auto_flush_interval: None,
        execution_batch_size: batch,
        ..UniConfig::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    let tx = db.session().tx().await?;
    tx.execute(cypher).await?;
    tx.commit().await?;
    if flushed {
        db.flush().await?;
    }
    Ok(db)
}

/// The rows of `query` in debug form, sorted.
async fn bag(db: &Uni, query: &str) -> Result<Vec<String>> {
    let result = db.session().query(query).await.context(query.to_owned())?;
    let mut rows: Vec<String> = result
        .rows()
        .iter()
        .map(|r| format!("{:?}", r.values()))
        .collect();
    rows.sort();
    Ok(rows)
}

#[tokio::test]
async fn an_end_of_a_shortest_path_may_be_any_node() -> Result<()> {
    for (batch, flushed) in [(None, false), (None, true), (Some(2), true)] {
        let db = graph(GRAPH, batch, flushed).await?;
        let mut wrong = Vec::new();
        for (query, expected) in OPEN_ENDS {
            match bag(&db, query).await {
                Ok(rows) if rows == *expected => {}
                answer => wrong.push(format!("{query}\n  {answer:?}\n  not {expected:?}")),
            }
        }
        assert!(
            wrong.is_empty(),
            "batch {batch:?}, flushed {flushed}:\n{}",
            wrong.join("\n")
        );
    }
    Ok(())
}

/// The search that finds its ends agrees with the search for each given pair.
///
/// Of several shortest paths `shortestPath` may answer any, so only its length
/// is compared; `allShortestPaths` is compared path by path. The graph has
/// parallel relationships, loops and parts that do not reach one another.
#[tokio::test]
async fn an_open_end_agrees_with_the_search_for_each_pair() -> Result<()> {
    const NODES: u64 = 24;
    let mut create: Vec<String> = (0..NODES).map(|i| format!("(n{i} {{id: {i}}})")).collect();
    create.extend((0..40_u64).map(|k| {
        let from = (k * 7 + k * k) % (NODES - 4);
        let to = (k * 5 + 3) % (NODES - 4);
        let name = if k % 3 == 0 { "S" } else { "R" };
        format!("(n{from})-[:{name} {{k: {k}, w: {}}}]->(n{to})", k % 2)
    }));
    let create = format!("CREATE {}", create.join(", "));
    for (batch, flushed) in [(None, false), (Some(5), true)] {
        let db = graph(&create, batch, flushed).await?;
        for (function, answer) in [
            ("shortestPath", "a.id, b.id, length(p)"),
            (
                "allShortestPaths",
                "[n IN nodes(p) | n.id] AS n, [e IN r | e.k] AS k",
            ),
        ] {
            for relationship in [
                "-[r:R*]->",
                "<-[r:R*]-",
                "-[r*]-",
                "-[r*0..]->",
                "-[r:R|S*..2]->",
                "-[r* {w: 1}]->",
            ] {
                let path = format!("p = {function}((a){relationship}(b)) RETURN {answer}");
                for ends in ["(a {id: 1}), (b)", "(a), (b {id: 3})", "(a), (b)"] {
                    // The projection hides the scans, so each pair is searched.
                    let pairs = format!("MATCH {ends} WITH a, b MATCH {path}");
                    let expected = bag(&db, &pairs).await?;
                    let open = format!("MATCH {ends} MATCH {path}");
                    assert_eq!(bag(&db, &open).await?, expected, "{open}");
                }
            }
        }
    }
    Ok(())
}

/// One search from the bound end answers for every node, and no pairs are built.
#[tokio::test]
async fn an_open_end_is_expanded_from_the_other() -> Result<()> {
    let db = graph(GRAPH, None, true).await?;
    for query in [
        "MATCH (a {id: 1}) MATCH p = shortestPath((a)-[*]->(b)) RETURN count(p) AS c",
        "MATCH (b {id: 5}) MATCH p = shortestPath((a)-[*]->(b)) RETURN count(p) AS c",
        "MATCH (a {id: 1}) OPTIONAL MATCH p = shortestPath((a)-[*]->(b)) RETURN count(p) AS c",
    ] {
        let (result, profile) = db.session().query_with(query).profile().await?;
        assert_eq!(values(&result), [Value::Int(4)], "{query}");
        assert_eq!(result.metrics().shortest_path_searches, 1, "{query}");
        let operators: Vec<&str> = profile
            .runtime_stats
            .iter()
            .map(|stats| stats.operator.as_str())
            .collect();
        assert!(
            operators.contains(&"GraphShortestPathExec"),
            "{operators:?}"
        );
        assert!(!operators.contains(&"CrossJoinExec"), "{operators:?}");
    }
    Ok(())
}

#[tokio::test]
async fn an_end_that_is_no_node_is_refused() -> Result<()> {
    let db = graph(GRAPH, None, false).await?;
    let refused = db
        .session()
        .query("MATCH ()-[r:S]->() MATCH p = shortestPath((r)-[*]->(b)) RETURN p")
        .await
        .expect_err("a relationship is no end of a path");
    assert!(
        refused.to_string().contains("VariableTypeConflict"),
        "{refused}"
    );
    Ok(())
}
