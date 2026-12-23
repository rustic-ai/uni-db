// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Variable-length patterns over an undeclared relationship type.
//!
//! `-[:E*1..3]->` with `E` undeclared runs in an operator of its own, which
//! walks an adjacency map it builds from the main edges table. It used to list
//! every trail of a source before returning a row, so no time limit, memory
//! limit or `LIMIT` reached it: a 14-vertex graph took over 16 GB and aborted
//! the process.
//!
//! With `E` the only type in the store, `-[*1..3]->` asks the same question and
//! runs in the typed operator, so the two must return the same bag. A third
//! answer, counted here directly from the edge list, keeps a mistake both
//! operators share from passing.

// Rust guideline compliant

use std::time::{Duration, Instant};

use anyhow::Result;
use uni_db::{Uni, UniConfig, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};
use crate::diff::{bag, bag_eq};

/// Creates a complete directed graph over `n` vertices, `E` undeclared.
async fn complete_graph(config: UniConfig, n: i64) -> Result<Uni> {
    let db = Uni::in_memory().config(config).build().await?;
    let tx = db.session().tx().await?;
    tx.query_with("UNWIND range(0, $n - 1) AS i CREATE (:N {k: i})")
        .param("n", Value::Int(n))
        .fetch_all()
        .await?;
    tx.execute("MATCH (a:N), (b:N) WHERE a.k <> b.k CREATE (a)-[:E]->(b)")
        .await?;
    tx.commit().await?;
    Ok(db)
}

/// Runs `test` in a child and requires it to pass within `secs`.
fn child_must_pass(test: &str, secs: u64) {
    let name = format!("cypher_path::schemaless_variable_length::{test}");
    let end = run_in_child(&name, Duration::from_secs(secs), 16_384);
    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
}

/// Runs `query`, whose trails cannot all be listed, and returns its error text.
async fn refused(config: UniConfig, query: &str) -> Result<String> {
    let db = complete_graph(config, 14).await?;
    let start = Instant::now();
    let got = db.session().query(query).await;
    let took = start.elapsed();
    let error = got.err().map(|e| e.to_string());
    eprintln!("took {took:?}: {error:?}");
    assert!(took < Duration::from_secs(15), "limit ignored for {took:?}");
    Ok(error.expect("a walk of more than 10^12 trails cannot finish"))
}

const EVERY_TRAIL: &str = "MATCH p = (a:N {k: 0})-[:E*1..12]->(b) RETURN count(p)";

#[tokio::test]
async fn the_time_limit_stops_the_walk() -> Result<()> {
    if !is_child() {
        child_must_pass("the_time_limit_stops_the_walk", 90);
        return Ok(());
    }
    let config = UniConfig {
        query_timeout: Duration::from_secs(2),
        ..UniConfig::default()
    };
    let error = refused(config, EVERY_TRAIL).await?;
    assert!(error.contains("timed out"), "{error}");
    Ok(())
}

/// The endpoint is bound, so the walk goes on without ever emitting a row: the
/// deadline must be read per step, not per row.
#[tokio::test]
async fn the_time_limit_stops_a_walk_that_finds_nothing() -> Result<()> {
    if !is_child() {
        child_must_pass("the_time_limit_stops_a_walk_that_finds_nothing", 90);
        return Ok(());
    }
    let config = UniConfig {
        query_timeout: Duration::from_secs(2),
        ..UniConfig::default()
    };
    let query =
        "CREATE (z:Z) WITH z MATCH (a:N {k: 0}) MATCH p = (a)-[:E*1..12]->(z) RETURN count(p)";
    let db = complete_graph(config, 14).await?;
    let tx = db.session().tx().await?;
    let start = Instant::now();
    let got = tx.query(query).await;
    let took = start.elapsed();
    let error = got.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(took < Duration::from_secs(15), "limit ignored for {took:?}");
    assert!(error.contains("timed out"), "{error:?}");
    Ok(())
}

/// The first batch of paths alone is over the limit, so it is refused while it
/// is being listed, long before the time limit.
#[tokio::test]
async fn the_memory_limit_stops_the_walk() -> Result<()> {
    if !is_child() {
        child_must_pass("the_memory_limit_stops_the_walk", 120);
        return Ok(());
    }
    let config = UniConfig {
        query_timeout: Duration::from_secs(60),
        max_query_memory: 1536 << 10,
        ..UniConfig::default()
    };
    let error = refused(config, EVERY_TRAIL).await?;
    assert!(
        error.contains("GraphVariableLengthTraverseMainExec"),
        "{error}"
    );
    Ok(())
}

/// A consumer that stops asking stops the walk.
#[tokio::test]
async fn a_limit_stops_the_walk() -> Result<()> {
    if !is_child() {
        child_must_pass("a_limit_stops_the_walk", 170);
        return Ok(());
    }
    // Listing every trail would take far longer than any timeout; this one only
    // has to be longer than one batch of 100-hop paths on a loaded machine.
    let config = UniConfig {
        query_timeout: Duration::from_secs(120),
        ..UniConfig::default()
    };
    let db = complete_graph(config, 30).await?;
    for query in [
        "MATCH (a:N {k: 0})-[:E*]->(b) RETURN b.k LIMIT 5",
        "MATCH p = (a:N {k: 0})-[:E*]->(b) RETURN p LIMIT 5",
        "MATCH (a:N)-[r:E*1..12]-(b) RETURN r LIMIT 5",
    ] {
        let start = Instant::now();
        let rows = db.session().query(query).await?;
        eprintln!("{query}: {:?}", start.elapsed());
        assert_eq!(rows.len(), 5, "{query}");
    }
    Ok(())
}

/// Vertices of the comparison graph; the last has no relationship.
const VERTICES: i64 = 6;

/// `(source, target, w)`: a cycle, two parallel relationships, a self-loop, a
/// two-way pair and a dead end.
const EDGES: &[(i64, i64, i64)] = &[
    (0, 1, 1),
    (1, 2, 1),
    (2, 0, 2),
    (0, 1, 2),
    (1, 1, 1),
    (2, 3, 1),
    (3, 2, 1),
    (3, 4, 2),
];

async fn comparison_graph(batch: Option<usize>, declare_label: bool) -> Result<Uni> {
    let config = UniConfig {
        execution_batch_size: batch,
        ..UniConfig::default()
    };
    let db = Uni::in_memory().config(config).build().await?;
    if declare_label {
        db.schema()
            .label("N")
            .property("k", uni_db::DataType::Int64)
            .apply()
            .await?;
    }
    let tx = db.session().tx().await?;
    for k in 0..VERTICES {
        tx.execute(&format!("CREATE (:N {{k: {k}}})")).await?;
    }
    for (s, t, w) in EDGES {
        tx.execute(&format!(
            "MATCH (a:N {{k: {s}}}), (b:N {{k: {t}}}) CREATE (a)-[:E {{w: {w}}}]->(b)"
        ))
        .await?;
    }
    tx.commit().await?;
    Ok(db)
}

/// Queries whose `@` is the relationship type: `:E` for the schemaless
/// operator, nothing for the typed one.
const SHAPES: &[&str] = &[
    "MATCH (a:N)-[@*1..3]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N)<-[@*1..3]-(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*1..3]-(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*0..2]-(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*2..2]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*3..1]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*0..]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*1..4 {w: 1}]-(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[@*1..4 {w: 9}]-(b:N) RETURN a.k, b.k",
    "MATCH (a:N)-[r@*1..3]->(b:N) RETURN a.k, b.k, [x IN r | x.w] AS ws, [x IN r | type(x)] AS ts",
    "MATCH (a:N)-[r@*1..3]-(b:N) RETURN a.k, [x IN r | startNode(x).k] AS s, [x IN r | endNode(x).k] AS e",
    "MATCH p = (a:N)-[@*0..3]-(b:N) RETURN [n IN nodes(p) | n.k] AS ns, [x IN relationships(p) | x.w] AS ws, length(p) AS len",
    "MATCH (a:N) OPTIONAL MATCH (a)-[@*1..2]->(b:N) RETURN a.k, b.k",
    "MATCH (a:N) OPTIONAL MATCH (a)-[r@*2..3 {w: 2}]->(b:N) RETURN a.k, b.k, size(r) AS n",
    "MATCH (a:N) OPTIONAL MATCH p = (a)-[@*1..3]-(b:N) WHERE b.k > a.k RETURN a.k, b.k, length(p) AS len",
    "MATCH (a:N), (b:N) MATCH (a)-[@*1..3]->(b) RETURN a.k, b.k",
    "MATCH (a:N), (b:N) OPTIONAL MATCH p = (a)-[@*1..2]->(b) RETURN a.k, b.k, length(p) AS len",
    "MATCH (a:N)-[@]->(b:N)-[@*1..3]->(c:N) RETURN a.k, b.k, c.k",
    "MATCH (a:N)-[@*1..2]->(b:N)-[@*1..2]->(c:N) RETURN a.k, b.k, c.k",
    "MATCH (a:N)-[@*1..3]->(a) RETURN a.k",
    "MATCH (a:N)-[@*1..3]->(b:N) RETURN DISTINCT a.k, b.k",
    "MATCH (a:N) WHERE EXISTS { (a)-[@*2..3]->(:N {k: 4}) } RETURN a.k",
    "MATCH (a:N) RETURN a.k, COUNT { (a)-[@*1..3]->(:N) } AS n",
    "MATCH (a:N)-[@*1..3]->(b:N) RETURN a.k, count(*) AS n",
    "MATCH (a:N)-[@*1..3]->(b) RETURN a.k, b.k ORDER BY a.k, b.k SKIP 3 LIMIT 11",
];

/// The schemaless and the typed operator answer alike, over every shape, batch
/// size and storage state, and inside the transaction that wrote the data.
#[tokio::test]
async fn schemaless_and_typed_operators_agree() -> Result<()> {
    let mut wrong = Vec::new();
    for (declare_label, batch) in [(true, None), (true, Some(1)), (false, None)] {
        let db = comparison_graph(batch, declare_label).await?;
        for flushed in [false, true] {
            if flushed {
                db.flush().await?;
            }
            for shape in SHAPES {
                let schemaless = db.session().query(&shape.replace('@', ":E")).await;
                let typed = db.session().query(&shape.replace('@', "")).await;
                let same = match (&schemaless, &typed) {
                    (Ok(s), Ok(t)) => bag_eq(&bag(s), &bag(t)).map_err(|d| format!("{d:?}")),
                    (s, t) => Err(format!("{:?} / {:?}", s.as_ref().err(), t.as_ref().err())),
                };
                if let Err(d) = same {
                    wrong.push(format!(
                        "label {declare_label}, batch {batch:?}, flushed {flushed}: {shape}: {d}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// Trails from every vertex, counted directly from [`EDGES`] per `(source,
/// target)`; `directed` false takes each relationship either way.
fn trails(min: usize, max: usize, directed: bool) -> Vec<(i64, i64)> {
    fn walk(
        at: i64,
        from: i64,
        used: &mut Vec<usize>,
        (min, max, directed): (usize, usize, bool),
        out: &mut Vec<(i64, i64)>,
    ) {
        if used.len() >= min {
            out.push((from, at));
        }
        if used.len() == max {
            return;
        }
        for (i, &(s, t, _)) in EDGES.iter().enumerate() {
            if used.contains(&i) {
                continue;
            }
            let next = if s == at {
                t
            } else if t == at && !directed {
                s
            } else {
                continue;
            };
            used.push(i);
            walk(next, from, used, (min, max, directed), out);
            used.pop();
        }
    }
    let mut out = Vec::new();
    for v in 0..VERTICES {
        walk(v, v, &mut Vec::new(), (min, max, directed), &mut out);
    }
    out.sort_unstable();
    out
}

#[tokio::test]
async fn both_operators_list_exactly_the_trails() -> Result<()> {
    for batch in [None, Some(2)] {
        let db = comparison_graph(batch, true).await?;
        for (min, max) in [(0, 0), (0, 3), (1, 1), (1, 3), (2, 5), (1, 8)] {
            for (directed, arrow) in [(true, "->"), (false, "-")] {
                let want = trails(min, max, directed);
                for relationship in [":E", ""] {
                    let query = format!(
                        "MATCH (a:N)-[{relationship}*{min}..{max}]{arrow}(b:N) RETURN a.k, b.k"
                    );
                    let rows = db.session().query(&query).await?;
                    let mut got: Vec<(i64, i64)> = rows
                        .rows()
                        .iter()
                        .map(|r| match r.values() {
                            [Value::Int(a), Value::Int(b)] => (*a, *b),
                            other => panic!("{query}: {other:?}"),
                        })
                        .collect();
                    got.sort_unstable();
                    assert_eq!(got, want, "{query}, batch {batch:?}");
                }
            }
        }
    }
    Ok(())
}

/// A pattern sees a type first used earlier in the same transaction.
#[tokio::test]
async fn a_type_created_in_the_same_transaction_is_walked() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let tx = db.session().tx().await?;
    tx.execute("CREATE (:N {k: 0})-[:Fresh]->(:N {k: 1})-[:Fresh]->(:N {k: 2})")
        .await?;
    for relationship in [":Fresh", ""] {
        let query = format!("MATCH (a:N {{k: 0}})-[{relationship}*1..5]->(b) RETURN b.k");
        assert_eq!(tx.query(&query).await?.len(), 2, "{query}");
    }
    Ok(())
}
