// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Weighted shortest paths: `endNode`, `maxDistance`, negative weights and
//! negative cycles, through `CALL uni.algo.*`.

// Rust guideline compliant

use std::time::Duration;

use anyhow::Result;
use uni_db::{DataType, Uni, UniError, Value};

use crate::child_run::{ChildEnd, is_child, run_in_child};

const NATIVE: &str = "{nodeLabels: ['N'], edgeTypes: ['E']}";

/// Rows of `cypher` on a fresh session, as value vectors.
async fn rows(db: &Uni, cypher: &str) -> Result<Vec<Vec<Value>>> {
    let result = db.session().query(cypher).await?;
    Ok(result.rows().iter().map(|r| r.values().to_vec()).collect())
}

/// The id of the node named `name`.
async fn vid(db: &Uni, name: &str) -> Result<i64> {
    match rows(db, &format!("MATCH (n:N {{name: '{name}'}}) RETURN id(n)")).await?[..] {
        [ref row] => match row[..] {
            [Value::Int(i)] => Ok(i),
            ref other => anyhow::bail!("id({name}) = {other:?}"),
        },
        ref other => anyhow::bail!("{name}: {} rows", other.len()),
    }
}

/// `N(name)` and `E(w)`, declared, with one node per letter of `names`.
async fn weighted(names: &[&str], edges: &[(&str, &str, f64)]) -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property_nullable("name", DataType::String)
        .edge_type("E", &["N"], &["N"])
        .property_nullable("w", DataType::Float64)
        .apply()
        .await?;
    let mut statements: Vec<String> = names
        .iter()
        .map(|n| format!("CREATE (:N {{name: '{n}'}})"))
        .collect();
    statements.extend(edges.iter().map(|(a, b, w)| {
        format!(
            "MATCH (a:N {{name: '{a}'}}), (b:N {{name: '{b}'}}) CREATE (a)-[:E {{w: {w:?}}}]->(b)"
        )
    }));
    let tx = db.session().tx().await?;
    for s in &statements {
        tx.execute(s).await?;
    }
    tx.commit().await?;
    Ok(db)
}

/// An `endNode` that cannot be reached yields no row.
#[tokio::test]
async fn dijkstra_unreachable_end_node_yields_no_row() -> Result<()> {
    let db = weighted(
        &["a", "b", "c", "island"],
        &[("a", "b", 1.0), ("b", "c", 1.0)],
    )
    .await?;
    let (a, island) = (vid(&db, "a").await?, vid(&db, "island").await?);
    let got = rows(
        &db,
        &format!(
            "CALL uni.algo.dijkstra({NATIVE}, {{startNode: {a}, endNode: {island}, weightProperty: 'w'}}) \
             YIELD nodeId, distance RETURN nodeId, distance ORDER BY distance"
        ),
    )
    .await?;
    assert_eq!(
        got,
        Vec::<Vec<Value>>::new(),
        "island is unreachable from a"
    );
    Ok(())
}

/// A target past `maxDistance` is not returned.
#[tokio::test]
async fn dijkstra_end_node_past_max_distance_yields_no_row() -> Result<()> {
    let db = weighted(&["a", "b", "c"], &[("a", "b", 5.0), ("b", "c", 5.0)]).await?;
    let (a, b) = (vid(&db, "a").await?, vid(&db, "b").await?);
    let got = rows(
        &db,
        &format!(
            "CALL uni.algo.dijkstra({NATIVE}, {{startNode: {a}, endNode: {b}, weightProperty: 'w', maxDistance: 3.0}}) \
             YIELD nodeId, distance RETURN nodeId, distance"
        ),
    )
    .await?;
    assert_eq!(got, Vec::<Vec<Value>>::new(), "b is at distance 5 > 3");
    Ok(())
}

/// Every returned node is within
/// `maxDistance`.
#[tokio::test]
async fn dijkstra_single_source_respects_max_distance() -> Result<()> {
    let db = weighted(&["a", "b", "c"], &[("a", "b", 5.0), ("b", "c", 5.0)]).await?;
    let a = vid(&db, "a").await?;
    let got = rows(
        &db,
        &format!(
            "CALL uni.algo.dijkstra({NATIVE}, {{startNode: {a}, weightProperty: 'w', maxDistance: 3.0}}) \
             YIELD nodeId, distance RETURN nodeId, distance"
        ),
    )
    .await?;
    assert_eq!(got, [[Value::Int(a), Value::Float(0.0)]]);
    Ok(())
}

/// A search that settles a node at its first visit, and a sum of reciprocal
/// distances, are undefined for a negative weight and refuse it, naming the
/// edge. The others compute the answer. Shortest a to b is a-c-b at 1.
#[tokio::test]
async fn negative_weights_are_refused_or_right() -> Result<()> {
    let db = weighted(
        &["a", "b", "c"],
        &[("a", "b", 2.0), ("a", "c", 3.0), ("c", "b", -2.0)],
    )
    .await?;
    let (a, b, c) = (
        vid(&db, "a").await?,
        vid(&db, "b").await?,
        vid(&db, "c").await?,
    );
    let mut wrong = Vec::new();
    let ends = format!("startNode: {a}, endNode: {b}, ");
    for (name, args, output) in [
        ("dijkstra", ends.clone(), "nodeId"),
        ("bidirectionalDijkstra", ends.clone(), "distance"),
        ("kShortestPaths", format!("{ends}k: 1, "), "path"),
        ("harmonicCentrality", String::new(), "nodeId"),
    ] {
        let q = format!(
            "CALL uni.algo.{name}({NATIVE}, {{{args}weightProperty: 'w'}}) \
             YIELD {output} RETURN count(*)"
        );
        match db.session().query(&q).await {
            Err(UniError::InvalidArgument { message, .. })
                if message.contains("negative value -2")
                    && message.contains(&format!("node {c} to node {b}")) => {}
            other => wrong.push(format!("{name}: {other:?}, want a refusal")),
        }
    }
    let int = Value::Int;
    let float = Value::Float;
    let from_a = vec![
        vec![int(a), float(0.0)],
        vec![int(b), float(1.0)],
        vec![int(c), float(3.0)],
    ];
    for (q, want) in [
        (
            format!(
                "CALL uni.algo.bellmanFord({NATIVE}, {{sourceNode: {a}, weightProperty: 'w'}}) \
                 YIELD nodeId, distance RETURN nodeId, distance ORDER BY nodeId"
            ),
            from_a.clone(),
        ),
        (
            format!(
                "CALL uni.algo.sssp({a}, {{nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}}) \
                 YIELD nodeId, distance RETURN nodeId, distance ORDER BY nodeId"
            ),
            from_a,
        ),
        (
            format!(
                "CALL uni.algo.allPairsShortestPath({NATIVE}, {{weightProperty: 'w'}}) \
                 YIELD sourceNodeId AS s, targetNodeId AS t, distance RETURN s, t, distance ORDER BY s, t"
            ),
            vec![
                vec![int(a), int(b), float(1.0)],
                vec![int(a), int(c), float(3.0)],
                vec![int(c), int(b), float(-2.0)],
            ],
        ),
        (
            format!(
                "CALL uni.algo.diameter({NATIVE}, {{weightProperty: 'w'}}) \
                 YIELD diameter RETURN diameter"
            ),
            vec![vec![float(3.0)]],
        ),
        (
            format!(
                "CALL uni.algo.diameter({NATIVE}, {{weightProperty: 'w'}}) \
                 YIELD diameter, path RETURN path, size(path) AS nodes, path[0] = {a} AS first"
            ),
            vec![vec![
                Value::List(vec![int(a), int(c)]),
                int(2),
                Value::Bool(true),
            ]],
        ),
        (
            format!(
                "CALL uni.algo.metrics({NATIVE}, {{weightProperty: 'w'}}) \
                 YIELD diameter, radius RETURN diameter, radius"
            ),
            vec![vec![float(3.0), float(0.0)]],
        ),
    ] {
        let got = rows(&db, &q).await?;
        if got != want {
            wrong.push(format!("{q}: {got:?}, want {want:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A capacity is an upper bound on a flow from zero up, so a negative one has
/// no meaning: it is refused, not read as zero.
#[tokio::test]
async fn negative_capacities_are_refused() -> Result<()> {
    let db = weighted(&["a", "b", "c"], &[("a", "b", 2.0), ("b", "c", -1.0)]).await?;
    let (a, c) = (vid(&db, "a").await?, vid(&db, "c").await?);
    for name in ["maxFlow", "fordFulkerson"] {
        let q = format!(
            "CALL uni.algo.{name}({NATIVE}, {{sourceNode: {a}, sinkNode: {c}, capacityProperty: 'w'}}) \
             YIELD maxFlow RETURN maxFlow"
        );
        let err = rows(&db, &q).await.expect_err(name).to_string();
        assert!(err.contains("negative"), "{name}: {err}");
    }
    Ok(())
}

/// Runs `call` over a cycle of weight -1; `$a` and `$c` are two of its nodes.
async fn on_a_negative_cycle(call: &str) -> Result<()> {
    let db = weighted(
        &["a", "b", "c"],
        &[("a", "b", 1.0), ("b", "c", -3.0), ("c", "a", 1.0)],
    )
    .await?;
    let a = vid(&db, "a").await?;
    let c = vid(&db, "c").await?;
    let q = call
        .replace("$a", &a.to_string())
        .replace("$c", &c.to_string())
        .replace("$graph", NATIVE);
    let q = format!("CALL uni.algo.{q} RETURN count(*)");
    // The statement has to reach the algorithm: only that may refuse the cycle.
    match rows(&db, &q).await {
        Err(e) if matches!(e.downcast_ref(), Some(UniError::Parse { .. })) => Err(e),
        _ => Ok(()),
    }
}

/// Every algorithm that reads weights ends on a negative cycle, with an
/// answer or an error. One test each, since one that does not end is killed.
macro_rules! ends_on_a_negative_cycle {
    ($($test:ident: $call:literal,)*) => {
        mod negative_cycle {
            use super::*;
            $(
                #[tokio::test]
                async fn $test() -> Result<()> {
                    if is_child() {
                        return on_a_negative_cycle($call).await;
                    }
                    let end = run_in_child(
                        concat!(
                            "graph_algo::weighted_paths::negative_cycle::",
                            stringify!($test)
                        ),
                        Duration::from_secs(60),
                        16_384,
                    );
                    assert!(matches!(end, ChildEnd::Passed), "{end:?}");
                    Ok(())
                }
            )*
        }
    };
}

ends_on_a_negative_cycle! {
    diameter: "diameter($graph, {weightProperty: 'w'}) YIELD diameter",
    metrics: "metrics($graph, {weightProperty: 'w'}) YIELD diameter",
    harmonic: "harmonicCentrality($graph, {weightProperty: 'w'}) YIELD nodeId",
    all_pairs: "allPairsShortestPath($graph, {weightProperty: 'w'}) YIELD sourceNodeId",
    dijkstra: "dijkstra($graph, {startNode: $a, weightProperty: 'w'}) YIELD nodeId",
    dijkstra_to_end: "dijkstra($graph, {startNode: $a, endNode: $c, weightProperty: 'w'}) YIELD nodeId",
    bidirectional: "bidirectionalDijkstra($graph, {startNode: $a, endNode: $c, weightProperty: 'w'}) YIELD distance",
    k_shortest: "kShortestPaths($graph, {startNode: $a, endNode: $c, k: 3, weightProperty: 'w'}) YIELD path",
    bellman_ford: "bellmanFord($graph, {sourceNode: $a, weightProperty: 'w'}) YIELD nodeId",
    sssp: "sssp($a, {nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}) YIELD nodeId",
    mst: "mst($graph, {weightProperty: 'w'}) YIELD source",
    eigenvector: "eigenvectorCentrality($graph, {weightProperty: 'w'}) YIELD nodeId",
    katz: "katzCentrality($graph, {weightProperty: 'w'}) YIELD nodeId",
    random_walk: "randomWalk($graph, {weightProperty: 'w'}) YIELD path",
    max_flow: "maxFlow($graph, {sourceNode: $a, sinkNode: $c, capacityProperty: 'w'}) YIELD maxFlow",
    ford_fulkerson: "fordFulkerson($graph, {sourceNode: $a, sinkNode: $c, capacityProperty: 'w'}) YIELD maxFlow",
}
