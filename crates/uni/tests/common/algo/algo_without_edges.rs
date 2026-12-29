// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Every registered algorithm on graphs of no, one and two nodes and no edge.
//!
//! "The projection has no edge into any node" was read as "the projection was
//! built without its reverse side". The first is an ordinary graph with an
//! ordinary answer; only the second is a reason to refuse one.
//!
//! The expected values follow from the definitions: nothing is adjacent, each
//! node is a component of its own and at distance 0 from itself alone.

// Rust guideline compliant

use std::collections::BTreeSet;

use anyhow::Result;
use uni_db::{DataType, QueryResult, Uni, Value};

/// What an algorithm answers.
#[derive(Debug)]
enum Want {
    /// No row.
    Nothing,
    /// One row, with this value of the column.
    One(&'static str, f64),
    /// One row per node, each with this value of the column.
    Each(&'static str, f64),
    /// One row per node, each with a value of the column that no other has.
    Distinct(&'static str),
    /// One row per node, each with a finite value of the column.
    Finite(&'static str),
    /// This many rows; their values are not compared here.
    Rows(usize),
    /// An answer. What it is follows from no definition.
    Answer,
}

fn number(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Bool(b) => Some(f64::from(u8::from(*b))),
        Value::Int(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    }
}

impl Want {
    /// Whether `got`, for a graph of `n` nodes, is this.
    fn is(&self, got: &QueryResult, n: usize) -> bool {
        let column = |name: &str| -> Vec<Option<f64>> {
            got.rows()
                .iter()
                .map(|row| number(row.value(name)))
                .collect()
        };
        match self {
            Self::Nothing => got.is_empty(),
            Self::One(name, value) => column(name) == [Some(*value)],
            Self::Each(name, value) => column(name) == vec![Some(*value); n],
            Self::Distinct(name) => {
                let values = column(name);
                let distinct: BTreeSet<u64> =
                    values.iter().flatten().map(|v| v.to_bits()).collect();
                values.len() == n && distinct.len() == n
            }
            Self::Finite(name) => {
                let values = column(name);
                values.len() == n && values.iter().all(|v| v.is_some_and(f64::is_finite))
            }
            Self::Rows(rows) => got.len() == *rows,
            Self::Answer => true,
        }
    }
}

const GRAPH: &str = "['N'], ['R']";
const CONFIG: &str = "{nodeLabels: ['N'], edgeTypes: ['R']}";

/// The algorithms that read a whole graph, called on one of `n` nodes.
fn whole_graph(n: usize) -> Vec<(&'static str, String, Want)> {
    use Want::{Answer, Distinct, Each, Finite, Nothing, One};
    // The longest shortest path. Of an empty graph there is none to measure.
    let extent = || {
        if n == 0 { Answer } else { One("diameter", 0.0) }
    };
    let plain = [
        ("uni.algo.allPairsShortestPath", Nothing),
        ("uni.algo.articulationPoints", Nothing),
        ("uni.algo.betweenness", Each("score", 0.0)),
        ("uni.algo.bridges", Nothing),
        ("uni.algo.closeness", Each("score", 0.0)),
        ("uni.algo.degreeCentrality", Each("score", 0.0)),
        ("uni.algo.diameter", extent()),
        ("uni.algo.eigenvectorCentrality", Finite("score")),
        ("uni.algo.elementaryCircuits", Nothing),
        ("uni.algo.graphColoring", Finite("color")),
        ("uni.algo.harmonicCentrality", Each("centrality", 0.0)),
        ("uni.algo.hasCycle", One("hasCycle", 0.0)),
        ("uni.algo.isBipartite", One("isBipartite", 1.0)),
        ("uni.algo.kCore", Each("coreNumber", 0.0)),
        ("uni.algo.katzCentrality", Finite("score")),
        ("uni.algo.labelPropagation", Distinct("communityId")),
        ("uni.algo.louvain", Distinct("communityId")),
        ("uni.algo.maxMatching", Nothing),
        ("uni.algo.maximalCliques", Nothing),
        ("uni.algo.metrics", extent()),
        ("uni.algo.nodeSimilarity", Nothing),
        ("uni.algo.pageRank", Each("score", 1.0 / n.max(1) as f64)),
        ("uni.algo.randomWalk", Answer),
        ("uni.algo.scc", Distinct("componentId")),
        ("uni.algo.topoSort", Distinct("order")),
        ("uni.algo.triangleCount", Each("triangleCount", 0.0)),
        ("uni.algo.wcc", Distinct("componentId")),
    ];
    let mut calls: Vec<_> = plain
        .into_iter()
        .map(|(name, want)| (name, GRAPH.to_string(), want))
        .collect();
    calls.push(("uni.algo.mst", format!("{GRAPH}, 'w'"), Nothing));
    // Its values are compared with those of `pageRank` in `pregel_algos`.
    calls.push(("uni.algo.pagerank", CONFIG.to_string(), Finite("rank")));
    calls.push((
        "uni.algo.gcoverlap",
        format!("'jaccard', 'topk', 10, {CONFIG}"),
        Answer,
    ));
    calls
}

/// The algorithms that start at the node `a`, and may end at `b`, called on a
/// graph of `n` nodes. With one node, both are that node.
fn from_a_node(n: usize, a: i64, b: i64) -> Vec<(&'static str, String, Want)> {
    use Want::{Answer, Nothing, One, Rows};
    let same = a == b;
    // The way from a node to itself is itself; between two there is none.
    let way = |column| if same { One(column, 0.0) } else { Nothing };
    let ways = || if same { Rows(1) } else { Nothing };
    let mut calls = vec![
        (
            "uni.algo.allSimplePaths",
            format!("{a}, {b}, ['R'], 3"),
            ways(),
        ),
        ("uni.algo.astar", format!("{a}, {b}, 'R', 'h'"), way("cost")),
        (
            "uni.algo.bellmanFord",
            format!("{GRAPH}, {a}"),
            One("distance", 0.0),
        ),
        (
            "uni.algo.bidirectionalDijkstra",
            format!("{GRAPH}, {a}, {b}"),
            way("distance"),
        ),
        (
            "uni.algo.dijkstra",
            format!("{GRAPH}, {a}"),
            One("distance", 0.0),
        ),
        (
            "uni.algo.kShortestPaths",
            format!("{GRAPH}, {a}, {b}, 5"),
            ways(),
        ),
        (
            "uni.algo.shortestPath",
            format!("{a}, {b}, ['R']"),
            if same { Answer } else { Nothing },
        ),
        (
            "uni.algo.reachability",
            format!("{a}, {CONFIG}"),
            One("distance", 0.0),
        ),
        (
            "uni.algo.reachability",
            format!("{a}, {{nodeLabels: ['N'], edgeTypes: ['R'], reverse: true}}"),
            One("distance", 0.0),
        ),
        (
            "uni.path.expand",
            format!("{a}, {CONFIG}"),
            One("level", 0.0),
        ),
        ("uni.algo.sssp", format!("{a}, {CONFIG}"), Rows(n)),
        (
            "uni.algo.gcpagerank",
            format!("{a}, 0.85, {CONFIG}"),
            Answer,
        ),
        (
            "uni.algo.gcwalks",
            format!("[{a}], 3, 1, 1.0, 1.0, 42, {CONFIG}"),
            Answer,
        ),
    ];
    // A flow has two ends.
    if !same {
        for name in ["uni.algo.maxFlow", "uni.algo.fordFulkerson"] {
            let args = format!("{GRAPH}, {a}, {b}, 'w'");
            calls.push((name, args, One("maxFlow", 0.0)));
        }
    }
    calls
}

/// A graph of `n` nodes without an edge, and the ids of its nodes.
async fn nodes(n: usize) -> Result<(Uni, Vec<i64>)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("h", DataType::Float)
        .edge_type("R", &["N"], &["N"])
        .property_nullable("w", DataType::Float)
        .apply()
        .await?;
    for _ in 0..n {
        db.session().run("CREATE (:N {h: 0.0})").await?;
    }
    let ids = db
        .session()
        .query("MATCH (n:N) RETURN id(n) AS id ORDER BY id")
        .await?;
    let ids = ids
        .rows()
        .iter()
        .map(|row| row.get::<i64>("id"))
        .collect::<uni_db::Result<Vec<_>>>()?;
    assert_eq!(ids.len(), n);
    Ok((db, ids))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_algorithm_answers_without_edges() -> Result<()> {
    let mut wrong = Vec::new();
    for n in 0..=2 {
        let (db, ids) = nodes(n).await?;
        let mut calls = whole_graph(n);
        if let (Some(a), Some(b)) = (ids.first(), ids.last()) {
            calls.extend(from_a_node(n, *a, *b));
        }
        for (name, args, want) in calls {
            let call = format!("CALL {name}({args})");
            match db.session().query(&call).await {
                Ok(got) if want.is(&got, n) => {}
                Ok(got) => wrong.push(format!(
                    "{n} nodes, {call}: {:?}, expected {want:?}",
                    got.rows()
                )),
                Err(err) => wrong.push(format!("{n} nodes, {call}: {err}, expected {want:?}")),
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The tables above name every registered algorithm, so that a new one is
/// tested here from its first day.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_registered_algorithm_is_in_the_tables() -> Result<()> {
    let db = Uni::in_memory().build().await?;
    let registered: BTreeSet<String> = db
        .plugin_registry()
        .iter_algorithms()
        .into_iter()
        .map(|(name, _)| name.to_string())
        .collect();
    let tested: BTreeSet<String> = whole_graph(2)
        .into_iter()
        .chain(from_a_node(2, 0, 1))
        .map(|(name, ..)| name.to_string())
        .collect();
    assert_eq!(tested, registered);
    Ok(())
}

/// The two algorithms that read the reverse side, with an edge to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_edge_is_walked_from_either_end() -> Result<()> {
    let (db, ids) = nodes(2).await?;
    db.session()
        .run(format!(
            "MATCH (a:N), (b:N) WHERE id(a) = {} AND id(b) = {} CREATE (a)-[:R]->(b)",
            ids[0], ids[1]
        ))
        .await?;
    for (args, want) in [
        (
            format!("{GRAPH}, {}, {}", ids[0], ids[1]),
            Want::One("distance", 1.0),
        ),
        (format!("{GRAPH}, {}, {}", ids[1], ids[0]), Want::Nothing),
    ] {
        let call = format!("CALL uni.algo.bidirectionalDijkstra({args})");
        let got = db.session().query(&call).await?;
        assert!(want.is(&got, 2), "{call}: {:?}", got.rows());
    }
    for (start, rows) in [(ids[1], 2), (ids[0], 1)] {
        let call = format!(
            "CALL uni.algo.reachability({start}, \
             {{nodeLabels: ['N'], edgeTypes: ['R'], reverse: true}})"
        );
        let got = db.session().query(&call).await?;
        assert_eq!(got.len(), rows, "{call}: {:?}", got.rows());
    }
    Ok(())
}

/// A stored projection answers for its reverse side as it was built: refused
/// when built without one, also while the graph has no edge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stored_projection_without_its_reverse_side_is_refused() -> Result<()> {
    let (db, _) = nodes(2).await?;
    let session = db.session();
    for reverse in [true, false] {
        let project = format!(
            "CALL uni.graph.project('p_{reverse}', {{nodeLabels: ['N'], edgeTypes: ['R'], \
             includeReverse: {reverse}}}, {{}}) YIELD name RETURN name"
        );
        session.query(&project).await?;
        let call = format!(
            "CALL uni.algo.pageRank({{name: 'p_{reverse}'}}, {{}}) \
             YIELD nodeId, score RETURN nodeId, score"
        );
        match session.query(&call).await {
            Ok(got) => {
                assert!(reverse, "{call}: {:?}", got.rows());
                assert!(Want::Each("score", 0.5).is(&got, 2), "{:?}", got.rows());
            }
            Err(err) => {
                assert!(!reverse, "{call}: {err}");
                assert!(err.to_string().contains("includeReverse"), "{err}");
            }
        }
    }
    Ok(())
}
