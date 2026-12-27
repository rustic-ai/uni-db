// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! `uni.algo.*` inputs are honoured or refused, never accepted and ignored.
//!
//! Every key of an algorithm's config map and of its `graphRef` map is either
//! consumed by the call or refused with `UniError::InvalidArgument` naming the
//! key and listing what is accepted:
//!
//! - config keys an algorithm does not declare (`write`/`writeProperty` on
//!   `labelPropagation` among them: algorithms are read-only);
//! - `graphRef` keys outside the chosen variant;
//! - an `includeReverse` that contradicts the reverse adjacency the algorithm
//!   reads;
//! - a `graphRef` weight on an algorithm that reads no weights, or one that
//!   disagrees with the algorithm's own weight argument;
//! - negative or wrongly typed integer options.
//!
//! A `graphRef` weight reaches the algorithm's own weight (or capacity)
//! argument, so the Native and Cypher forms of one request agree.
//!
//! Run with:
//!   cargo nextest run -p uni-db --test integration -E 'test(graph_algo::config_refusal)'

// Rust guideline compliant

use anyhow::Result;
use uni_db::{DataType, Uni, UniError, Value};

const NATIVE: &str = "{nodeLabels: ['N'], edgeTypes: ['E']}";

/// `a -> b` (w 1, cap 3), `b -> c` (w 1, cap 2), `a -> c` (w 10, cap 5).
///
/// Unweighted, `a` reaches `c` in one hop; weighted, the cheapest route is
/// `a -> b -> c` at cost 2. The maximum `a -> c` flow is 7 with capacities
/// and 2 with unit capacities.
async fn open() -> Result<Uni> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .property("name", DataType::String)
        .edge_type("E", &["N"], &["N"])
        .property("w", DataType::Float)
        .property("cap", DataType::Float)
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    tx.execute(
        "CREATE (a:N {name: 'a'}), (b:N {name: 'b'}), (c:N {name: 'c'}), \
         (a)-[:E {w: 1.0, cap: 3.0}]->(b), (b)-[:E {w: 1.0, cap: 2.0}]->(c), \
         (a)-[:E {w: 10.0, cap: 5.0}]->(c)",
    )
    .await?;
    tx.commit().await?;
    Ok(db)
}

fn cypher_ref(weight_column: Option<&str>, extra: &str) -> String {
    let weight = weight_column.map_or(String::new(), |c| format!(", weightColumn: '{c}'"));
    let edge_cols = weight_column.map_or(String::new(), |c| format!(", r.{c} AS {c}"));
    format!(
        "{{nodeQuery: 'MATCH (n:N) RETURN id(n) AS id', \
          edgeQuery: 'MATCH (a:N)-[r:E]->(b:N) RETURN id(a) AS source, id(b) AS target{edge_cols}'\
          {weight}{extra}}}"
    )
}

/// Runs `cypher` and returns the `(arg, message)` of the refusal.
///
/// # Panics
///
/// When the query succeeds or fails with anything but `InvalidArgument`.
async fn refused(db: &Uni, cypher: &str) -> (String, String) {
    match db.session().query(cypher).await {
        Err(UniError::InvalidArgument { arg, message }) => (arg, message),
        Err(other) => panic!("{cypher}: expected InvalidArgument, got {other:?}"),
        Ok(r) => panic!("{cypher}: expected a refusal, got {} rows", r.len()),
    }
}

async fn name_of(db: &Uni, vid: &Value) -> Result<String> {
    let id = match vid {
        Value::Int(i) => *i,
        other => anyhow::bail!("node id must be an integer, got {other:?}"),
    };
    let r = db
        .session()
        .query(&format!(
            "MATCH (n:N) WHERE id(n) = {id} RETURN n.name AS name"
        ))
        .await?;
    Ok(r.rows()[0].get::<String>("name")?)
}

/// `(source name, target name) -> distance` for every APSP row.
async fn apsp(db: &Uni, graph_ref: &str, config: &str) -> Result<Vec<(String, String, Value)>> {
    let r = db
        .session()
        .query(&format!(
            "CALL uni.algo.allPairsShortestPath({graph_ref}, {config}) \
             YIELD sourceNodeId, targetNodeId, distance \
             RETURN sourceNodeId, targetNodeId, distance"
        ))
        .await?;
    let mut out = Vec::new();
    for row in r.rows() {
        let s = name_of(db, row.value("sourceNodeId").unwrap()).await?;
        let t = name_of(db, row.value("targetNodeId").unwrap()).await?;
        out.push((s, t, row.value("distance").cloned().unwrap_or(Value::Null)));
    }
    out.sort_by(|x, y| (&x.0, &x.1).cmp(&(&y.0, &y.1)));
    Ok(out)
}

async fn vid_of(db: &Uni, name: &str) -> Result<i64> {
    let r = db
        .session()
        .query(&format!(
            "MATCH (n:N {{name: '{name}'}}) RETURN id(n) AS id"
        ))
        .await?;
    Ok(r.rows()[0].get::<i64>("id")?)
}

async fn max_flow(db: &Uni, graph_ref: &str, config: &str) -> Result<f64> {
    let r = db
        .session()
        .query(&format!(
            "CALL uni.algo.maxFlow({graph_ref}, {config}) YIELD maxFlow RETURN maxFlow"
        ))
        .await?;
    Ok(r.rows()[0].get::<f64>("maxFlow")?)
}

#[tokio::test]
async fn label_propagation_write_refused() -> Result<()> {
    let db = open().await?;
    let (arg, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.labelPropagation({NATIVE}, {{write: true}}) \
             YIELD nodeId, communityId RETURN nodeId, communityId"
        ),
    )
    .await;
    assert_eq!(arg, "uni.algo.labelPropagation");
    assert!(message.contains("'write'"), "{message}");
    assert!(message.contains("read-only"), "{message}");
    assert!(message.contains("SET n."), "{message}");

    // The positional form documented in the Cypher guide still runs, and
    // `seed` now follows `maxIterations` directly.
    let r = db
        .session()
        .query(
            "CALL uni.algo.labelPropagation(['N'], ['E'], 10, 7) \
             YIELD nodeId, communityId RETURN nodeId, communityId",
        )
        .await?;
    assert_eq!(r.len(), 3);
    Ok(())
}

#[tokio::test]
async fn label_propagation_write_property_refused() -> Result<()> {
    let db = open().await?;
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.labelPropagation({NATIVE}, {{writeProperty: 'community'}}) \
             YIELD nodeId, communityId RETURN nodeId, communityId"
        ),
    )
    .await;
    assert!(message.contains("'writeProperty'"), "{message}");
    assert!(message.contains("read-only"), "{message}");
    Ok(())
}

#[tokio::test]
async fn algo_unknown_config_key_refused() -> Result<()> {
    let db = open().await?;
    let (arg, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.pageRank({NATIVE}, {{dampingFactr: 0.5}}) \
             YIELD nodeId, score RETURN nodeId, score"
        ),
    )
    .await;
    assert_eq!(arg, "uni.algo.pageRank");
    assert!(message.contains("'dampingFactr'"), "{message}");
    assert!(
        message.contains("dampingFactor"),
        "lists accepted keys: {message}"
    );
    // An algorithm with no options refuses every key.
    let (_, message) = refused(
        &db,
        &format!("CALL uni.algo.scc({NATIVE}, {{limit: 3}}) YIELD nodeId RETURN nodeId"),
    )
    .await;
    assert!(message.contains("'limit'"), "{message}");
    Ok(())
}

#[tokio::test]
async fn algo_unknown_graph_ref_key_refused() -> Result<()> {
    let db = open().await?;
    // Native: `relTypes` is not `edgeTypes`.
    let (_, message) = refused(
        &db,
        "CALL uni.algo.pageRank({nodeLabels: ['N'], relTypes: ['E']}, {}) \
         YIELD nodeId, score RETURN nodeId, score",
    )
    .await;
    assert!(message.contains("'relTypes'"), "{message}");
    assert!(message.contains("edgeTypes"), "{message}");
    // Cypher: a Native key on a Cypher graphRef.
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.pageRank({}, {{}}) YIELD nodeId, score RETURN nodeId, score",
            cypher_ref(None, ", weightProperty: 'w'")
        ),
    )
    .await;
    assert!(message.contains("'weightProperty'"), "{message}");
    // Named.
    let (_, message) = refused(
        &db,
        "CALL uni.algo.pageRank({name: 'g', includeReverse: true}, {}) \
         YIELD nodeId, score RETURN nodeId, score",
    )
    .await;
    assert!(message.contains("'includeReverse'"), "{message}");
    // `uni.graph.project` reads the same graphRef map.
    let (_, message) = refused(
        &db,
        "CALL uni.graph.project('g', {nodeLabels: ['N'], relTypes: ['E']}, {}) \
         YIELD name RETURN name",
    )
    .await;
    assert!(message.contains("'relTypes'"), "{message}");
    Ok(())
}

#[tokio::test]
async fn graph_project_config_key_refused() -> Result<()> {
    let db = open().await?;
    let (arg, message) = refused(
        &db,
        &format!(
            "CALL uni.graph.project('g', {NATIVE}, {{readConcurrency: 4}}) YIELD name RETURN name"
        ),
    )
    .await;
    assert_eq!(arg, "uni.graph.project");
    assert!(message.contains("'readConcurrency'"), "{message}");
    Ok(())
}

#[tokio::test]
async fn algo_native_include_reverse_contradiction_refused() -> Result<()> {
    let db = open().await?;
    // pageRank pulls scores through in-edges: without them every score is the
    // teleport share.
    let (_, message) = refused(
        &db,
        "CALL uni.algo.pageRank({nodeLabels: ['N'], edgeTypes: ['E'], includeReverse: false}, {}) \
         YIELD nodeId, score RETURN nodeId, score",
    )
    .await;
    assert!(message.contains("'includeReverse'"), "{message}");
    // dijkstra reads out-edges only.
    let a = vid_of(&db, "a").await?;
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.dijkstra({{nodeLabels: ['N'], edgeTypes: ['E'], includeReverse: true}}, \
             {{startNode: {a}}}) YIELD nodeId, distance RETURN nodeId, distance"
        ),
    )
    .await;
    assert!(message.contains("'includeReverse'"), "{message}");
    // degreeCentrality derives it from `direction`.
    let (_, message) = refused(
        &db,
        "CALL uni.algo.degreeCentrality({nodeLabels: ['N'], edgeTypes: ['E'], includeReverse: false}, \
         {direction: 'INCOMING'}) YIELD nodeId, score RETURN nodeId, score",
    )
    .await;
    assert!(message.contains("direction"), "{message}");
    // A value that matches is accepted.
    let r = db
        .session()
        .query(
            "CALL uni.algo.pageRank({nodeLabels: ['N'], edgeTypes: ['E'], includeReverse: true}, {}) \
             YIELD nodeId, score RETURN nodeId, score",
        )
        .await?;
    assert_eq!(r.len(), 3);
    Ok(())
}

#[tokio::test]
async fn algo_cypher_and_named_projection_without_reverse_refused() -> Result<()> {
    let db = open().await?;
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.pageRank({}, {{}}) YIELD nodeId, score RETURN nodeId, score",
            cypher_ref(None, ", includeReverse: false")
        ),
    )
    .await;
    assert!(message.contains("'includeReverse'"), "{message}");

    db.session()
        .query(
            "CALL uni.graph.project('fwd', {nodeLabels: ['N'], edgeTypes: ['E'], includeReverse: false}, {}) \
             YIELD name RETURN name",
        )
        .await?;
    let (_, message) = refused(
        &db,
        "CALL uni.algo.pageRank({name: 'fwd'}, {}) YIELD nodeId, score RETURN nodeId, score",
    )
    .await;
    assert!(message.contains("includeReverse"), "{message}");
    Ok(())
}

#[tokio::test]
async fn algo_graph_ref_weight_on_unweighted_algo_refused() -> Result<()> {
    let db = open().await?;
    let (_, message) = refused(
        &db,
        "CALL uni.algo.louvain({nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}, {}) \
         YIELD nodeId, communityId RETURN nodeId, communityId",
    )
    .await;
    assert!(message.contains("'weightProperty'"), "{message}");
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.louvain({}, {{}}) YIELD nodeId, communityId RETURN nodeId, communityId",
            cypher_ref(Some("w"), "")
        ),
    )
    .await;
    assert!(message.contains("'weightColumn'"), "{message}");
    Ok(())
}

#[tokio::test]
async fn apsp_native_weight_matches_cypher_weight() -> Result<()> {
    let db = open().await?;
    let unweighted = apsp(&db, NATIVE, "{}").await?;
    let native = apsp(
        &db,
        "{nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}",
        "{}",
    )
    .await?;
    let native_arg = apsp(&db, NATIVE, "{weightProperty: 'w'}").await?;
    let cypher = apsp(&db, &cypher_ref(Some("w"), ""), "{}").await?;

    let a_to_c = |rows: &[(String, String, Value)]| {
        rows.iter()
            .find(|(s, t, _)| s == "a" && t == "c")
            .map(|(_, _, d)| d.clone())
    };
    assert_eq!(
        a_to_c(&unweighted),
        Some(Value::Float(1.0)),
        "{unweighted:?}"
    );
    assert_eq!(a_to_c(&native), Some(Value::Float(2.0)), "{native:?}");
    assert_eq!(native, cypher);
    assert_eq!(native, native_arg);
    Ok(())
}

#[tokio::test]
async fn max_flow_graph_ref_weight_maps_to_capacity() -> Result<()> {
    let db = open().await?;
    let (a, c) = (vid_of(&db, "a").await?, vid_of(&db, "c").await?);
    let terminals = format!("sourceNode: {a}, sinkNode: {c}");
    let by_arg = max_flow(
        &db,
        NATIVE,
        &format!("{{{terminals}, capacityProperty: 'cap'}}"),
    )
    .await?;
    let by_ref = max_flow(
        &db,
        "{nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'cap'}",
        &format!("{{{terminals}}}"),
    )
    .await?;
    let by_cypher = max_flow(
        &db,
        &cypher_ref(Some("cap"), ""),
        &format!("{{{terminals}}}"),
    )
    .await?;
    assert!((by_arg - 7.0).abs() < 1e-9, "{by_arg}");
    assert!((by_ref - by_arg).abs() < 1e-9, "{by_ref} vs {by_arg}");
    assert!((by_cypher - by_arg).abs() < 1e-9, "{by_cypher} vs {by_arg}");
    // A required argument that is missing is named.
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.maxFlow({NATIVE}, {{sourceNode: {a}}}) YIELD maxFlow RETURN maxFlow"
        ),
    )
    .await;
    assert!(message.contains("'sinkNode'"), "{message}");
    Ok(())
}

#[tokio::test]
async fn graph_ref_weight_and_config_weight_must_agree() -> Result<()> {
    let db = open().await?;
    let (_, message) = refused(
        &db,
        "CALL uni.algo.allPairsShortestPath({nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}, \
         {weightProperty: 'cap'}) YIELD distance RETURN distance",
    )
    .await;
    assert!(message.contains("'weightProperty'"), "{message}");
    // With a Cypher graphRef the weight comes from the edge query's column.
    let (_, message) = refused(
        &db,
        &format!(
            "CALL uni.algo.allPairsShortestPath({}, {{weightProperty: 'w'}}) \
             YIELD distance RETURN distance",
            cypher_ref(None, "")
        ),
    )
    .await;
    assert!(message.contains("weightColumn"), "{message}");
    // A Named projection carries the weights it was built with.
    db.session()
        .query(&format!(
            "CALL uni.graph.project('g', {NATIVE}, {{}}) YIELD name RETURN name"
        ))
        .await?;
    let (_, message) = refused(
        &db,
        "CALL uni.algo.allPairsShortestPath({name: 'g'}, {weightProperty: 'w'}) \
         YIELD distance RETURN distance",
    )
    .await;
    assert!(message.contains("uni.graph.project"), "{message}");
    Ok(())
}

#[tokio::test]
async fn algo_negative_or_mistyped_int_refused() -> Result<()> {
    let db = open().await?;
    let a = vid_of(&db, "a").await?;
    let c = vid_of(&db, "c").await?;
    for (call, key) in [
        ("kCore({g}, {k: -1}) YIELD nodeId", "k"),
        (
            "eigenvectorCentrality({g}, {maxIterations: -5}) YIELD nodeId",
            "maxIterations",
        ),
        (
            "katzCentrality({g}, {maxIterations: -5}) YIELD nodeId",
            "maxIterations",
        ),
        ("randomWalk({g}, {walkLength: -1}) YIELD path", "walkLength"),
        (
            "randomWalk({g}, {walksPerNode: -1}) YIELD path",
            "walksPerNode",
        ),
        ("randomWalk({g}, {seed: -1}) YIELD path", "seed"),
        (
            "betweenness({g}, {samplingSize: -1}) YIELD nodeId",
            "samplingSize",
        ),
        ("labelPropagation({g}, {seed: -1}) YIELD nodeId", "seed"),
        ("elementaryCircuits({g}, {limit: -1}) YIELD cycle", "limit"),
        ("maximalCliques({g}, {minSize: -1}) YIELD clique", "minSize"),
        ("nodeSimilarity({g}, {topK: -1}) YIELD node1", "topK"),
        ("kCore({g}, {k: 1.5}) YIELD nodeId", "k"),
        ("kCore({g}, {k: 'two'}) YIELD nodeId", "k"),
        (
            "pageRank({g}, {maxIterations: -1}) YIELD nodeId",
            "maxIterations",
        ),
    ] {
        let cypher = format!("CALL uni.algo.{} RETURN 1", call.replace("{g}", NATIVE));
        let (arg, message) = refused(&db, &cypher).await;
        assert!(arg.starts_with("uni.algo."), "{cypher}: {arg}");
        assert!(message.contains(&format!("'{key}'")), "{cypher}: {message}");
    }
    let cypher = format!(
        "CALL uni.algo.kShortestPaths({NATIVE}, {{startNode: {a}, endNode: {c}, k: -2}}) \
         YIELD path RETURN path"
    );
    let (_, message) = refused(&db, &cypher).await;
    assert!(message.contains("'k'"), "{message}");
    // `null` keeps its "unset" meaning.
    let r = db
        .session()
        .query(&format!(
            "CALL uni.algo.kCore({NATIVE}, {{k: null}}) YIELD nodeId RETURN nodeId"
        ))
        .await?;
    assert_eq!(r.len(), 3);
    // Setting a later argument leaves an earlier null-default one unset
    // (`startNodes` before `seed`) instead of refusing its `null`.
    let r = db
        .session()
        .query(&format!(
            "CALL uni.algo.randomWalk({NATIVE}, {{seed: 5}}) YIELD path RETURN path"
        ))
        .await?;
    assert_eq!(r.len(), 3);
    Ok(())
}

#[tokio::test]
async fn weight_reading_algorithms_take_a_native_weight() -> Result<()> {
    let db = open().await?;
    // harmonicCentrality and randomWalk read projection weights; the Native
    // graphRef weight used to be dropped while the Cypher one was honoured.
    for proc in ["harmonicCentrality", "randomWalk"] {
        let (yields, ret) = if proc == "randomWalk" {
            ("path", "path")
        } else {
            ("nodeId, centrality", "nodeId, centrality ORDER BY nodeId")
        };
        let run = |graph_ref: String| {
            let db = &db;
            async move {
                db.session()
                    .query(&format!(
                        "CALL uni.algo.{proc}({graph_ref}, {{}}) YIELD {yields} RETURN {ret}"
                    ))
                    .await
            }
        };
        let native =
            run("{nodeLabels: ['N'], edgeTypes: ['E'], weightProperty: 'w'}".into()).await?;
        let cypher = run(cypher_ref(Some("w"), "")).await?;
        if proc == "harmonicCentrality" {
            let scores = |r: &uni_db::QueryResult| -> Vec<Value> {
                r.rows()
                    .iter()
                    .map(|row| row.value("centrality").cloned().unwrap())
                    .collect()
            };
            assert_eq!(scores(&native), scores(&cypher), "{proc}");
        } else {
            assert_eq!(native.len(), cypher.len(), "{proc}");
        }
    }
    Ok(())
}

/// An argument of the wrong type, a missing argument or one too many is the
/// caller's mistake: `InvalidArgument` naming the procedure and the argument,
/// as a mistyped config key is.
#[tokio::test]
async fn algo_signature_argument_errors_are_invalid_argument() -> Result<()> {
    let db = open().await?;
    let a = vid_of(&db, "a").await?;
    let c = vid_of(&db, "c").await?;
    for (cypher, procedure, needle) in [
        (
            format!(
                "CALL uni.algo.pageRank({NATIVE}, {{dampingFactor: 'high'}}) YIELD nodeId RETURN 1"
            ),
            "uni.algo.pageRank",
            "dampingFactor",
        ),
        (
            format!("CALL uni.algo.shortestPath({a}, {c}, 'E') YIELD length RETURN length"),
            "uni.algo.shortestPath",
            "relationshipTypes",
        ),
        (
            format!("CALL uni.algo.shortestPath({a}, {c}) YIELD length RETURN length"),
            "uni.algo.shortestPath",
            "at least 3",
        ),
    ] {
        let (arg, message) = refused(&db, &cypher).await;
        assert_eq!(arg, procedure, "{cypher}: {message}");
        assert!(message.contains(needle), "{cypher}: {message}");
    }
    Ok(())
}
