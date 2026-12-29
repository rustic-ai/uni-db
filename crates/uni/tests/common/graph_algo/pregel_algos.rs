// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! End-to-end tests for the first-party Pregel programs (`uni.algo.pagerank`,
//! `uni.algo.sssp`), authored on top of the public `GraphView`.
//!
//! Exercises the vertex-centric executor through real `CALL` queries — the same
//! provider-dispatch + `HostQuery` path the reachability provider uses.

use std::collections::HashMap;
use std::time::Duration;

use uni_db::{DataType, Uni};

/// Build a directed graph and return `(vid_a, vid_b, vid_c, vid_d)`.
///
/// Edges: `A→B`, `A→C`, `B→C`, `C→B`, `D→C`. Node `C` has the most inbound
/// links, so PageRank must rank it highest.
async fn build_graph(db: &Uni) -> anyhow::Result<[i64; 4]> {
    db.schema()
        .label("Page")
        .property("name", DataType::String)
        .done()
        .edge_type("LINK", &["Page"], &["Page"])
        .done()
        .apply()
        .await?;

    let session = db.session();
    let tx = session.tx().await?;
    for name in ["A", "B", "C", "D"] {
        tx.execute(&format!("CREATE (:Page {{name: '{name}'}})"))
            .await?;
    }
    for (from, to) in [("A", "B"), ("A", "C"), ("B", "C"), ("C", "B"), ("D", "C")] {
        tx.execute(&format!(
            "MATCH (a:Page {{name: '{from}'}}), (b:Page {{name: '{to}'}}) CREATE (a)-[:LINK]->(b)"
        ))
        .await?;
    }
    tx.commit().await?;

    let mut vids = [0_i64; 4];
    for (i, name) in ["A", "B", "C", "D"].iter().enumerate() {
        let res = session
            .query(&format!(
                "MATCH (p:Page {{name: '{name}'}}) RETURN id(p) AS vid"
            ))
            .await?;
        vids[i] = res.rows()[0].get::<i64>("vid")?;
    }
    Ok(vids)
}

#[tokio::test]
async fn pagerank_ranks_most_linked_highest() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let [_a, _b, vid_c, _d] = build_graph(&db).await?;

    let res = db
        .session()
        .query(
            "CALL uni.algo.pagerank({nodeLabels: ['Page'], edgeTypes: ['LINK']}) \
             YIELD nodeId, rank RETURN nodeId, rank",
        )
        .await?;
    let rows = res.rows();
    assert_eq!(rows.len(), 4, "one rank row per page");

    // C has the most inbound links (from A, B, D) → highest rank.
    let top = rows
        .iter()
        .max_by(|x, y| {
            x.get::<f64>("rank")
                .unwrap_or(0.0)
                .partial_cmp(&y.get::<f64>("rank").unwrap_or(0.0))
                .unwrap()
        })
        .unwrap();
    assert_eq!(
        top.get::<i64>("nodeId")?,
        vid_c,
        "C (most inbound) must rank first: {rows:?}"
    );

    // Ranks are a probability-like distribution; all positive and finite.
    for r in rows {
        let rank = r.get::<f64>("rank")?;
        assert!(
            rank > 0.0 && rank.is_finite(),
            "rank must be positive: {rank}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn sssp_computes_hop_distances_from_source() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let [vid_a, vid_b, vid_c, vid_d] = build_graph(&db).await?;

    let query = format!(
        "CALL uni.algo.sssp({vid_a}, {{nodeLabels: ['Page'], edgeTypes: ['LINK']}}) \
         YIELD nodeId, distance RETURN nodeId, distance"
    );
    let res = db.session().query(&query).await?;

    let dist = |vid: i64| -> f64 {
        res.rows()
            .iter()
            .find(|r| r.get::<i64>("nodeId").ok() == Some(vid))
            .and_then(|r| r.get::<f64>("distance").ok())
            .unwrap_or(f64::NAN)
    };

    // A→B and A→C are one hop; B and C reachable at distance 1. D is not
    // reachable from A → +inf.
    assert_eq!(dist(vid_a), 0.0, "source at distance 0");
    assert_eq!(dist(vid_b), 1.0, "A→B one hop");
    assert_eq!(dist(vid_c), 1.0, "A→C one hop");
    assert!(dist(vid_d).is_infinite(), "D unreachable from A");
    Ok(())
}

#[tokio::test]
async fn expand_respects_depth_direction_and_min_level() -> anyhow::Result<()> {
    // Edges: A→B, A→C, B→C, C→B, D→C.
    let db = Uni::in_memory().build().await?;
    let [vid_a, _b, _c, vid_d] = build_graph(&db).await?;
    let session = db.session();

    // Outbound, maxLevel 1: reach A@0, B@1, C@1 (D is not reachable outbound).
    let res = session
        .query(&format!(
            "CALL uni.path.expand({vid_a}, \
             {{edgeTypes: ['LINK'], direction: 'out', maxLevel: 1}}) \
             YIELD nodeId, level RETURN nodeId, level"
        ))
        .await?;
    assert_eq!(
        res.rows().len(),
        3,
        "A reaches {{A@0, B@1, C@1}} within depth 1"
    );
    assert!(
        res.rows()
            .iter()
            .all(|r| r.get::<i64>("level").unwrap() <= 1),
        "no row exceeds maxLevel 1"
    );
    assert!(
        !res.rows()
            .iter()
            .any(|r| r.get::<i64>("nodeId").unwrap() == vid_d),
        "D is unreachable outbound from A"
    );

    // minLevel 1 excludes the source (level 0).
    let res_min = session
        .query(&format!(
            "CALL uni.path.expand({vid_a}, \
             {{edgeTypes: ['LINK'], direction: 'out', minLevel: 1, maxLevel: 1}}) \
             YIELD nodeId, level RETURN nodeId, level"
        ))
        .await?;
    assert_eq!(res_min.rows().len(), 2, "minLevel 1 drops the source A@0");
    assert!(
        res_min
            .rows()
            .iter()
            .all(|r| r.get::<i64>("level").unwrap() == 1),
        "only level-1 rows remain"
    );

    // Both directions, depth 2: reaches D via C's inbound edge (D→C).
    let res_both = session
        .query(&format!(
            "CALL uni.path.expand({vid_a}, \
             {{edgeTypes: ['LINK'], direction: 'both', maxLevel: 2}}) \
             YIELD nodeId, level RETURN nodeId, level"
        ))
        .await?;
    assert!(
        res_both
            .rows()
            .iter()
            .any(|r| r.get::<i64>("nodeId").unwrap() == vid_d),
        "both-direction expansion reaches D through C's inbound edge"
    );
    Ok(())
}

/// The config map of every first-party provider is read through `OptionMap`:
/// a mistyped value, a key the provider does not read (PageRank here is
/// unweighted, so `weightProperty`), or a non-map config is refused with
/// `UniError::InvalidArgument` naming the procedure. Before, unknown keys were
/// dropped and bad values fell back to defaults (a bad `direction` became
/// `out`, a bare-string `nodeLabels` projected the whole graph).
#[tokio::test]
async fn provider_config_keys_are_honoured_or_refused() -> anyhow::Result<()> {
    let db = Uni::in_memory().build().await?;
    let [vid_a, ..] = build_graph(&db).await?;
    let session = db.session();
    let scope = "nodeLabels: ['Page'], edgeTypes: ['LINK']";
    for (cypher, procedure, needle) in [
        (
            format!(
                "CALL uni.path.expand({vid_a}, {{{scope}, direction: 'up'}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.path.expand",
            "direction",
        ),
        (
            format!(
                "CALL uni.path.expand({vid_a}, {{{scope}, maxLevel: 'two'}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.path.expand",
            "maxLevel",
        ),
        (
            format!(
                "CALL uni.path.expand({vid_a}, {{{scope}, minLevel: 3, maxLevel: 1}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.path.expand",
            "minLevel",
        ),
        (
            format!(
                "CALL uni.algo.reachability({vid_a}, {{{scope}, revrese: true}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.reachability",
            "revrese",
        ),
        (
            format!(
                "CALL uni.algo.reachability({vid_a}, {{nodeLabels: 7}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.reachability",
            "nodeLabels",
        ),
        (
            format!(
                "CALL uni.algo.pagerank({{{scope}, weightProperty: 'w'}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.pagerank",
            "weightProperty",
        ),
        (
            format!(
                "CALL uni.algo.pagerank({{{scope}, damping: 'high'}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.pagerank",
            "damping",
        ),
        (
            format!(
                "CALL uni.algo.sssp({vid_a}, {{{scope}, weightProperty: 3}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.sssp",
            "weightProperty",
        ),
        (
            format!(
                "CALL uni.algo.gcwalks([{vid_a}], 2, 1, 1.0, 1.0, 7, {{{scope}, includeReverse: true}}) YIELD nodeId RETURN nodeId"
            ),
            "uni.algo.gcwalks",
            "includeReverse",
        ),
        (
            format!(
                "CALL uni.algo.gcoverlap('count', 'adjacent', 0, {{{scope}, weightProperty: 'w'}}) YIELD srcId RETURN srcId"
            ),
            "uni.algo.gcoverlap",
            "weightProperty",
        ),
    ] {
        match session.query(&cypher).await {
            Err(uni_db::UniError::InvalidArgument { arg, message }) => {
                assert_eq!(arg, procedure, "{cypher}: {message}");
                assert!(message.contains(needle), "{cypher}: {message}");
            }
            Err(other) => panic!("{cypher}: expected InvalidArgument, got {other:?}"),
            Ok(r) => panic!("{cypher}: expected a refusal, got {} rows", r.len()),
        }
    }
    // A single name scopes, as a one-element list does.
    let res = session
        .query(&format!(
            "CALL uni.algo.reachability({vid_a}, {{nodeLabels: 'Page', edgeTypes: 'LINK'}}) \
             YIELD nodeId RETURN nodeId"
        ))
        .await?;
    assert_eq!(res.rows().len(), 3, "A reaches A, B, C");
    Ok(())
}

/// The graph of the nodes `0..n` with `edges`, and the id of each node.
pub(super) async fn load(n: usize, edges: &[(usize, usize)]) -> anyhow::Result<(Uni, Vec<i64>)> {
    let db = Uni::in_memory().build().await?;
    db.schema()
        .label("N")
        .edge_type("R", &["N"], &["N"])
        .apply()
        .await?;
    let tx = db.session().tx().await?;
    let vids = tx
        .bulk_insert_vertices("N", vec![HashMap::new(); n])
        .await?;
    let rows = edges
        .iter()
        .map(|&(a, b)| (vids[a], vids[b], HashMap::new()))
        .collect();
    tx.bulk_insert_edges("R", rows).await?;
    tx.commit().await?;
    let ids = vids
        .iter()
        .map(|vid| i64::try_from(vid.as_u64()))
        .collect::<Result<_, _>>()?;
    Ok((db, ids))
}

/// PageRank after `rounds` updates, from the definition: a walker follows an
/// edge with probability 0.85 and goes anywhere otherwise. From a node without
/// an edge it always goes anywhere.
fn ranks(n: usize, edges: &[(usize, usize)], rounds: usize) -> Vec<f64> {
    let leaving = |v: usize| edges.iter().filter(|e| e.0 == v).count();
    let mut rank = vec![1.0 / n as f64; n];
    for _ in 0..rounds {
        let stuck: f64 = (0..n).filter(|&v| leaving(v) == 0).map(|v| rank[v]).sum();
        let mut next = vec![(0.15 + 0.85 * stuck) / n as f64; n];
        for &(a, b) in edges {
            next[b] += 0.85 * rank[a] / leaving(a) as f64;
        }
        rank = next;
    }
    rank
}

/// The `column` of `call` for each node, in the order of `ids`.
async fn scores(db: &Uni, ids: &[i64], call: &str, column: &str) -> anyhow::Result<Vec<f64>> {
    let rows = db.session().query(call).await?;
    let mut by_id = HashMap::new();
    for row in rows.rows() {
        by_id.insert(row.get::<i64>("nodeId")?, row.get::<f64>(column)?);
    }
    assert_eq!(by_id.len(), ids.len(), "{call}: one row per node");
    Ok(ids.iter().map(|id| by_id[id]).collect())
}

/// `uni.algo.pagerank` and `uni.algo.pageRank` are one measure under two
/// names. The first forgot the rank of nodes without an outgoing edge, and did
/// one update less than it was asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_page_ranks_follow_the_definition() -> anyhow::Result<()> {
    let graphs: [(&str, usize, &[(usize, usize)]); 6] = [
        ("one node", 1, &[]),
        ("two nodes", 2, &[]),
        ("chain", 4, &[(0, 1), (1, 2), (2, 3)]),
        // Control: every node has an outgoing edge.
        (
            "ring and chord",
            4,
            &[(0, 1), (1, 2), (2, 3), (3, 0), (0, 2)],
        ),
        ("double edge and loop", 3, &[(0, 1), (0, 1), (0, 2), (1, 1)]),
        (
            "two parts and a sink",
            6,
            &[(0, 1), (1, 0), (1, 2), (3, 4), (4, 3), (4, 2)],
        ),
    ];
    let mut wrong = Vec::new();
    for (name, n, edges) in graphs {
        let (db, ids) = load(n, edges).await?;
        for rounds in [1, 2, 20, 500] {
            let want = ranks(n, edges, rounds);
            assert!((want.iter().sum::<f64>() - 1.0).abs() < 1e-9, "{want:?}");
            for (call, column) in [
                (
                    format!("CALL uni.algo.pageRank(['N'], ['R'], 0.85, {rounds}, 0.0)"),
                    "score",
                ),
                (
                    format!(
                        "CALL uni.algo.pagerank({{nodeLabels: ['N'], edgeTypes: ['R'], \
                         damping: 0.85, maxIterations: {rounds}}})"
                    ),
                    "rank",
                ),
            ] {
                let got = scores(&db, &ids, &call, column).await?;
                if got.iter().zip(&want).any(|(g, w)| (g - w).abs() > 1e-9) {
                    wrong.push(format!("{name}: {call}: {got:?}, expected {want:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// The ranks of a chain, worked out by hand: with `x` for the share of every
/// node, they are `x`, `1.85x`, `2.5725x` and `3.186625x`, and add up to 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_rank_of_a_chain() -> anyhow::Result<()> {
    let (db, ids) = load(4, &[(0, 1), (1, 2), (2, 3)]).await?;
    let x = 1.0 / (1.0 + 1.85 + 2.5725 + 3.186_625);
    let want = [x, 1.85 * x, 2.5725 * x, 3.186_625 * x];
    let call = "CALL uni.algo.pagerank({nodeLabels: ['N'], edgeTypes: ['R'], maxIterations: 500})";
    let got = scores(&db, &ids, call, "rank").await?;
    assert!(
        got.iter().zip(want).all(|(g, w)| (g - w).abs() < 1e-9),
        "{got:?}, expected {want:?}"
    );
    Ok(())
}

/// A shortest path may have as many edges as there are nodes, less one. The
/// search gave up after 10,000.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sssp_reaches_the_end_of_a_long_chain() -> anyhow::Result<()> {
    const N: usize = 10_002;
    let edges: Vec<_> = (1..N).map(|i| (i - 1, i)).collect();
    let (db, ids) = load(N, &edges).await?;
    let call = format!(
        "CALL uni.algo.sssp({}, {{nodeLabels: ['N'], edgeTypes: ['R']}}) \
         YIELD nodeId, distance RETURN nodeId, distance ORDER BY distance DESC LIMIT 1",
        ids[0]
    );
    let last = db
        .session()
        .query_with(&call)
        .timeout(Duration::from_secs(120))
        .fetch_all()
        .await?;
    let last = &last.rows()[0];
    assert_eq!(last.get::<i64>("nodeId")?, ids[N - 1]);
    assert_eq!(last.get::<f64>("distance")?, 10_001.0);
    Ok(())
}
