// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What the weighted searches report for a target, a distance limit, parallel
//! edges and negative weights, on the Rust API.

// Rust guideline compliant

use uni_algo::algo::algorithms::{
    AStar, AStarConfig, Algorithm, AllPairsShortestPath, AllPairsShortestPathConfig, BellmanFord,
    BellmanFordConfig, BidirectionalDijkstra, BidirectionalDijkstraConfig, Diameter, Dijkstra,
    DijkstraConfig, Dinic, DinicConfig, FordFulkerson, FordFulkersonConfig, GraphMetrics,
    GraphMetricsConfig, HarmonicCentrality, HarmonicCentralityConfig, KShortestPaths,
    KShortestPathsConfig, NegativeWeightError, RandomWalk, RandomWalkConfig,
};
use uni_common::core::id::Vid;

use super::build_projection;

/// A search that settles a vertex at its first visit, a capacity and a
/// probability are undefined for a negative weight: it is refused, naming the
/// edge.
#[test]
fn negative_weights_are_refused() {
    let graph = build_projection(
        &[0, 1, 2],
        &[(0, 1, 2.0), (0, 2, 3.0), (2, 1, -2.0)],
        true,
        true,
    );
    let (source, target) = (Vid::from(0), Vid::from(1));
    let refusals: Vec<(&str, Option<NegativeWeightError>)> = vec![
        (
            "bidirectional",
            BidirectionalDijkstra::run(&graph, BidirectionalDijkstraConfig { source, target })
                .err(),
        ),
        (
            "k shortest paths",
            KShortestPaths::run(
                &graph,
                KShortestPathsConfig {
                    source,
                    target,
                    k: 1,
                },
            )
            .err(),
        ),
        (
            "astar",
            AStar::run(
                &graph,
                AStarConfig {
                    source,
                    target,
                    ..Default::default()
                },
            )
            .err(),
        ),
        (
            "harmonic",
            HarmonicCentrality::run(&graph, HarmonicCentralityConfig::default()).err(),
        ),
        (
            "dinic",
            Dinic::run(
                &graph,
                DinicConfig {
                    source,
                    sink: target,
                },
            )
            .err(),
        ),
        (
            "ford fulkerson",
            FordFulkerson::run(
                &graph,
                FordFulkersonConfig {
                    source,
                    sink: target,
                },
            )
            .err(),
        ),
        (
            "random walk",
            RandomWalk::run(&graph, RandomWalkConfig::default()).err(),
        ),
    ];
    for (name, refusal) in refusals {
        let e = refusal.unwrap_or_else(|| panic!("{name} accepted a negative weight"));
        assert_eq!(
            (e.source_vid(), e.target_vid(), e.weight()),
            (Vid::from(2), Vid::from(1), -2.0),
            "{name}"
        );
    }
}

/// All-pairs distances and eccentricities are defined for negative weights:
/// they agree with Bellman-Ford from each source, on random graphs whose
/// cycles never sum below zero.
#[test]
fn negative_weights_without_a_negative_cycle_are_computed() {
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    let mut negative = 0;
    for seed in 0..60 {
        let mut rng = StdRng::seed_from_u64(seed);
        let n: u64 = rng.random_range(2..12);
        let nodes: Vec<u64> = (0..n).collect();
        // `base + height[to] - height[from]` sums to the bases on a cycle. A
        // base of 0 gives cycles of weight 0, which floats sum to about 0.
        let height: Vec<f64> = (0..n).map(|_| rng.random_range(-3.0..3.0)).collect();
        let edges: Vec<(u64, u64, f64)> = (0..rng.random_range(0..4 * n))
            .map(|_| {
                let (s, t) = (rng.random_range(0..n), rng.random_range(0..n));
                let base = if rng.random_bool(0.5) {
                    0.0
                } else {
                    rng.random_range(0.0..2.0)
                };
                (s, t, base + height[t as usize] - height[s as usize])
            })
            .collect();
        negative += edges.iter().filter(|(_, _, w)| *w < 0.0).count();
        let graph = build_projection(&nodes, &edges, true, false);
        let all = AllPairsShortestPath::run(&graph, AllPairsShortestPathConfig)
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let metrics = GraphMetrics::run(&graph, GraphMetricsConfig::default())
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        let mut diameter = 0.0f64;
        for source in 0..n {
            let one = BellmanFord::run(
                &graph,
                BellmanFordConfig {
                    source: Vid::from(source),
                },
            );
            assert!(!one.has_negative_cycle, "seed {seed}");
            let mut want: Vec<(Vid, f64)> = one.distances;
            diameter = want.iter().fold(diameter, |a, (_, d)| a.max(*d));
            want.retain(|(v, _)| *v != Vid::from(source));
            let mut got: Vec<(Vid, f64)> = all
                .distances
                .iter()
                .filter(|(s, _, _)| *s == Vid::from(source))
                .map(|(_, t, d)| (*t, *d))
                .collect();
            want.sort_by_key(|(v, _)| *v);
            got.sort_by_key(|(v, _)| *v);
            assert_eq!(got.len(), want.len(), "seed {seed}, source {source}");
            for ((gv, gd), (wv, wd)) in got.iter().zip(&want) {
                assert!(
                    gv == wv && (gd - wd).abs() < 1e-9,
                    "seed {seed}, {source} to {gv}: {gd}, want {wv} at {wd}"
                );
            }
        }
        assert!((metrics.diameter - diameter).abs() < 1e-9, "seed {seed}");

        // The path has the length of the diameter, over the lightest edges.
        let longest = Diameter::run(&graph, GraphMetricsConfig::default())
            .unwrap_or_else(|e| panic!("seed {seed}: {e}"));
        assert!(!longest.path.is_empty(), "seed {seed}");
        let length: f64 = longest
            .path
            .windows(2)
            .map(|step| {
                edges
                    .iter()
                    .filter(|(s, t, _)| [Vid::from(*s), Vid::from(*t)] == step)
                    .map(|(_, _, w)| *w)
                    .min_by(f64::total_cmp)
                    .unwrap_or_else(|| panic!("seed {seed}: no edge {step:?}"))
            })
            .sum();
        assert!(
            (longest.diameter - diameter).abs() < 1e-9 && (length - diameter).abs() < 1e-9,
            "seed {seed}: {longest:?} has the length {length}, want {diameter}"
        );
    }
    assert!(negative > 100, "only {negative} negative weights generated");
}

/// On a negative cycle there is no shortest path to report.
#[test]
fn a_negative_cycle_is_refused() {
    let graph = build_projection(
        &[0, 1, 2],
        &[(0, 1, 1.0), (1, 2, -3.0), (2, 0, 1.0)],
        true,
        false,
    );
    assert!(AllPairsShortestPath::run(&graph, AllPairsShortestPathConfig).is_err());
    assert!(GraphMetrics::run(&graph, GraphMetricsConfig::default()).is_err());
    assert!(Diameter::run(&graph, GraphMetricsConfig::default()).is_err());
}

/// With a target the search stops early, so no other distance is final: only
/// the target is reported, and nothing when it is out of reach.
#[test]
fn dijkstra_reports_only_the_target_it_reached() {
    let graph = build_projection(
        &[0, 1, 2, 3],
        &[(0, 1, 1.0), (1, 2, 1.0), (0, 2, 5.0)],
        true,
        false,
    );
    let run = |target: u64, max_distance: Option<f64>| {
        let r = Dijkstra::run(
            &graph,
            DijkstraConfig {
                source: Vid::from(0),
                target: Some(Vid::from(target)),
                max_distance,
            },
        )
        .expect("no negative weight");
        (r.distances, r.path)
    };
    assert_eq!(
        run(2, None),
        (
            vec![(Vid::from(2), 2.0)],
            Some(vec![Vid::from(0), Vid::from(1), Vid::from(2)])
        )
    );
    assert_eq!(run(2, Some(2.0)), run(2, None), "the limit is inclusive");
    let none = (Vec::new(), None);
    assert_eq!(run(2, Some(1.5)), none, "past the limit");
    assert_eq!(run(3, None), none, "unreachable");
    assert_eq!(run(99, None), none, "not in the graph");
    assert_eq!(run(0, None).0, [(Vid::from(0), 0.0)], "the source itself");
}

/// The cost of a path is the sum of its cheapest parallel edges, also for the
/// part of a later path that is taken over from an earlier one.
#[test]
fn k_shortest_paths_cost_the_cheapest_parallel_edge() {
    // Two edges 0 -> 1, the dearer one first; then 1 -> 3 directly or via 2.
    let graph = build_projection(
        &[0, 1, 2, 3],
        &[
            (0, 1, 10.0),
            (0, 1, 1.0),
            (1, 3, 1.0),
            (1, 2, 1.0),
            (2, 3, 1.0),
        ],
        true,
        false,
    );
    let result = KShortestPaths::run(
        &graph,
        KShortestPathsConfig {
            source: Vid::from(0),
            target: Vid::from(3),
            k: 2,
        },
    )
    .expect("no negative weight");
    let costs: Vec<f64> = result.paths.iter().map(|(_, cost)| *cost).collect();
    assert_eq!(costs, [2.0, 3.0]);
}
