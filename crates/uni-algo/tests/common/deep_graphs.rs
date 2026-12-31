// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Depth-first algorithms over graphs far deeper than a thread's stack.
//!
//! A stack overflow aborts the process, so each case runs in a child process.

// Rust guideline compliant

use std::process::Stdio;

use uni_algo::algo::algorithms::{Algorithm, MaximalCliques, MaximalCliquesConfig};
use uni_algo::algo::algorithms::{
    AllSimplePaths, AllSimplePathsConfig, ArticulationPoints, ArticulationPointsConfig, Bridges,
    BridgesConfig, CycleDetection, CycleDetectionConfig, Dinic, DinicConfig, ElementaryCircuits,
    ElementaryCircuitsConfig, MaximumMatching, MaximumMatchingConfig, Scc, SccConfig,
};
use uni_common::core::id::Vid;

use super::build_projection;

const CHILD_ENV: &str = "UNI_TEST_CHILD";
const N: u64 = 100_000;

/// This binary, to run the test `name` alone, for 150 seconds at most.
///
/// Where there is no shell the test runner's own limit has to do.
fn alone(name: &str) -> std::process::Command {
    let exe = std::env::current_exe().expect("current exe");
    if cfg!(not(unix)) {
        let mut command = std::process::Command::new(exe);
        command.args(["--exact", name, "--nocapture"]);
        return command;
    }
    let mut command = std::process::Command::new("sh");
    command
        .arg("-c")
        .arg("ulimit -c 0; exec timeout 150 \"$0\" --exact \"$1\" --nocapture")
        .arg(exe)
        .arg(name);
    command
}

/// Runs `body` in a child process running only the test `name`.
fn in_child(name: &str, body: impl FnOnce()) {
    if std::env::var_os(CHILD_ENV).is_some() {
        return body();
    }
    let out = alone(&format!("deep_graphs::{name}"))
        .env(CHILD_ENV, "1")
        .stdin(Stdio::null())
        .output()
        .expect("spawn child");
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("running 1 test"),
        "child ran nothing: {stdout}"
    );
    let err = String::from_utf8_lossy(&out.stderr);
    let tail = &err[err.floor_char_boundary(err.len().saturating_sub(400))..];
    assert!(out.status.success(), "{name}: {}: {tail}", out.status);
}

/// `0 -> 1 -> .. -> n-1`, and back to 0 when `closed`.
fn chain(n: u64, closed: bool) -> uni_algo::algo::GraphProjection {
    let nodes: Vec<u64> = (0..n).collect();
    let mut edges: Vec<(u64, u64, f64)> = (1..n).map(|i| (i - 1, i, 1.0)).collect();
    if closed {
        edges.push((n - 1, 0, 1.0));
    }
    build_projection(&nodes, &edges, false, true)
}

#[test]
fn scc() {
    in_child("scc", || {
        let open = Scc::run(&chain(N, false), SccConfig::default());
        assert_eq!(open.component_count as u64, N);
        let ring = Scc::run(&chain(N, true), SccConfig::default());
        assert_eq!(ring.component_count, 1);
    });
}

#[test]
fn bridges() {
    in_child("bridges", || {
        let open = Bridges::run(&chain(N, false), BridgesConfig::default());
        assert_eq!(open.bridges.len() as u64, N - 1);
        let ring = Bridges::run(&chain(N, true), BridgesConfig::default());
        assert!(ring.bridges.is_empty());
    });
}

#[test]
fn articulation_points() {
    in_child("articulation_points", || {
        let open = ArticulationPoints::run(&chain(N, false), ArticulationPointsConfig::default());
        assert_eq!(open.points.len() as u64, N - 2);
        let ring = ArticulationPoints::run(&chain(N, true), ArticulationPointsConfig::default());
        assert!(ring.points.is_empty());
    });
}

#[test]
fn cycle_detection() {
    in_child("cycle_detection", || {
        let open = CycleDetection::run(&chain(N, false), CycleDetectionConfig::default());
        assert!(!open.has_cycle);
        let ring = CycleDetection::run(&chain(N, true), CycleDetectionConfig::default());
        assert_eq!(ring.cycle_nodes.len() as u64, N + 1);
    });
}

#[test]
fn max_flow() {
    in_child("max_flow", || {
        let config = DinicConfig {
            source: Vid::from(0),
            sink: Vid::from(N - 1),
        };
        let result = Dinic::run(&chain(N, false), config).expect("no negative capacity");
        assert_eq!(result.max_flow, 1.0);
        assert_eq!(result.flow_edges as u64, N - 1);
    });
}

/// `u_i` (id `i`) reaches `v_i` and `v_{i+1}` (id `N + 1 + i`), and the last
/// `u` only `v_0`: the greedy first phase pairs `u_i` with `v_i`, so the last
/// `u` needs an augmenting path through every other pair.
#[test]
fn max_matching() {
    in_child("max_matching", || {
        let v = |i: u64| N + 1 + i;
        let nodes: Vec<u64> = (0..2 * N + 2).collect();
        let mut edges: Vec<(u64, u64, f64)> = (0..N)
            .flat_map(|i| [(i, v(i), 1.0), (i, v(i + 1), 1.0)])
            .collect();
        edges.push((N, v(0), 1.0));
        let graph = build_projection(&nodes, &edges, false, true);
        let result = MaximumMatching::run(&graph, MaximumMatchingConfig::default())
            .expect("the graph is bipartite");
        assert_eq!(result.match_count as u64, N + 1);
    });
}

/// A search that finds no augmenting path is linear in the graph.
///
/// `r` (free) leads into a ladder of matched pairs with two ways from each
/// rung to the next and no free vertex at its end: 2^60 paths, all dead. The
/// other component has a longer augmenting path, so the phase that finds it
/// searches the whole ladder too.
#[test]
fn max_matching_searches_a_dead_end_once() {
    in_child("max_matching_searches_a_dead_end_once", || {
        const RUNGS: u64 = 60;
        const LONG: u64 = 2 * RUNGS;
        let mut next = 0;
        let mut take = |n: u64| {
            next += n;
            next - n
        };
        // Every `u` before every `v`, and `r` after the other `u`, so that
        // the first phase pairs each `u` with the first `v` it lists.
        let (u, w) = (take(2 * RUNGS), take(LONG + 1));
        let r = take(1);
        let (v, x) = (take(2 * RUNGS), take(LONG + 1));
        let mut edges = Vec::new();
        for i in 0..RUNGS {
            for side in 0..2 {
                let from = u + 2 * i + side;
                edges.push((from, v + 2 * i + side, 1.0));
                if i + 1 < RUNGS {
                    edges.push((from, v + 2 * (i + 1), 1.0));
                    edges.push((from, v + 2 * (i + 1) + 1, 1.0));
                }
            }
        }
        edges.extend([(r, v, 1.0), (r, v + 1, 1.0)]);
        for i in 0..LONG {
            edges.extend([(w + i, x + i, 1.0), (w + i, x + i + 1, 1.0)]);
        }
        edges.push((w + LONG, x, 1.0));
        let nodes: Vec<u64> = (0..x + LONG + 1).collect();
        let graph = build_projection(&nodes, &edges, false, true);
        let result = MaximumMatching::run(&graph, MaximumMatchingConfig::default())
            .expect("the graph is bipartite");
        assert_eq!(result.match_count as u64, 2 * RUNGS + LONG + 1);
    });
}

#[test]
fn all_simple_paths() {
    in_child("all_simple_paths", || {
        let config = AllSimplePathsConfig {
            source: Vid::from(0),
            target: Vid::from(N - 1),
            max_depth: N as usize,
            ..Default::default()
        };
        let result = AllSimplePaths::run(&chain(N, false), config);
        assert_eq!(result.paths.len(), 1);
        assert_eq!(result.paths[0].len() as u64, N);
    });
}

#[test]
fn elementary_circuits() {
    in_child("elementary_circuits", || {
        let config = ElementaryCircuitsConfig {
            max_length: N as usize,
            limit: 1,
            ..Default::default()
        };
        let result = ElementaryCircuits::run(&chain(N, true), config);
        assert_eq!(result.cycles.len(), 1);
        assert_eq!(result.cycles[0].len() as u64, N);
    });
}

/// The recursion of a clique search is as deep as the largest clique. Reaching
/// an overflow needs a clique whose edges alone take gigabytes, so this only
/// pins the answer on a clique of ordinary size.
#[test]
fn maximal_cliques() {
    let nodes: Vec<u64> = (0..60).collect();
    let edges: Vec<(u64, u64, f64)> = (0..60)
        .flat_map(|i| (i + 1..60).map(move |j| (i, j, 1.0)))
        .collect();
    let graph = build_projection(&nodes, &edges, false, true);
    let result = MaximalCliques::run(&graph, MaximalCliquesConfig::default());
    assert_eq!(result.cliques.len(), 1);
    assert_eq!(result.cliques[0].len(), 60);
}
