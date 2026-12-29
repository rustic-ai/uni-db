// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Louvain Community Detection Algorithm.

use crate::algo::GraphProjection;
use crate::algo::algorithms::Algorithm;
use crate::algo::interrupt::checkpoint;
use crate::algo::notices::unsettled;
use std::collections::HashMap;
use uni_common::core::id::Vid;

pub struct Louvain;

#[derive(Debug, Clone)]
pub struct LouvainConfig {
    pub resolution: f64,
    pub max_iterations: usize,
    pub min_modularity_gain: f64,
}

impl Default for LouvainConfig {
    fn default() -> Self {
        Self {
            resolution: 1.0,
            max_iterations: 10,
            min_modularity_gain: 1e-4,
        }
    }
}

pub struct LouvainResult {
    pub communities: Vec<(Vid, u64)>,
    pub modularity: f64,
    pub community_count: usize,
}

impl Algorithm for Louvain {
    type Config = LouvainConfig;
    type Result = LouvainResult;

    fn name() -> &'static str {
        "louvain"
    }

    fn run(graph: &GraphProjection, config: Self::Config) -> Self::Result {
        let n = graph.vertex_count();
        if n == 0 {
            return LouvainResult {
                communities: Vec::new(),
                modularity: 0.0,
                community_count: 0,
            };
        }

        // Initialize: each node in its own community
        let mut community: Vec<u32> = (0..n as u32).collect();

        // The graph is read as undirected. `m` is the number of its edges: every
        // edge adds 1 to the degree of each end, a self-loop 2 to its one node.
        // Without the reverse side, the projection is taken to list each edge in
        // both directions.
        let mut m: f64 = 0.0;
        let mut node_weights = vec![0.0; n];
        for v in 0..n as u32 {
            let mut deg = graph.out_degree(v) as f64;
            if graph.has_reverse() {
                deg += graph.in_degree(v) as f64;
            }
            m += deg;
            node_weights[v as usize] = deg;
        }
        m /= 2.0;

        if m == 0.0 {
            return LouvainResult {
                communities: community
                    .into_iter()
                    .enumerate()
                    .map(|(i, c)| (graph.to_vid(i as u32), c as u64))
                    .collect(),
                modularity: 0.0,
                community_count: n,
            };
        }

        // Track community total weights (Sigma_tot)
        let mut community_weights = node_weights.clone();

        let mut settled = false;
        for _ in 0..config.max_iterations {
            checkpoint();
            let mut improved = false;

            // Phase 1: Local moves
            for v in 0..n as u32 {
                let v_idx = v as usize;
                let current_comm = community[v_idx];
                let v_weight = node_weights[v_idx];

                // Find neighbor communities and weights to them (k_i,in)
                let mut neighbor_comm_weights: HashMap<u32, f64> = HashMap::new();
                // A self-loop is inside whatever community `v` is in, so it
                // decides nothing; counted here, it held `v` where it was.
                for &u in graph.out_neighbors(v).iter().filter(|&&u| u != v) {
                    let u_comm = community[u as usize];
                    *neighbor_comm_weights.entry(u_comm).or_insert(0.0) += 1.0;
                }
                if graph.has_reverse() {
                    for &u in graph.in_neighbors(v).iter().filter(|&&u| u != v) {
                        let u_comm = community[u as usize];
                        *neighbor_comm_weights.entry(u_comm).or_insert(0.0) += 1.0;
                    }
                }

                let mut best_comm = current_comm;

                // Remove v from current community
                community_weights[current_comm as usize] -= v_weight;

                // Baseline: the gain of returning v to its OWN community. A move
                // is only worthwhile if it beats staying put, so we score moves
                // by the delta relative to this baseline. Seeding the best score
                // at a bare `0.0` (the old code) ignored the current community
                // entirely: it could relocate v to a community that scored
                // positive in absolute terms yet WORSE than where v already was,
                // and could strand v in a negative-gain community when a strictly
                // better (still-negative-absolute) move existed. (review H16c)
                let current_k_i_in = neighbor_comm_weights
                    .get(&current_comm)
                    .copied()
                    .unwrap_or(0.0);
                let current_gain = current_k_i_in
                    - (community_weights[current_comm as usize] * v_weight * config.resolution)
                        / (2.0 * m);

                // Iterate candidate communities in a deterministic (community-id)
                // order so HashMap iteration-seed differences cannot flip an
                // otherwise-tied best-community choice. This keeps the detected
                // partition reproducible across runs.
                let mut candidates: Vec<(u32, f64)> = neighbor_comm_weights
                    .iter()
                    .map(|(&c, &w)| (c, w))
                    .collect();
                candidates.sort_unstable_by_key(|&(c, _)| c);

                // Best improvement over staying put. A move must strictly improve
                // modularity (delta > 0) to be considered at all.
                let mut best_delta = 0.0;

                for &(target_comm, k_i_in) in &candidates {
                    if target_comm == current_comm {
                        continue;
                    }
                    let target_comm_weight = community_weights[target_comm as usize];

                    // Modularity gain of inserting v into `target_comm`:
                    // delta_Q = (1/2m) * (k_i,in - (Sigma_tot * k_i) / m)
                    let gain =
                        k_i_in - (target_comm_weight * v_weight * config.resolution) / (2.0 * m);
                    let delta = gain - current_gain;

                    if delta > best_delta {
                        best_delta = delta;
                        best_comm = target_comm;
                    }
                }

                if best_delta > config.min_modularity_gain && best_comm != current_comm {
                    community[v_idx] = best_comm;
                    improved = true;
                }

                // Add v to best community
                community_weights[community[v_idx] as usize] += v_weight;
            }

            if !improved {
                settled = true;
                break;
            }
        }
        if !settled {
            // It ends when no node moves.
            unsettled(config.max_iterations, 1.0);
        }

        // Final modularity calculation
        let q = compute_modularity(graph, &community, config.resolution);

        // Map back to VIDs and renumber communities
        let mut comm_map: HashMap<u32, u64> = HashMap::new();
        let mut next_id = 0u64;
        let mut results = Vec::with_capacity(n);
        for (i, &comm) in community.iter().enumerate() {
            let id = *comm_map.entry(comm).or_insert_with(|| {
                let val = next_id;
                next_id += 1;
                val
            });
            results.push((graph.to_vid(i as u32), id));
        }

        LouvainResult {
            communities: results,
            modularity: q,
            community_count: comm_map.len(),
        }
    }
}

/// The modularity of a partition of the graph, read as undirected.
///
/// `Q = Σ_c [ L_c / E − resolution · (D_c / 2E)² ]` over the `E` outbound edges,
/// where `L_c` is the number with both ends in community `c` and `D_c` the number
/// of ends in it. The outbound edges are every edge once, or each of them twice
/// for a projection that lists both directions, which cancels out. The number of
/// edges `Louvain::run` works with is not used: it differs by the factor 2
/// between projections with and without the reverse side.
fn compute_modularity(graph: &GraphProjection, community: &[u32], resolution: f64) -> f64 {
    let n = graph.vertex_count();
    let edges = graph.edge_count() as f64;
    // By community, which is the slot of one of the vertices.
    let mut inside = vec![0u64; n];
    let mut ends = vec![0u64; n];
    for v in 0..n as u32 {
        let v_comm = community[v as usize];
        for &u in graph.out_neighbors(v) {
            let u_comm = community[u as usize];
            ends[v_comm as usize] += 1;
            ends[u_comm as usize] += 1;
            if u_comm == v_comm {
                inside[v_comm as usize] += 1;
            }
        }
    }
    inside
        .iter()
        .zip(&ends)
        .map(|(&inside, &ends)| {
            let share = ends as f64 / (2.0 * edges);
            inside as f64 / edges - resolution * share * share
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::test_utils::build_test_graph;

    /// Regression: `compute_modularity` mis-scales directed degree vs internal.
    ///
    /// Two triangles {0,1,2} and {3,4,5} joined by the single bridge edge 2-3,
    /// represented as 7 single-direction edges. The natural
    /// 2-community partition has correct undirected modularity `Q = 0.3571`
    /// (M = 7, internal = 3 per community, D_c = 7 per community).
    // Rust guideline compliant
    #[test]
    fn test_louvain_modularity_scaling() {
        // Two triangles plus a bridge, each undirected edge written once.
        // Triangle A: 0-1, 1-2, 0-2 ; Triangle B: 3-4, 4-5, 3-5 ; bridge 2-3.
        let vids = (0..6).map(Vid::from).collect::<Vec<_>>();
        let edges = vec![
            (Vid::from(0), Vid::from(1)),
            (Vid::from(1), Vid::from(2)),
            (Vid::from(0), Vid::from(2)),
            (Vid::from(3), Vid::from(4)),
            (Vid::from(4), Vid::from(5)),
            (Vid::from(3), Vid::from(5)),
            (Vid::from(2), Vid::from(3)),
        ];

        let graph = build_test_graph(vids, edges);

        // Natural 2-community partition: {0,1,2} -> 0, {3,4,5} -> 1.
        let community: Vec<u32> = vec![0, 0, 0, 1, 1, 1];

        let q = compute_modularity(&graph, &community, 1.0);

        // Correct undirected modularity for this partition is 0.3571.
        assert!(
            (q - 0.3571).abs() < 1e-3,
            "modularity should be ~0.3571, got {q}"
        );
    }

    /// H16c: the baseline-aware local move must recover the optimal two-community
    /// partition of the two-triangle/bridge graph (each triangle its own
    /// community), reaching the natural-partition modularity (~0.357 > 0). The
    /// old seed-at-0.0 move scored candidates without ever scoring the current
    /// community as a baseline, so it could strand a node or make a move worse
    /// than staying — landing on a lower-modularity partition.
    #[test]
    fn local_move_recovers_optimal_communities() {
        let vids = (0..6).map(Vid::from).collect::<Vec<_>>();
        // Undirected two-triangle/bridge graph: each edge written in BOTH
        // directions so the no-reverse projection sees a symmetric structure
        // (out-degree captures every neighbor). Single-direction edges would
        // skew the gain (the projection has no reverse adjacency).
        let undirected = [(0u64, 1u64), (1, 2), (0, 2), (3, 4), (4, 5), (3, 5), (2, 3)];
        let mut edges = Vec::new();
        for (a, b) in undirected {
            edges.push((Vid::from(a), Vid::from(b)));
            edges.push((Vid::from(b), Vid::from(a)));
        }
        let graph = build_test_graph(vids, edges);

        let result = Louvain::run(&graph, LouvainConfig::default());
        let comm: HashMap<u64, u64> = result
            .communities
            .iter()
            .map(|(v, c)| (v.as_u64(), *c))
            .collect();

        // Each triangle ends in one community; the two triangles are distinct.
        assert_eq!(comm[&0], comm[&1]);
        assert_eq!(comm[&1], comm[&2]);
        assert_eq!(comm[&3], comm[&4]);
        assert_eq!(comm[&4], comm[&5]);
        assert_ne!(comm[&0], comm[&3], "the two triangles must not be merged");
        assert_eq!(result.community_count, 2);
        assert!(
            result.modularity > 0.3,
            "should reach the natural-partition modularity, got {}",
            result.modularity
        );
    }
}
