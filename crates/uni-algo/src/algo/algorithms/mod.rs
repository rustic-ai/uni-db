// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Core algorithm trait and common utilities.

use crate::algo::GraphProjection;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use uni_common::core::id::Vid;

/// Unweighted single-source BFS over the outbound CSR.
///
/// Returns a `dist` vector of length `graph.vertex_count()` where
/// `dist[v]` is the number of hops from `source` to slot `v`, or `-1`
/// if `v` is unreachable. The source itself has distance `0`.
///
/// This is the shared building block for the unweighted centrality and
/// all-pairs algorithms (closeness, harmonic, betweenness samples,
/// all-pairs shortest path) which previously each hand-rolled the same
/// queue/visited bookkeeping with subtly different conventions.
pub(crate) fn bfs_levels(graph: &GraphProjection, source: u32) -> Vec<i32> {
    let n = graph.vertex_count();
    let mut dist = vec![-1; n];
    let mut q = VecDeque::with_capacity(n);

    dist[source as usize] = 0;
    q.push_back(source);

    while let Some(u) = q.pop_front() {
        let dist_u = dist[u as usize];
        for &v in graph.out_neighbors(u) {
            if dist[v as usize] == -1 {
                dist[v as usize] = dist_u + 1;
                q.push_back(v);
            }
        }
    }

    dist
}

/// Shortest weighted distances from any source, over weights of either sign.
///
/// Dijkstra's search is right only over non-negative weights. When the
/// projection has a negative one, every vertex gets a potential (Johnson's
/// method): `weight + potential[from] - potential[to]` is never negative and
/// has the same shortest paths, so one relaxation of the whole graph serves
/// the search from every source.
pub(crate) struct Distances<'g> {
    graph: &'g GraphProjection,
    /// `None` when no weight is negative.
    potentials: Option<Vec<f64>>,
}

impl<'g> Distances<'g> {
    /// Prepares the searches over `graph`.
    ///
    /// # Errors
    ///
    /// Fails if a cycle has a negative sum: going round it once more is always
    /// shorter, so the vertices it reaches have no shortest distance.
    pub(crate) fn new(graph: &'g GraphProjection) -> Result<Self, NegativeCycleError> {
        let potentials = match require_non_negative_weights(graph) {
            Ok(()) => None,
            Err(_) => Some(potentials(graph)?),
        };
        Ok(Self { graph, potentials })
    }

    /// Prepares the searches over `graph`, for a caller that is undefined for
    /// a negative weight.
    ///
    /// # Errors
    ///
    /// Fails if an edge weight is negative.
    pub(crate) fn over_non_negative(
        graph: &'g GraphProjection,
    ) -> Result<Self, NegativeWeightError> {
        require_non_negative_weights(graph)?;
        Ok(Self {
            graph,
            potentials: None,
        })
    }

    /// The distance from `source` to every slot, `f64::INFINITY` where there
    /// is no path. Edges have weight 1 when the projection carries no weights.
    pub(crate) fn search_from(&self, source: u32) -> Vec<f64> {
        self.search(source, |_, _| {})
    }

    /// A shortest path from `source` to `target`, both included; `None` if
    /// there is none.
    pub(crate) fn path(&self, source: u32, target: u32) -> Option<Vec<u32>> {
        let mut before = vec![source; self.graph.vertex_count()];
        let dist = self.search(source, |u, v| before[v as usize] = u);
        if dist[target as usize].is_infinite() {
            return None;
        }
        let mut path = vec![target];
        let mut at = target;
        while at != source {
            at = before[at as usize];
            path.push(at);
        }
        path.reverse();
        Some(path)
    }

    /// Searches from `source` and calls `shorter(u, v)` for each edge from `u`
    /// that ends a shorter path to `v` than any before.
    ///
    /// No reduced weight is negative, so a vertex that was visited gets no
    /// shorter path: the last `u` for each `v` was visited before `v`, and
    /// following them back ends at `source`.
    fn search(&self, source: u32, mut shorter: impl FnMut(u32, u32)) -> Vec<f64> {
        let graph = self.graph;
        let mut dist = vec![f64::INFINITY; graph.vertex_count()];
        let mut heap = BinaryHeap::new();

        dist[source as usize] = 0.0;
        heap.push(Reverse((0.0f64.to_bits(), source)));

        while let Some(Reverse((d_bits, u))) = heap.pop() {
            let d = f64::from_bits(d_bits);
            if d > dist[u as usize] {
                continue;
            }
            for (i, &v) in graph.out_neighbors(u).iter().enumerate() {
                let mut weight = if graph.has_weights() {
                    graph.out_weight(u, i)
                } else {
                    1.0
                };
                if let Some(p) = &self.potentials {
                    // Rounding may leave a tiny negative rest.
                    weight = (weight + p[u as usize] - p[v as usize]).max(0.0);
                }
                let new_dist = d + weight;
                if new_dist < dist[v as usize] {
                    dist[v as usize] = new_dist;
                    shorter(u, v);
                    heap.push(Reverse((new_dist.to_bits(), v)));
                }
            }
        }

        if let Some(p) = &self.potentials {
            for (d, to) in dist.iter_mut().zip(p) {
                *d += to - p[source as usize];
            }
        }
        dist
    }
}

/// Whether `candidate` is shorter than `current` by more than rounding, for a
/// path whose last edge weighs `weight`.
///
/// The weights of a cycle such as 0.1, 0.2 and -0.3 sum to zero, but not as
/// floats. Compared exactly, going round it would seem to shorten the path a
/// little each time.
pub(crate) fn shortens(candidate: f64, current: f64, weight: f64) -> bool {
    const ROUNDING: f64 = 1e-12;
    current.is_infinite() && candidate < current
        || current - candidate > ROUNDING * (current.abs() + weight.abs())
}

/// The potential of every slot: its distance from a virtual vertex with an
/// edge of weight 0 to each (Bellman-Ford, `O(V * E)` at worst).
fn potentials(graph: &GraphProjection) -> Result<Vec<f64>, NegativeCycleError> {
    let n = graph.vertex_count();
    let mut p = vec![0.0; n];
    // Without a negative cycle a shortest path has at most `n` edges, the one
    // from the virtual vertex included, so round `n` changes nothing.
    for _ in 0..n {
        let mut changed = false;
        for u in 0..n as u32 {
            for (i, &v) in graph.out_neighbors(u).iter().enumerate() {
                let through_u = p[u as usize] + graph.out_weight(u, i);
                if shortens(through_u, p[v as usize], graph.out_weight(u, i)) {
                    p[v as usize] = through_u;
                    changed = true;
                }
            }
        }
        if !changed {
            return Ok(p);
        }
    }
    Err(NegativeCycleError)
}

/// Runs one level of a depth-first recursion, growing the stack when it is
/// nearly used up.
///
/// The recursion depth of these algorithms is a path length in the caller's
/// graph, so no thread stack is large enough for it. Every function that
/// recurses once per vertex wraps its body in this.
pub(crate) fn on_growing_stack<R>(level: impl FnOnce() -> R) -> R {
    stacker::maybe_grow(64 * 1024, 1024 * 1024, level)
}

/// An edge weight is negative, and the algorithm is undefined for it.
///
/// Dijkstra-style searches settle a vertex at its first visit, which is right
/// only while no later edge can shorten a path; a capacity or a transition
/// probability below zero has no meaning at all. `BellmanFord` computes
/// distances over negative weights.
#[derive(Debug, Clone, PartialEq)]
pub struct NegativeWeightError {
    source: Vid,
    target: Vid,
    weight: f64,
}

impl NegativeWeightError {
    /// The vertex the edge leaves.
    #[must_use]
    pub fn source_vid(&self) -> Vid {
        self.source
    }

    /// The vertex the edge enters.
    #[must_use]
    pub fn target_vid(&self) -> Vid {
        self.target
    }

    /// The refused weight.
    #[must_use]
    pub fn weight(&self) -> f64 {
        self.weight
    }
}

impl std::fmt::Display for NegativeWeightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the edge from node {} to node {} has the negative value {}",
            self.source, self.target, self.weight
        )
    }
}

impl std::error::Error for NegativeWeightError {}

/// A cycle's edge weights have a negative sum, so there is no shortest path.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NegativeCycleError;

impl std::fmt::Display for NegativeCycleError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the graph has a cycle of negative weight, on which no path is shortest")
    }
}

impl std::error::Error for NegativeCycleError {}

/// Refuses a projection with a negative edge weight.
///
/// # Errors
///
/// Returns the first negative edge in slot order.
pub(crate) fn require_non_negative_weights(
    graph: &GraphProjection,
) -> Result<(), NegativeWeightError> {
    if !graph.has_weights() {
        return Ok(());
    }
    for u in 0..graph.vertex_count() as u32 {
        for (i, &v) in graph.out_neighbors(u).iter().enumerate() {
            let weight = graph.out_weight(u, i);
            if weight < 0.0 {
                return Err(NegativeWeightError {
                    source: graph.to_vid(u),
                    target: graph.to_vid(v),
                    weight,
                });
            }
        }
    }
    Ok(())
}

/// Core trait for all graph algorithms.
pub trait Algorithm: Send + Sync {
    /// Algorithm parameters.
    type Config: Default + Clone + Send + 'static;
    /// Result type.
    type Result: Send + 'static;

    /// Algorithm identifier.
    fn name() -> &'static str;

    /// Execute algorithm on a projection.
    fn run(graph: &GraphProjection, config: Self::Config) -> Self::Result;

    /// Whether this algorithm requires reverse edges.
    fn needs_reverse() -> bool {
        false
    }

    /// Whether this algorithm requires edge weights.
    fn needs_weights() -> bool {
        false
    }
}

mod pagerank;
pub use pagerank::{PageRank, PageRankConfig, PageRankResult};

mod wcc;
pub use wcc::{Wcc, WccConfig, WccResult};

mod dijkstra;
pub use dijkstra::{Dijkstra, DijkstraConfig, DijkstraError, DijkstraResult};

mod louvain;
pub use louvain::{Louvain, LouvainConfig, LouvainResult};

mod label_propagation;
pub use label_propagation::{LabelPropagation, LabelPropagationConfig, LabelPropagationResult};

mod betweenness;
pub use betweenness::{Betweenness, BetweennessConfig, BetweennessResult};

mod node_similarity;
pub use node_similarity::{
    NodeSimilarity, NodeSimilarityConfig, NodeSimilarityResult, SimilarityMetric,
};

mod closeness;
pub use closeness::{Closeness, ClosenessConfig, ClosenessResult};

mod triangle_count;
pub use triangle_count::{TriangleCount, TriangleCountConfig, TriangleCountResult};

mod kcore;
pub use kcore::{KCore, KCoreConfig, KCoreResult};

mod random_walk;
pub use random_walk::{RandomWalk, RandomWalkConfig, RandomWalkResult};

mod apsp;
pub use apsp::{AllPairsShortestPath, AllPairsShortestPathConfig, AllPairsShortestPathResult};

mod scc;
pub use scc::{Scc, SccConfig, SccResult};

mod topological_sort;
pub use topological_sort::{TopologicalSort, TopologicalSortConfig, TopologicalSortResult};

mod cycle_detection;
pub use cycle_detection::{CycleDetection, CycleDetectionConfig, CycleDetectionResult};

mod bipartite_check;
pub use bipartite_check::{BipartiteCheck, BipartiteCheckConfig, BipartiteCheckResult};

mod bridges;
pub use bridges::{Bridges, BridgesConfig, BridgesResult};

mod articulation_points;
pub use articulation_points::{
    ArticulationPoints, ArticulationPointsConfig, ArticulationPointsResult,
};

mod astar;
pub use astar::{AStar, AStarConfig, AStarResult};

mod bidirectional_dijkstra;
pub use bidirectional_dijkstra::{
    BidirectionalDijkstra, BidirectionalDijkstraConfig, BidirectionalDijkstraResult,
};

mod bellman_ford;
pub use bellman_ford::{BellmanFord, BellmanFordConfig, BellmanFordResult};

mod k_shortest_paths;
pub use k_shortest_paths::{KShortestPaths, KShortestPathsConfig, KShortestPathsResult};

mod mst;
pub use mst::{MinimumSpanningTree, MstConfig, MstResult};

mod max_matching;
pub use max_matching::{MaximumMatching, MaximumMatchingConfig, MaximumMatchingResult};

/// Residual-graph construction shared by the max-flow algorithms below.
mod residual;

mod dinic;
pub use dinic::{Dinic, DinicConfig, DinicResult};

mod ford_fulkerson;
pub use ford_fulkerson::{FordFulkerson, FordFulkersonConfig, FordFulkersonResult};

mod graph_metrics;
pub use graph_metrics::{
    Diameter, DiameterResult, GraphMetrics, GraphMetricsConfig, GraphMetricsResult,
};

mod degree_centrality;
pub use degree_centrality::{
    DegreeCentrality, DegreeCentralityConfig, DegreeCentralityResult, DegreeDirection,
};

mod harmonic_centrality;
pub use harmonic_centrality::{
    HarmonicCentrality, HarmonicCentralityConfig, HarmonicCentralityResult,
};

mod eigenvector_centrality;
pub use eigenvector_centrality::{
    EigenvectorCentrality, EigenvectorCentralityConfig, EigenvectorCentralityResult,
};

mod katz_centrality;
pub use katz_centrality::{KatzCentrality, KatzCentralityConfig, KatzCentralityResult};

mod maximal_cliques;
pub use maximal_cliques::{MaximalCliques, MaximalCliquesConfig, MaximalCliquesResult};

mod all_simple_paths;
pub use all_simple_paths::{AllSimplePaths, AllSimplePathsConfig, AllSimplePathsResult};

mod elementary_circuits;
pub use elementary_circuits::{
    ElementaryCircuits, ElementaryCircuitsConfig, ElementaryCircuitsResult,
};

mod graph_coloring;
pub use graph_coloring::{GraphColoring, GraphColoringConfig, GraphColoringResult};
