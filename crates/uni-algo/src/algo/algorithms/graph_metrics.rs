// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Graph Metrics Algorithm.
//!
//! Computes structural metrics:
//! - Eccentricity for each node
//! - Diameter (max eccentricity)
//! - Radius (min eccentricity)
//! - Center (nodes with min eccentricity)
//! - Periphery (nodes with max eccentricity)
//!
//! Uses BFS (unweighted) or Dijkstra (weighted) from every node.
//! Complexity: O(V * (V + E)) or O(V * (V + E) * log V).

use crate::algo::GraphProjection;
use crate::algo::algorithms::{Algorithm, Distances, NegativeCycleError};
use rayon::prelude::*;
use uni_common::core::id::Vid;

/// The eccentricities of all nodes and what follows from them.
pub struct GraphMetrics;

#[derive(Debug, Clone, Default)]
pub struct GraphMetricsConfig {}

pub struct GraphMetricsResult {
    pub diameter: f64,
    pub radius: f64,
    pub eccentricities: Vec<(Vid, f64)>,
    pub center: Vec<Vid>,
    pub periphery: Vec<Vid>,
}

impl Algorithm for GraphMetrics {
    type Config = GraphMetricsConfig;
    /// An error when a cycle has negative weight.
    type Result = Result<GraphMetricsResult, NegativeCycleError>;

    fn name() -> &'static str {
        "graph_metrics"
    }

    fn run(graph: &GraphProjection, _config: Self::Config) -> Self::Result {
        Ok(measure(graph, &Distances::new(graph)?))
    }
}

/// The metrics of `graph`, whose distances `search` finds.
fn measure(graph: &GraphProjection, search: &Distances<'_>) -> GraphMetricsResult {
    let n = graph.vertex_count();
    if n == 0 {
        return GraphMetricsResult {
            diameter: 0.0,
            radius: 0.0,
            eccentricities: Vec::new(),
            center: Vec::new(),
            periphery: Vec::new(),
        };
    }

    // Compute eccentricity for all nodes in parallel
    let eccentricities: Vec<f64> = (0..n)
        .into_par_iter()
        .map(|i| compute_eccentricity(search, i as u32))
        .collect();

    // Distances to vertices out of reach are left out, so each is finite unless a
    // weight is not.
    let valid_eccs: Vec<f64> = eccentricities
        .iter()
        .copied()
        .filter(|&e| e < f64::INFINITY)
        .collect();

    if valid_eccs.is_empty() {
        return GraphMetricsResult {
            diameter: 0.0,
            radius: 0.0,
            eccentricities: Vec::new(),
            center: Vec::new(),
            periphery: Vec::new(),
        };
    }

    let diameter = valid_eccs.iter().fold(0.0f64, |a, &b| a.max(b));
    let radius = valid_eccs.iter().fold(f64::INFINITY, |a, &b| a.min(b));

    let mut center = Vec::new();
    let mut periphery = Vec::new();
    let mut ecc_mapped = Vec::new();

    for (i, &ecc) in eccentricities.iter().enumerate() {
        if ecc < f64::INFINITY {
            ecc_mapped.push((graph.to_vid(i as u32), ecc));
            if (ecc - radius).abs() < 1e-9 {
                center.push(graph.to_vid(i as u32));
            }
            if (ecc - diameter).abs() < 1e-9 {
                periphery.push(graph.to_vid(i as u32));
            }
        }
    }

    GraphMetricsResult {
        diameter,
        radius,
        eccentricities: ecc_mapped,
        center,
        periphery,
    }
}

/// The longest of the shortest paths, and its length.
pub struct Diameter;

/// The answer of [`Diameter`].
#[derive(Clone, Debug)]
pub struct DiameterResult {
    /// The largest distance between two nodes with a path between them.
    pub diameter: f64,
    /// The nodes of a shortest path of that length, its ends included.
    ///
    /// Of several, it is one with the lowest first node, then the lowest last
    /// one. It is empty only for a graph without a node.
    pub path: Vec<Vid>,
}

impl Algorithm for Diameter {
    type Config = GraphMetricsConfig;
    /// An error when a cycle has negative weight.
    type Result = Result<DiameterResult, NegativeCycleError>;

    fn name() -> &'static str {
        "diameter"
    }

    fn run(graph: &GraphProjection, _config: Self::Config) -> Self::Result {
        let search = Distances::new(graph)?;
        let metrics = measure(graph, &search);
        let diameter = metrics.diameter;
        let first = metrics
            .eccentricities
            .iter()
            .filter(|&&(_, eccentricity)| eccentricity == diameter)
            .map(|&(vid, _)| vid)
            .min();
        let path = first
            .and_then(|vid| graph.to_slot(vid))
            .map(|start| longest_from(graph, &search, start, diameter))
            .unwrap_or_default();
        Ok(DiameterResult { diameter, path })
    }
}

/// A shortest path from `start` to a vertex at distance `length`.
fn longest_from(
    graph: &GraphProjection,
    search: &Distances<'_>,
    start: u32,
    length: f64,
) -> Vec<Vid> {
    // The start itself is at 0, whatever else is.
    let last = (length != 0.0)
        .then(|| {
            // The same search as the one that found `length`, so it finds it again.
            (0u32..)
                .zip(search.search_from(start))
                .filter(|&(_, distance)| distance == length)
                .min_by_key(|&(slot, _)| graph.to_vid(slot))
        })
        .flatten()
        .map_or(start, |(slot, _)| slot);
    let path = search.path(start, last).unwrap_or_default();
    path.into_iter().map(|slot| graph.to_vid(slot)).collect()
}

/// The largest distance from `start` to a vertex it reaches.
///
/// Unreachable vertices are left out, so a graph of several components has
/// finite metrics.
fn compute_eccentricity(search: &Distances<'_>, start: u32) -> f64 {
    search
        .search_from(start)
        .into_iter()
        .filter(|d| d.is_finite())
        .fold(0.0, f64::max)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::test_utils::build_test_graph;

    #[test]
    fn test_metrics_line() {
        // 0-1-2-3
        // Ecc: 0->3, 1->2, 2->2, 3->3
        // Radius: 2 (nodes 1, 2)
        // Diameter: 3
        // Center: 1, 2
        // Periphery: 0, 3

        let vids = (0..4).map(Vid::from).collect();
        // Undirected structure via bidirectional edges for testing metrics logic
        let edges = vec![
            (Vid::from(0), Vid::from(1)),
            (Vid::from(1), Vid::from(0)),
            (Vid::from(1), Vid::from(2)),
            (Vid::from(2), Vid::from(1)),
            (Vid::from(2), Vid::from(3)),
            (Vid::from(3), Vid::from(2)),
        ];
        let graph = build_test_graph(vids, edges);

        let result =
            GraphMetrics::run(&graph, GraphMetricsConfig::default()).expect("no negative cycle");

        assert_eq!(result.diameter, 3.0);
        assert_eq!(result.radius, 2.0);

        assert!(result.center.contains(&Vid::from(1)));
        assert!(result.center.contains(&Vid::from(2)));
        assert_eq!(result.center.len(), 2);

        assert!(result.periphery.contains(&Vid::from(0)));
        assert!(result.periphery.contains(&Vid::from(3)));
        assert_eq!(result.periphery.len(), 2);
    }

    fn diameter_of(edges: &[(u64, u64)], n: u64) -> (f64, Vec<u64>) {
        let edges = edges
            .iter()
            .map(|&(a, b)| (Vid::from(a), Vid::from(b)))
            .collect();
        let graph = build_test_graph((0..n).map(Vid::from).collect(), edges);
        let found = Diameter::run(&graph, GraphMetricsConfig {}).expect("no negative cycle");
        let path = found.path.iter().map(|vid| vid.as_u64()).collect();
        (found.diameter, path)
    }

    #[test]
    fn the_path_of_the_diameter_is_the_longest_shortest_one() {
        // A way of three edges with a shortcut from 1 to 3, and a part of its own.
        let edges = [(0, 1), (1, 2), (2, 3), (1, 3), (3, 4), (5, 6)];
        assert_eq!(diameter_of(&edges, 7), (3.0, vec![0, 1, 3, 4]));
        // Two of the same length: the lower ends.
        assert_eq!(
            diameter_of(&[(2, 3), (0, 1), (0, 2)], 4),
            (2.0, vec![0, 2, 3])
        );
        assert_eq!(diameter_of(&[(0, 1), (2, 1)], 3), (1.0, vec![0, 1]));
    }

    #[test]
    fn a_graph_without_edges_has_a_path_of_one_node() {
        assert_eq!(diameter_of(&[], 0), (0.0, vec![]));
        assert_eq!(diameter_of(&[], 3), (0.0, vec![0]));
        assert_eq!(diameter_of(&[(1, 1)], 3), (0.0, vec![0]));
    }
}
