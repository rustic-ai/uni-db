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
        let n = graph.vertex_count();
        if n == 0 {
            return Ok(GraphMetricsResult {
                diameter: 0.0,
                radius: 0.0,
                eccentricities: Vec::new(),
                center: Vec::new(),
                periphery: Vec::new(),
            });
        }

        // Compute eccentricity for all nodes in parallel
        let search = Distances::new(graph)?;
        let eccentricities: Vec<f64> = (0..n)
            .into_par_iter()
            .map(|i| compute_eccentricity(&search, i as u32))
            .collect();

        // Filter out INFINITY (disconnected components)
        // Usually metrics are defined for connected component or max of components.
        // If graph is disconnected, eccentricity is technically infinity?
        // Standard definition usually considers the connected component or returns infinity.
        // For practical purposes, let's ignore unreachable nodes (or max reachable distance).
        // Convention: Eccentricity is max distance to any *reachable* node? No, standard is max distance.
        // If not connected, diameter is infinity.
        // Let's stick to max reachable distance (or 0 if isolated) to avoid infinity messing up stats?
        // Or better: Max distance in the component of v.

        let valid_eccs: Vec<f64> = eccentricities
            .iter()
            .copied()
            .filter(|&e| e < f64::INFINITY)
            .collect();

        if valid_eccs.is_empty() {
            return Ok(GraphMetricsResult {
                diameter: 0.0,
                radius: 0.0,
                eccentricities: Vec::new(),
                center: Vec::new(),
                periphery: Vec::new(),
            });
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

        Ok(GraphMetricsResult {
            diameter,
            radius,
            eccentricities: ecc_mapped,
            center,
            periphery,
        })
    }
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
}
