// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Harmonic Centrality Algorithm.
//!
//! A variant of Closeness Centrality that deals with infinite distances by summing
//! the inverse of distances: H(u) = sum(1 / d(u, v)) for v != u.
//! Uses BFS (unweighted) or Dijkstra (weighted) from every node.

use crate::algo::GraphProjection;
use crate::algo::algorithms::{Algorithm, Distances, NegativeWeightError};
use rayon::prelude::*;
use uni_common::core::id::Vid;

pub struct HarmonicCentrality;

#[derive(Debug, Clone, Default)]
pub struct HarmonicCentralityConfig {}

pub struct HarmonicCentralityResult {
    pub scores: Vec<(Vid, f64)>,
}

impl Algorithm for HarmonicCentrality {
    type Config = HarmonicCentralityConfig;
    /// An error when an edge weight is negative.
    type Result = Result<HarmonicCentralityResult, NegativeWeightError>;

    fn name() -> &'static str {
        "harmonic_centrality"
    }

    fn run(graph: &GraphProjection, _config: Self::Config) -> Self::Result {
        // A distance of zero or less has no reciprocal to add.
        let search = Distances::over_non_negative(graph)?;
        let n = graph.vertex_count();
        if n == 0 {
            return Ok(HarmonicCentralityResult { scores: Vec::new() });
        }

        let scores: Vec<(Vid, f64)> = (0..n)
            .into_par_iter()
            .map(|i| {
                let score = compute_harmonic_score(&search, i as u32);
                (graph.to_vid(i as u32), score)
            })
            .collect();

        Ok(HarmonicCentralityResult { scores })
    }
}

fn compute_harmonic_score(search: &Distances<'_>, start: u32) -> f64 {
    let dist = search.search_from(start);

    // Harmonic centrality: sum of 1/d(start, v) over all reachable
    // v != start. Unreachable nodes (INFINITY) and the source itself
    // (distance 0) contribute nothing.
    // Folded from +0.0: `Iterator::sum` over `f64` starts from -0.0, so a node
    // that reaches nothing scored -0.0.
    dist.into_iter()
        .filter(|d| d.is_finite() && *d > 0.0)
        .map(|d| 1.0 / d)
        .fold(0.0, |acc, x| acc + x)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::test_utils::build_test_graph;

    #[test]
    fn test_harmonic_centrality_simple() {
        // 0 -> 1 -> 2
        // H(0) = 1/1 + 1/2 = 1.5
        // H(1) = 1/1 = 1.0
        // H(2) = 0
        let vids = vec![Vid::from(0), Vid::from(1), Vid::from(2)];
        let edges = vec![(Vid::from(0), Vid::from(1)), (Vid::from(1), Vid::from(2))];
        let graph = build_test_graph(vids, edges);

        let result = HarmonicCentrality::run(&graph, HarmonicCentralityConfig::default())
            .expect("no negative weight");
        let map: std::collections::HashMap<_, _> = result.scores.into_iter().collect();

        assert!((map[&Vid::from(0)] - 1.5).abs() < 1e-6);
        assert!((map[&Vid::from(1)] - 1.0).abs() < 1e-6);
        assert!((map[&Vid::from(2)] - 0.0).abs() < 1e-6);
    }

    #[test]
    fn a_node_that_reaches_nothing_scores_positive_zero() {
        // 0 -> 1: node 1 reaches nothing, and an isolated node 2 neither.
        let vids = vec![Vid::from(0), Vid::from(1), Vid::from(2)];
        let edges = vec![(Vid::from(0), Vid::from(1))];
        let graph = build_test_graph(vids, edges);

        let result = HarmonicCentrality::run(&graph, HarmonicCentralityConfig::default())
            .expect("no negative weight");
        let map: std::collections::HashMap<_, _> = result.scores.into_iter().collect();

        for vid in [Vid::from(1), Vid::from(2)] {
            assert_eq!(
                map[&vid].to_bits(),
                0.0f64.to_bits(),
                "score of {vid:?} is {:?}, not +0.0",
                map[&vid]
            );
        }
    }
}
