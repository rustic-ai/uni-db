// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Node Similarity Algorithm.

use crate::algo::GraphProjection;
use crate::algo::algorithms::Algorithm;
use crate::algo::projection::Side;
use rayon::prelude::*;
use rustc_hash::FxHashMap;
use uni_common::core::id::Vid;

pub struct NodeSimilarity;

#[derive(Debug, Clone)]
pub struct NodeSimilarityConfig {
    pub similarity_metric: SimilarityMetric,
    pub similarity_cutoff: f64,
    pub top_k: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SimilarityMetric {
    Jaccard,
    Overlap,
    Cosine,
}

impl Default for NodeSimilarityConfig {
    fn default() -> Self {
        Self {
            similarity_metric: SimilarityMetric::Jaccard,
            similarity_cutoff: 0.1,
            top_k: 10,
        }
    }
}

pub struct NodeSimilarityResult {
    pub similar_pairs: Vec<(Vid, Vid, f64)>,
}

impl Algorithm for NodeSimilarity {
    type Config = NodeSimilarityConfig;
    type Result = NodeSimilarityResult;

    fn name() -> &'static str {
        "nodeSimilarity"
    }

    fn needs_reverse() -> bool {
        true
    }

    fn run(graph: &GraphProjection, config: Self::Config) -> Self::Result {
        let n = graph.vertex_count();
        if n == 0 {
            return NodeSimilarityResult {
                similar_pairs: Vec::new(),
            };
        }

        // Two nodes are similar if they point to the same targets. The shared
        // targets of `u` with every other node are counted by going from each
        // target of `u` back to the nodes that point to it: O(V * D * D_in).
        // Both ways are over sets, so that two edges to one target are one.
        let neighbors_on = |side| -> Vec<Vec<u32>> {
            (0..n as u32)
                .into_par_iter()
                .map(|slot| graph.simple_neighbors(slot, side))
                .collect()
        };
        let targets = neighbors_on(Side::Out);
        let sources = neighbors_on(Side::In);

        let rows: Vec<Vec<(Vid, Vid, f64)>> = (0..n as u32)
            .into_par_iter()
            .map(|u| {
                let degree_u = targets[u as usize].len() as f64;
                let mut intersections: FxHashMap<u32, u32> = FxHashMap::default();
                for &target in &targets[u as usize] {
                    for &v in &sources[target as usize] {
                        if v != u {
                            *intersections.entry(v).or_insert(0) += 1;
                        }
                    }
                }

                let mut similar: Vec<(u32, f64)> = intersections
                    .into_iter()
                    .filter_map(|(v, count)| {
                        let degree_v = targets[v as usize].len() as f64;
                        let overlap = f64::from(count);
                        let score = match config.similarity_metric {
                            SimilarityMetric::Jaccard => overlap / (degree_u + degree_v - overlap),
                            SimilarityMetric::Overlap => overlap / f64::min(degree_u, degree_v),
                            SimilarityMetric::Cosine => overlap / (degree_u * degree_v).sqrt(),
                        };
                        (score >= config.similarity_cutoff).then_some((v, score))
                    })
                    .collect();
                // The order of the slots decides between equal scores, so that
                // the same `top_k` are kept in every run.
                similar.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                similar.truncate(config.top_k);
                similar
                    .into_iter()
                    .map(|(v, score)| (graph.to_vid(u), graph.to_vid(v), score))
                    .collect()
            })
            .collect();

        NodeSimilarityResult {
            similar_pairs: rows.into_iter().flatten().collect(),
        }
    }
}
