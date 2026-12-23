// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Betweenness Centrality Algorithm (Brandes').

use crate::algo::GraphProjection;
use crate::algo::algorithms::Algorithm;
use rayon::prelude::*;
use std::collections::VecDeque;
use uni_common::core::id::Vid;

pub struct Betweenness;

#[derive(Debug, Clone)]
pub struct BetweennessConfig {
    pub normalize: bool,
    pub sampling_size: Option<usize>, // If None, exact computation (all nodes)
}

impl Default for BetweennessConfig {
    fn default() -> Self {
        Self {
            normalize: true,
            sampling_size: None,
        }
    }
}

pub struct BetweennessResult {
    pub scores: Vec<(Vid, f64)>,
}

/// A number of shortest paths.
///
/// Counts double with every fork that joins again, so a grid of ordinary size
/// has more paths than any integer type, and past 2^1024 more than `f64`.
/// Only ratios of counts are used, so a rounded count is enough.
trait PathCount: Copy {
    const ZERO: Self;
    const ONE: Self;

    /// The sum of the two counts.
    fn plus(self, other: Self) -> Self;

    /// `self / total`, where `self` is one of the summands of `total`.
    fn share_of(self, total: Self) -> f64;

    /// Whether the count still has a value.
    fn is_finite(self) -> bool;
}

impl PathCount for f64 {
    const ZERO: Self = 0.0;
    const ONE: Self = 1.0;

    fn plus(self, other: Self) -> Self {
        self + other
    }

    fn share_of(self, total: Self) -> f64 {
        self / total
    }

    fn is_finite(self) -> bool {
        self.is_finite()
    }
}

/// `mantissa * 2^exponent`, for counts past the range of `f64`.
///
/// The mantissa of a count other than zero is in `1.0..2.0`.
#[derive(Clone, Copy)]
struct WideCount {
    mantissa: f64,
    exponent: i64,
}

impl WideCount {
    /// `value * 2^(from - to)` for `from <= to`; zero once out of range.
    fn scaled(value: f64, from: i64, to: i64) -> f64 {
        i32::try_from(from - to).map_or(0.0, |shift| value * 2f64.powi(shift))
    }
}

impl PathCount for WideCount {
    const ZERO: Self = Self {
        mantissa: 0.0,
        exponent: i64::MIN / 2,
    };
    const ONE: Self = Self {
        mantissa: 1.0,
        exponent: 0,
    };

    fn plus(self, other: Self) -> Self {
        let exponent = self.exponent.max(other.exponent);
        let sum = Self::scaled(self.mantissa, self.exponent, exponent)
            + Self::scaled(other.mantissa, other.exponent, exponent);
        // Both terms are below 2, so one halving restores the range.
        if sum >= 2.0 {
            Self {
                mantissa: sum / 2.0,
                exponent: exponent + 1,
            }
        } else {
            Self {
                mantissa: sum,
                exponent,
            }
        }
    }

    fn share_of(self, total: Self) -> f64 {
        Self::scaled(
            self.mantissa / total.mantissa,
            self.exponent,
            total.exponent,
        )
    }

    fn is_finite(self) -> bool {
        true
    }
}

/// Adds the dependency of source `s` on every vertex to `scores` (Brandes).
///
/// Returns `false`, with `scores` untouched, if a path count left the range
/// of `C`.
fn accumulate<C: PathCount>(graph: &GraphProjection, s: u32, scores: &mut [f64]) -> bool {
    let n = graph.vertex_count();
    let mut s_stack = Vec::with_capacity(n);
    let mut q = VecDeque::with_capacity(n);

    // Path counts (sigma) and distances (d)
    let mut d: Vec<i32> = vec![-1; n];
    let mut sigma: Vec<C> = vec![C::ZERO; n];
    let mut p: Vec<Vec<u32>> = vec![Vec::new(); n]; // Predecessors

    sigma[s as usize] = C::ONE;
    d[s as usize] = 0;
    q.push_back(s);

    // BFS
    while let Some(v) = q.pop_front() {
        // Complete here: every predecessor of `v` was popped before it.
        if !sigma[v as usize].is_finite() {
            return false;
        }
        s_stack.push(v);
        let dist_v = d[v as usize];

        for &w in graph.out_neighbors(v) {
            // Path discovery
            if d[w as usize] < 0 {
                d[w as usize] = dist_v + 1;
                q.push_back(w);
            }
            // Path counting
            if d[w as usize] == dist_v + 1 {
                sigma[w as usize] = sigma[w as usize].plus(sigma[v as usize]);
                p[w as usize].push(v);
            }
        }
    }

    // Accumulation
    let mut delta = vec![0.0; n];
    while let Some(w) = s_stack.pop() {
        for &v in &p[w as usize] {
            delta[v as usize] +=
                sigma[v as usize].share_of(sigma[w as usize]) * (1.0 + delta[w as usize]);
        }
        if w != s {
            scores[w as usize] += delta[w as usize];
        }
    }
    true
}

impl Algorithm for Betweenness {
    type Config = BetweennessConfig;
    type Result = BetweennessResult;

    fn name() -> &'static str {
        "betweenness"
    }

    fn run(graph: &GraphProjection, config: Self::Config) -> Self::Result {
        let n = graph.vertex_count();
        if n == 0 {
            return BetweennessResult { scores: Vec::new() };
        }

        // Determine source nodes (all or sample)
        let mut sources: Vec<u32> = (0..n as u32).collect();
        let mut sampled = false;
        if let Some(size) = config.sampling_size
            && size < n
        {
            use rand::seq::SliceRandom;
            let mut rng = rand::rng();
            sources.shuffle(&mut rng);
            sources.truncate(size);
            sampled = true;
        }

        // Parallel execution of Brandes' algorithm
        // Use fold/reduce to accumulate scores thread-locally, avoiding Mutex contention.
        let mut cb = sources
            .par_iter()
            .fold(
                || vec![0.0; n],
                |mut acc_cb, &s| {
                    if !accumulate::<f64>(graph, s, &mut acc_cb) {
                        accumulate::<WideCount>(graph, s, &mut acc_cb);
                    }
                    acc_cb
                },
            )
            .reduce(
                || vec![0.0; n],
                |mut a, b| {
                    for (x, y) in a.iter_mut().zip(b.iter()) {
                        *x += y;
                    }
                    a
                },
            );

        // Rescale sampled estimates by n/k (Brandes-Pich estimator). Summing
        // per-source contributions over only k < n sampled sources yields an
        // estimate biased low by k/n; multiplying by n/k makes it unbiased.
        // This MUST happen before normalization so the normalizer scales the
        // corrected totals.
        if sampled {
            let k = sources.len();
            if k > 0 {
                let scale = n as f64 / k as f64;
                for score in cb.iter_mut() {
                    *score *= scale;
                }
            }
        }

        // Normalize
        if config.normalize && n > 2 {
            // For directed graphs: normalizer = 1 / ((n-1)(n-2))
            // For undirected: 2 / ((n-1)(n-2))
            // We assume directed here matching GraphProjection structure unless we detect otherwise,
            // but standard algo.betweenness usually normalizes for directed.
            let norm_factor = 1.0 / ((n - 1) as f64 * (n - 2) as f64);
            for score in cb.iter_mut() {
                *score *= norm_factor;
            }
        }

        let results = cb
            .into_iter()
            .enumerate()
            .map(|(i, score)| (graph.to_vid(i as u32), score))
            .collect();

        BetweennessResult { scores: results }
    }
}
