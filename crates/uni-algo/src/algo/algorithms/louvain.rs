// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Louvain community detection.
//!
//! The method of Blondel, Guillaume, Lambiotte and Lefebvre, "Fast unfolding of
//! communities in large networks" (2008), over the graph read as undirected:
//!
//! 1. Each node moves to the neighboring community where it raises the
//!    modularity most, round after round, until no node moves.
//! 2. The communities become the nodes of a smaller graph, and step 1 is
//!    repeated on it, until no community joins another.
//!
//! A node may be better off elsewhere once whole communities have joined, so the
//! nodes are then asked again, and both steps are repeated until neither changes
//! anything. Every move raises the modularity, so the answer is never worse than
//! that of the first step alone.
//!
//! Nodes are visited in the order of their slots and equal gains go to the
//! community with the lower number: the same graph gives the same answer.

// Rust guideline compliant

use crate::algo::GraphProjection;
use crate::algo::algorithms::Algorithm;
use crate::algo::interrupt::checkpoint;
use crate::algo::notices::unsettled;
use uni_common::core::id::Vid;

/// Louvain community detection; see the module documentation.
pub struct Louvain;

/// The options of [`Louvain`].
#[derive(Debug, Clone)]
pub struct LouvainConfig {
    /// How much a community's size counts against it: above 1, communities get
    /// smaller, and below 1, larger.
    pub resolution: f64,
    /// The rounds of moves that each graph, the original one and the smaller
    /// ones, gets to settle in, and how often both steps are repeated.
    pub max_iterations: usize,
    /// The least gain for which a node moves, in edges: the gain in modularity
    /// times the number of edges.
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

/// The communities that [`Louvain`] found.
pub struct LouvainResult {
    /// The community of every node, numbered from 0 in the order they are met.
    pub communities: Vec<(Vid, u64)>,
    /// The modularity of this partition.
    pub modularity: f64,
    /// The number of communities.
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
        let mut community: Vec<u32> = (0..n as u32).collect();
        let nodes = Nodes::new(graph);
        // Without an edge, every node is a community of its own.
        if nodes.degrees.iter().all(|&degree| degree == 0.0) {
            return LouvainResult {
                communities: numbered(graph, &community),
                modularity: 0.0,
                community_count: n,
            };
        }

        if !improve(&nodes, &mut community, &config) {
            // It ends when no node and no community moves.
            unsettled(config.max_iterations, 1.0);
        }
        let community_count = renumber(&mut community);
        LouvainResult {
            modularity: compute_modularity(graph, &community, config.resolution),
            communities: numbered(graph, &community),
            community_count,
        }
    }
}

/// The nodes of `graph` with the numbers of their communities.
fn numbered(graph: &GraphProjection, community: &[u32]) -> Vec<(Vid, u64)> {
    (0u32..)
        .zip(community)
        .map(|(v, &c)| (graph.to_vid(v), u64::from(c)))
        .collect()
}

/// Repeats both steps from the partition `community`; whether they settled.
fn improve(nodes: &Nodes<'_>, community: &mut [u32], config: &LouvainConfig) -> bool {
    for pass in 0..config.max_iterations {
        let round = move_nodes(nodes, community, config);
        if pass > 0 && !round.moved {
            // The last thing done before was to try whole communities.
            return true;
        }
        if !join_communities(nodes, community, config) {
            return round.settled;
        }
    }
    false
}

/// Joins communities of `community`, level by level, while that gains; whether
/// any were joined.
fn join_communities(nodes: &Nodes<'_>, community: &mut [u32], config: &LouvainConfig) -> bool {
    let mut joined = false;
    let mut count = renumber(community);
    let mut level = Level::of(nodes, community, count);
    loop {
        // One node moves into the community of another and leaves its own empty,
        // which no node enters again. So each level has fewer nodes than the
        // one before, and this ends.
        let mut group: Vec<u32> = (0..count as u32).collect();
        if !move_nodes(&level, &mut group, config).moved {
            return joined;
        }
        joined = true;
        count = renumber(&mut group);
        for c in community.iter_mut() {
            *c = group[*c as usize];
        }
        level = Level::of(&level, &group, count);
    }
}

/// Numbers the communities from 0 in the order they are met; how many there are.
fn renumber(community: &mut [u32]) -> usize {
    // A community is named by the number of a node, so there are no more names.
    let mut new = vec![u32::MAX; community.len()];
    let mut count = 0;
    for c in community {
        let number = &mut new[*c as usize];
        if *number == u32::MAX {
            *number = count;
            count += 1;
        }
        *c = *number;
    }
    count as usize
}

/// An undirected graph with weights, as the moves read it.
///
/// An edge adds its weight to the degree of each end, and a self-loop twice to
/// its one node. Self-loops are left out of the neighbors: a loop is inside
/// whatever community its node is in, so it decides nothing.
trait Undirected {
    /// The degree of every node.
    fn degrees(&self) -> &[f64];

    /// Calls `each` with the other end and the weight of every edge at `v`.
    fn neighbors(&self, v: u32, each: impl FnMut(u32, f64));
}

/// The original graph, whose edges all weigh 1. Parallel ones add up.
struct Nodes<'g> {
    graph: &'g GraphProjection,
    degrees: Vec<f64>,
}

impl<'g> Nodes<'g> {
    /// Without the reverse side, the projection is taken to list each edge in
    /// both directions.
    fn new(graph: &'g GraphProjection) -> Self {
        // `in_degree` is 0 without the reverse side.
        let degrees = (0..graph.vertex_count() as u32)
            .map(|v| f64::from(graph.out_degree(v)) + f64::from(graph.in_degree(v)))
            .collect();
        Self { graph, degrees }
    }
}

impl Undirected for Nodes<'_> {
    fn degrees(&self) -> &[f64] {
        &self.degrees
    }

    fn neighbors(&self, v: u32, mut each: impl FnMut(u32, f64)) {
        let (out, back) = (self.graph.out_neighbors(v), self.graph.in_neighbors(v));
        for &u in out.iter().chain(back).filter(|&&u| u != v) {
            each(u, 1.0);
        }
    }
}

/// A graph whose nodes are the communities of another one.
///
/// All edges between two communities are one edge with the sum of their weights,
/// so a level holds at most as many edges as the graph it was made from.
struct Level {
    degrees: Vec<f64>,
    /// Where the edges of each node start in `edges`; one more entry ends the last.
    starts: Vec<usize>,
    edges: Vec<(u32, f64)>,
}

impl Level {
    /// The graph of the communities `0..count` that `community` puts the nodes
    /// of `below` in.
    fn of(below: &impl Undirected, community: &[u32], count: usize) -> Self {
        checkpoint();
        // The nodes in the order of their communities (a counting sort):
        // those of `c` are at `bounds[c]..bounds[c + 1]`.
        let mut bounds = vec![0usize; count + 1];
        for &c in community {
            bounds[c as usize + 1] += 1;
        }
        for c in 0..count {
            bounds[c + 1] += bounds[c];
        }
        let mut next = bounds.clone();
        let mut members = vec![0u32; community.len()];
        for (v, &c) in (0u32..).zip(community) {
            members[next[c as usize]] = v;
            next[c as usize] += 1;
        }

        let mut degrees: Vec<f64> = Vec::with_capacity(count);
        let mut starts = Vec::with_capacity(count + 1);
        starts.push(0);
        let mut edges = Vec::new();
        let mut links = Links::new(count);
        for c in 0..count {
            let nodes = &members[bounds[c]..bounds[c + 1]];
            // The degree counts the edges inside twice, as a self-loop does.
            degrees.push(nodes.iter().map(|&v| below.degrees()[v as usize]).sum());
            for &v in nodes {
                below.neighbors(v, |u, weight| {
                    let to = community[u as usize];
                    if to as usize != c {
                        links.add(to, weight);
                    }
                });
            }
            links.sort();
            edges.extend(links.used.iter().map(|&to| (to, links.to(to))));
            links.clear();
            starts.push(edges.len());
        }
        Self {
            degrees,
            starts,
            edges,
        }
    }
}

impl Undirected for Level {
    fn degrees(&self) -> &[f64] {
        &self.degrees
    }

    fn neighbors(&self, v: u32, mut each: impl FnMut(u32, f64)) {
        for &(u, weight) in &self.edges[self.starts[v as usize]..self.starts[v as usize + 1]] {
            each(u, weight);
        }
    }
}

/// The weights of the edges from one node to each community.
///
/// It has a place for every community and clears only those used, so one is
/// enough for all nodes.
struct Links {
    weights: Vec<f64>,
    /// The communities with an edge.
    used: Vec<u32>,
}

impl Links {
    fn new(communities: usize) -> Self {
        Self {
            weights: vec![0.0; communities],
            used: Vec::new(),
        }
    }

    /// Adds an edge to `community`, whose `weight` is positive.
    fn add(&mut self, community: u32, weight: f64) {
        let sum = &mut self.weights[community as usize];
        if *sum == 0.0 {
            self.used.push(community);
        }
        *sum += weight;
    }

    fn to(&self, community: u32) -> f64 {
        self.weights[community as usize]
    }

    /// Puts the communities in `used` in ascending order.
    fn sort(&mut self) {
        self.used.sort_unstable();
    }

    fn clear(&mut self) {
        for community in self.used.drain(..) {
            self.weights[community as usize] = 0.0;
        }
    }
}

/// How [`move_nodes`] ended.
struct Moves {
    /// Whether any node moved.
    moved: bool,
    /// Whether the last round moved none.
    settled: bool,
}

/// Moves each node of `graph` to the best community of its neighbors, for as
/// many rounds as nodes move and the configuration allows.
fn move_nodes(graph: &impl Undirected, community: &mut [u32], config: &LouvainConfig) -> Moves {
    let degrees = graph.degrees();
    // Twice the weight of all edges.
    let total: f64 = degrees.iter().sum();
    // The degrees of each community's nodes, together.
    let mut sizes = vec![0.0; community.len()];
    for (&c, degree) in community.iter().zip(degrees) {
        sizes[c as usize] += degree;
    }
    let mut links = Links::new(community.len());

    let mut moved = false;
    for _ in 0..config.max_iterations {
        checkpoint();
        let mut changed = false;
        for (v, &degree) in degrees.iter().enumerate() {
            let own = community[v];
            graph.neighbors(v as u32, |u, weight| {
                links.add(community[u as usize], weight);
            });
            sizes[own as usize] -= degree;

            // What `v` adds to the modularity in a community, times the weight
            // of all edges: its edges into it, less those expected by chance.
            let gain = |links: &Links, c: u32| {
                links.to(c) - sizes[c as usize] * degree * config.resolution / total
            };
            // A move has to be better than to go back.
            let stay = gain(&links, own);
            let (mut best, mut best_delta) = (own, 0.0);
            links.sort();
            for &c in links.used.iter().filter(|&&c| c != own) {
                let delta = gain(&links, c) - stay;
                if delta > best_delta {
                    (best, best_delta) = (c, delta);
                }
            }
            links.clear();

            if best_delta > config.min_modularity_gain {
                community[v] = best;
                changed = true;
            }
            sizes[community[v] as usize] += degree;
        }
        if !changed {
            return Moves {
                moved,
                settled: true,
            };
        }
        moved = true;
    }
    Moves {
        moved,
        settled: false,
    }
}

/// The modularity of a partition of the graph, read as undirected.
///
/// `Q = Σ_c [ L_c / E − resolution · (D_c / 2E)² ]` over the `E` outbound edges,
/// where `L_c` is the number with both ends in community `c` and `D_c` the number
/// of ends in it. The outbound edges are every edge once, or each of them twice
/// for a projection that lists both directions, which cancels out. The number of
/// edges that the moves work with is not used: it differs by the factor 2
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
    use crate::algo::notices::Notices;
    use crate::algo::test_utils::build_test_graph;
    use std::collections::HashMap;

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

    /// The graph with the undirected `edges`, each listed in both directions.
    fn undirected(n: u64, edges: &[(u64, u64)]) -> GraphProjection {
        let both = edges.iter().flat_map(|&(a, b)| [(a, b), (b, a)]);
        build_test_graph(
            (0..n).map(Vid::from).collect(),
            both.map(|(a, b)| (Vid::from(a), Vid::from(b))).collect(),
        )
    }

    /// Runs the method until it settles, and checks what it says of its answer.
    fn settled(graph: &GraphProjection) -> (Vec<u32>, f64) {
        let notices = Notices::default();
        let result = notices.collect(|| Louvain::run(graph, LouvainConfig::default()));
        assert!(notices.take().is_empty(), "the default rounds are enough");

        let community: Vec<u32> = result
            .communities
            .iter()
            .map(|&(_, c)| u32::try_from(c).expect("small"))
            .collect();
        let mut numbers = community.clone();
        assert_eq!(renumber(&mut numbers), result.community_count);
        assert_eq!(numbers, community, "numbered in the order they are met");
        let q = compute_modularity(graph, &community, 1.0);
        assert!((q - result.modularity).abs() < 1e-12);
        (community, q)
    }

    /// The modularity after the first step of the method alone.
    fn after_the_first_step(graph: &GraphProjection) -> f64 {
        let mut community: Vec<u32> = (0..graph.vertex_count() as u32).collect();
        move_nodes(
            &Nodes::new(graph),
            &mut community,
            &LouvainConfig::default(),
        );
        compute_modularity(graph, &community, 1.0)
    }

    /// `cliques` complete graphs of `size` nodes in a ring, one edge between
    /// each two that follow each other.
    fn ring_of_cliques(cliques: u64, size: u64) -> GraphProjection {
        let mut edges = Vec::new();
        for first in (0..cliques).map(|clique| clique * size) {
            for a in first..first + size {
                edges.extend((a + 1..first + size).map(|b| (a, b)));
            }
            edges.push((first + size - 1, (first + size) % (cliques * size)));
        }
        undirected(cliques * size, &edges)
    }

    /// Moves of single nodes end with pairs of neighbors, modularity 0.4925.
    #[test]
    fn a_path_is_cut_into_long_pieces() {
        const N: usize = 200;
        let edges: Vec<(u64, u64)> = (1..N as u64).map(|v| (v - 1, v)).collect();
        let graph = undirected(N as u64, &edges);
        let (community, q) = settled(&graph);

        // The best partition cuts the path into pieces. `best[end]` is the most
        // that the nodes before `end` can add.
        let edge_count = edges.len() as f64;
        let mut best = vec![0.0; N + 1];
        for end in 1..=N {
            best[end] = (0..end)
                .map(|start| {
                    let ends = 2 * (end - start) - usize::from(start == 0) - usize::from(end == N);
                    let share = ends as f64 / (2.0 * edge_count);
                    best[start] + (end - start - 1) as f64 / edge_count - share * share
                })
                .fold(f64::NEG_INFINITY, f64::max);
        }
        assert!(q <= best[N] + 1e-12, "{q} is above the optimum {}", best[N]);
        assert!(q > 0.99 * best[N], "{q}, the optimum is {}", best[N]);

        let cuts = community.windows(2).filter(|w| w[0] != w[1]).count();
        let count = renumber(&mut community.clone());
        assert_eq!(cuts + 1, count, "each community is one piece");
    }

    /// Up to `size * (size - 1) + 2` cliques, each is a community of the best
    /// partition; with more of them, two neighbors are.
    #[test]
    fn cliques_in_a_ring_join_only_where_that_is_better() {
        for (cliques, size, together) in [(10, 5, 1), (30, 5, 2), (16, 4, 2), (24, 4, 2)] {
            let graph = ring_of_cliques(cliques, size);
            let (community, q) = settled(&graph);
            let n = graph.vertex_count() as u32;
            let want: Vec<u32> = (0..n).map(|v| v / (size * together) as u32).collect();
            let best = compute_modularity(&graph, &want, 1.0);
            assert!(
                (q - best).abs() < 1e-12,
                "{cliques} of {size}: {q} instead of {best}: {community:?}"
            );
        }
    }

    /// Self-loops and parallel edges are edges like others, on every level.
    #[test]
    fn two_cliques_with_a_bridge_stay_two() {
        let mut edges = vec![(3, 4)];
        for first in [0, 4] {
            for a in first..first + 4 {
                edges.extend((a + 1..first + 4).map(|b| (a, b)));
            }
        }
        let loops: Vec<_> = (0..8).map(|v| (v, v)).collect();
        // 12 of 13 edges are inside, and 20 of 21 with the loops.
        for (more, q_want) in [
            (Vec::new(), 12.0 / 13.0 - 0.5),
            (edges.clone(), 12.0 / 13.0 - 0.5),
            (loops, 20.0 / 21.0 - 0.5),
        ] {
            let all = [edges.clone(), more].concat();
            let (community, q) = settled(&undirected(8, &all));
            assert_eq!(community, [0, 0, 0, 0, 1, 1, 1, 1], "{all:?}");
            assert!((q - q_want).abs() < 1e-12, "{all:?}: {q}");
        }
    }

    /// A ring of four where the parallel edges say who belongs together.
    #[test]
    fn parallel_edges_add_up() {
        let edges = [
            (0, 1),
            (2, 3),
            (1, 2),
            (1, 2),
            (1, 2),
            (3, 0),
            (3, 0),
            (3, 0),
        ];
        let (community, q) = settled(&undirected(4, &edges));
        assert_eq!(community, [0, 1, 1, 0]);
        assert!((q - 0.25).abs() < 1e-12, "{q}");
    }

    #[test]
    fn a_higher_resolution_gives_smaller_communities() {
        let graph = ring_of_cliques(30, 5);
        let count = |resolution| {
            let config = LouvainConfig {
                resolution,
                ..LouvainConfig::default()
            };
            Louvain::run(&graph, config).community_count
        };
        assert_eq!((count(1.0), count(2.0)), (15, 30));
        assert!(count(0.2) < 15);
    }

    /// The rounds asked for are the bound, and using them up is told.
    #[test]
    fn rounds_that_do_not_suffice_are_told() {
        let edges: Vec<(u64, u64)> = (1..200).map(|v| (v - 1, v)).collect();
        let graph = undirected(200, &edges);
        for (max_iterations, cut) in [(0, true), (1, true), (1_000, false)] {
            let notices = Notices::default();
            let config = LouvainConfig {
                max_iterations,
                ..LouvainConfig::default()
            };
            notices.collect(|| Louvain::run(&graph, config));
            assert_eq!(!notices.take().is_empty(), cut, "{max_iterations} rounds");
        }
    }

    /// Joining communities never costs what the moves of single nodes gained.
    #[test]
    fn no_graph_gets_less_than_from_the_first_step() {
        let mut more = 0;
        for seed in 0..300u64 {
            // A fixed sequence of numbers (splitmix64).
            let mut state = seed;
            let mut below = |limit: u64| {
                state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                (z ^ (z >> 31)) % limit
            };
            let n = 1 + below(40);
            let edges: Vec<(u64, u64)> = (0..1 + below(3 * n))
                .map(|_| (below(n), below(n)))
                .collect();
            let graph = undirected(n, &edges);
            let (community, q) = settled(&graph);
            let first = after_the_first_step(&graph);
            assert!(q >= first - 1e-12, "seed {seed}: {q} after {first}");
            more += usize::from(q > first + 1e-9);
            assert_eq!(settled(&graph).0, community, "seed {seed}");
        }
        assert!(more > 50, "only {more} graphs have a second step");
    }
}
