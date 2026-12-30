// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Algorithms on multigraphs, against brute force.
//!
//! A projection keeps parallel edges and self-loops: flows and PageRank read
//! them. An algorithm that is defined on a simple graph must see each
//! neighbour once and never the node itself. Each expected value below is
//! computed from the definition, over a set of neighbours, on graphs small
//! enough to try everything.
//!
//! The nodes of every graph are `0..n`, and `Vid` `i` is node `i`.

// Rust guideline compliant

use std::collections::{BTreeMap, BTreeSet};

use uni_algo::algo::algorithms::{
    Algorithm, Bridges, BridgesConfig, Closeness, ClosenessConfig, ElementaryCircuits,
    ElementaryCircuitsConfig, KCore, KCoreConfig, Louvain, LouvainConfig, MaximalCliques,
    MaximalCliquesConfig, NodeSimilarity, NodeSimilarityConfig, SimilarityMetric, TriangleCount,
    TriangleCountConfig,
};
use uni_common::core::id::Vid;

use super::build_projection;

type Edge = (usize, usize);

/// A directed multigraph.
#[derive(Clone, Debug)]
struct Graph {
    n: usize,
    edges: Vec<Edge>,
}

fn id(vid: Vid) -> usize {
    usize::try_from(vid.as_u64()).expect("a small id")
}

/// Rounded, so that two sums of the same terms in another order are equal.
fn rounded(x: f64) -> i64 {
    assert!(x.is_finite(), "{x}");
    (x * 1e9).round() as i64
}

impl Graph {
    fn new(n: usize, edges: &[Edge]) -> Self {
        Self {
            n,
            edges: edges.to_vec(),
        }
    }

    fn projection(&self) -> uni_algo::algo::GraphProjection {
        let nodes: Vec<u64> = (0..self.n as u64).collect();
        let edges: Vec<(u64, u64, f64)> = self
            .edges
            .iter()
            .map(|&(a, b)| (a as u64, b as u64, 1.0))
            .collect();
        build_projection(&nodes, &edges, false, true)
    }

    /// The nodes that `v` points to, without `v`.
    fn targets(&self, v: usize) -> BTreeSet<usize> {
        let out = self.edges.iter().filter(|e| e.0 == v).map(|e| e.1);
        out.filter(|&w| w != v).collect()
    }

    /// The nodes that `v` shares an edge with, in either direction.
    fn adjacent(&self, v: usize) -> BTreeSet<usize> {
        let mut all = self.targets(v);
        all.extend(
            self.edges
                .iter()
                .filter(|e| e.1 == v && e.0 != v)
                .map(|e| e.0),
        );
        all
    }

    /// The number of weakly connected parts, without the edge at `skip`.
    fn parts(&self, skip: Option<usize>) -> usize {
        let mut part: Vec<usize> = (0..self.n).collect();
        for _ in 0..self.n {
            for (i, &(a, b)) in self.edges.iter().enumerate() {
                if Some(i) != skip {
                    let least = part[a].min(part[b]);
                    part[a] = least;
                    part[b] = least;
                }
            }
        }
        part.into_iter().collect::<BTreeSet<_>>().len()
    }

    /// Hops from every node to every node; `None` when there is no way.
    fn hops(&self) -> Vec<Vec<Option<usize>>> {
        (0..self.n)
            .map(|start| {
                let mut hops = vec![None; self.n];
                hops[start] = Some(0);
                for step in 0..self.n {
                    for &(a, b) in &self.edges {
                        if hops[a] == Some(step) && hops[b].is_none() {
                            hops[b] = Some(step + 1);
                        }
                    }
                }
                hops
            })
            .collect()
    }
}

// ----- What the definitions say -----

/// Shared targets of two nodes, by a measure over the two sets.
fn similarity(g: &Graph, metric: SimilarityMetric) -> BTreeMap<Edge, String> {
    let mut all = BTreeMap::new();
    for u in 0..g.n {
        for v in (0..g.n).filter(|&v| v != u) {
            let (a, b) = (g.targets(u), g.targets(v));
            let shared = a.intersection(&b).count() as f64;
            if shared == 0.0 {
                continue;
            }
            let (a, b) = (a.len() as f64, b.len() as f64);
            let score = match metric {
                SimilarityMetric::Jaccard => shared / (a + b - shared),
                SimilarityMetric::Overlap => shared / a.min(b),
                SimilarityMetric::Cosine => shared / (a * b).sqrt(),
            };
            all.insert((u, v), format!("{score:.6}"));
        }
    }
    all
}

/// The sets of three nodes, each adjacent to the others, that hold a node.
fn triangles(g: &Graph) -> Vec<u64> {
    let adjacent: Vec<_> = (0..g.n).map(|v| g.adjacent(v)).collect();
    let mut count = vec![0; g.n];
    for a in 0..g.n {
        for b in a + 1..g.n {
            for c in b + 1..g.n {
                if adjacent[a].contains(&b) && adjacent[b].contains(&c) && adjacent[a].contains(&c)
                {
                    for v in [a, b, c] {
                        count[v] += 1;
                    }
                }
            }
        }
    }
    count
}

/// The largest `k` for which a node is in a set of nodes that each have `k`
/// neighbours in the set. Tries every set.
fn cores(g: &Graph) -> Vec<u32> {
    let adjacent: Vec<_> = (0..g.n).map(|v| g.adjacent(v)).collect();
    let mut core = vec![0_u32; g.n];
    for set in 1_u32..1 << g.n {
        let members: Vec<usize> = (0..g.n).filter(|v| set >> v & 1 == 1).collect();
        let least = members
            .iter()
            .map(|&v| members.iter().filter(|w| adjacent[v].contains(*w)).count())
            .min()
            .expect("a member");
        for v in members {
            core[v] = core[v].max(u32::try_from(least).expect("small"));
        }
    }
    core
}

/// The edges without which there is one part more.
fn bridges(g: &Graph) -> BTreeSet<Edge> {
    let parts = g.parts(None);
    (0..g.edges.len())
        .filter(|&i| g.parts(Some(i)) > parts)
        .map(|i| {
            let (a, b) = g.edges[i];
            (a.min(b), a.max(b))
        })
        .collect()
}

/// The sets of two and more mutually adjacent nodes that no node extends.
fn cliques(g: &Graph) -> BTreeSet<Vec<usize>> {
    let adjacent: Vec<_> = (0..g.n).map(|v| g.adjacent(v)).collect();
    let joined = |v: usize, set: &[usize]| set.iter().all(|w| *w == v || adjacent[v].contains(w));
    (1_u32..1 << g.n)
        .map(|set| (0..g.n).filter(|v| set >> v & 1 == 1).collect::<Vec<_>>())
        .filter(|set| set.len() >= 2 && set.iter().all(|&v| joined(v, set)))
        .filter(|set| !(0..g.n).any(|v| !set.contains(&v) && joined(v, set)))
        .collect()
}

/// One over the mean distance to the nodes that can be reached.
fn closeness(g: &Graph) -> Vec<i64> {
    let mean = |hops: &Vec<Option<usize>>| {
        let far: Vec<usize> = hops.iter().flatten().copied().filter(|&d| d > 0).collect();
        let sum: usize = far.iter().sum();
        if sum == 0 {
            0.0
        } else {
            far.len() as f64 / sum as f64
        }
    };
    g.hops().iter().map(|hops| rounded(mean(hops))).collect()
}

/// The ways round that meet no node twice, of `min..=max` edges, as their
/// nodes from the least one on. Each choice among parallel edges is a circuit.
fn circuits(g: &Graph, min: usize, max: usize) -> Vec<Vec<usize>> {
    fn extend(g: &Graph, way: &mut Vec<usize>, found: &mut Vec<Vec<usize>>) {
        let (first, last) = (way[0], way[way.len() - 1]);
        for &(_, next) in g.edges.iter().filter(|e| e.0 == last) {
            if next == first {
                found.push(way.clone());
            } else if next > first && !way.contains(&next) {
                way.push(next);
                extend(g, way, found);
                way.pop();
            }
        }
    }
    let mut found = Vec::new();
    for first in 0..g.n {
        extend(g, &mut vec![first], &mut found);
    }
    found.retain(|way| (min..=max).contains(&way.len()));
    found.sort();
    found
}

/// How much more of the edges a partition holds together than chance would.
fn modularity(g: &Graph, part: &[usize]) -> f64 {
    let m = g.edges.len() as f64;
    let ends = |p: usize| {
        let ends = g.edges.iter().flat_map(|e| [e.0, e.1]);
        ends.filter(|&v| part[v] == p).count() as f64
    };
    let inside = |p: usize| {
        let both = |e: &&Edge| part[e.0] == p && part[e.1] == p;
        g.edges.iter().filter(both).count() as f64
    };
    let parts: BTreeSet<usize> = part.iter().copied().collect();
    parts
        .into_iter()
        .map(|p| inside(p) / m - (ends(p) / (2.0 * m)).powi(2))
        .sum()
}

// ----- What the algorithms say, in the same form -----

const METRICS: [SimilarityMetric; 3] = [
    SimilarityMetric::Jaccard,
    SimilarityMetric::Overlap,
    SimilarityMetric::Cosine,
];

/// Every similar pair, its score as text: a score may be infinite.
fn run_similarity(g: &Graph, metric: SimilarityMetric) -> BTreeMap<Edge, String> {
    let config = NodeSimilarityConfig {
        similarity_metric: metric,
        similarity_cutoff: 0.0,
        top_k: g.n,
    };
    NodeSimilarity::run(&g.projection(), config)
        .similar_pairs
        .into_iter()
        .map(|(u, v, score)| ((id(u), id(v)), format!("{score:.6}")))
        .collect()
}

/// One value per node, in node order.
fn per_node<T>(values: Vec<(Vid, T)>) -> Vec<T> {
    let mut values: Vec<(usize, T)> = values.into_iter().map(|(v, x)| (id(v), x)).collect();
    values.sort_by_key(|(v, _)| *v);
    for (i, (v, _)) in values.iter().enumerate() {
        assert_eq!(i, *v, "one value per node");
    }
    values.into_iter().map(|(_, x)| x).collect()
}

fn run_triangles(g: &Graph) -> Vec<u64> {
    per_node(TriangleCount::run(&g.projection(), TriangleCountConfig).node_counts)
}

fn run_cores(g: &Graph) -> Vec<u32> {
    per_node(KCore::run(&g.projection(), KCoreConfig { k: None }).core_numbers)
}

fn run_bridges(g: &Graph) -> BTreeSet<Edge> {
    let found = Bridges::run(&g.projection(), BridgesConfig {}).bridges;
    let count = found.len();
    let found: BTreeSet<Edge> = found
        .into_iter()
        .map(|(a, b)| (id(a).min(id(b)), id(a).max(id(b))))
        .collect();
    assert_eq!(found.len(), count, "each bridge once: {g:?}");
    found
}

fn run_cliques(g: &Graph) -> BTreeSet<Vec<usize>> {
    MaximalCliques::run(&g.projection(), MaximalCliquesConfig { min_size: 2 })
        .cliques
        .into_iter()
        .map(|clique| {
            let mut clique: Vec<usize> = clique.into_iter().map(id).collect();
            clique.sort_unstable();
            clique
        })
        .collect()
}

fn run_closeness(g: &Graph) -> Vec<i64> {
    let config = ClosenessConfig {
        wasserman_faust: false,
    };
    let scores = per_node(Closeness::run(&g.projection(), config).scores);
    scores.into_iter().map(rounded).collect()
}

fn run_circuits(g: &Graph, min: usize, max: usize) -> Vec<Vec<usize>> {
    let config = ElementaryCircuitsConfig {
        min_length: min,
        max_length: max,
        limit: usize::MAX,
    };
    let mut found: Vec<Vec<usize>> = ElementaryCircuits::run(&g.projection(), config)
        .cycles
        .into_iter()
        .map(|way| {
            let mut way: Vec<usize> = way.into_iter().map(id).collect();
            let least = way.iter().enumerate().min_by_key(|(_, v)| **v);
            let at = least.expect("a circuit has nodes").0;
            way.rotate_left(at);
            way
        })
        .collect();
    found.sort();
    found
}

/// The partition, and the modularity the algorithm reports for it.
fn run_louvain(g: &Graph) -> (Vec<usize>, f64) {
    let config = LouvainConfig {
        // Until no move gains.
        max_iterations: 1_000,
        ..Default::default()
    };
    let result = Louvain::run(&g.projection(), config);
    let part = per_node(result.communities);
    let part = part.into_iter().map(|c| usize::try_from(c).expect("small"));
    (part.collect(), result.modularity)
}

// ----- Random graphs -----

/// A fixed sequence of numbers (splitmix64), so that a failure can be repeated.
struct Numbers(u64);

impl Numbers {
    fn below(&mut self, limit: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) % limit as u64) as usize
    }
}

/// Graphs of one to six nodes. Edges are drawn with replacement, and some are
/// drawn again, turned round or as loops.
fn random_graphs() -> impl Iterator<Item = Graph> {
    (0..400).map(|seed| {
        let mut numbers = Numbers(seed);
        let n = 1 + numbers.below(6);
        let mut edges: Vec<Edge> = Vec::new();
        for _ in 0..numbers.below(2 * n + 1) {
            let edge = (numbers.below(n), numbers.below(n));
            edges.push(edge);
            match numbers.below(6) {
                0 => edges.push(edge),
                1 => edges.push((edge.1, edge.0)),
                2 => edges.push((edge.0, edge.0)),
                _ => {}
            }
        }
        Graph { n, edges }
    })
}

/// Runs `check` on every random graph and reports the first few it is not
/// content with.
fn on_random_graphs(check: impl Fn(&Graph) -> Result<(), String>) {
    let wrong: Vec<String> = random_graphs()
        .filter_map(|g| check(&g).err().map(|e| format!("{g:?}: {e}")))
        .collect();
    assert!(
        wrong.is_empty(),
        "{} graphs, the first:\n{}",
        wrong.len(),
        wrong[..wrong.len().min(5)].join("\n")
    );
}

fn same<T: PartialEq + std::fmt::Debug>(got: T, want: T) -> Result<(), String> {
    if got == want {
        Ok(())
    } else {
        Err(format!("got {got:?}, expected {want:?}"))
    }
}

// ----- The oracle -----

#[test]
fn similarity_compares_sets_of_targets() {
    on_random_graphs(|g| {
        for metric in METRICS {
            same(run_similarity(g, metric), similarity(g, metric))
                .map_err(|e| format!("{metric:?}: {e}"))?;
        }
        Ok(())
    });
}

#[test]
fn triangles_have_three_nodes() {
    on_random_graphs(|g| same(run_triangles(g), triangles(g)));
}

#[test]
fn cores_count_neighbours() {
    on_random_graphs(|g| same(run_cores(g), cores(g)));
}

#[test]
fn bridges_separate_their_ends() {
    on_random_graphs(|g| same(run_bridges(g), bridges(g)));
}

#[test]
fn cliques_are_mutually_adjacent() {
    on_random_graphs(|g| same(run_cliques(g), cliques(g)));
}

#[test]
fn closeness_is_over_the_nodes_reached() {
    on_random_graphs(|g| same(run_closeness(g), closeness(g)));
}

/// The bound on the length leaves out longer circuits and no other.
#[test]
fn circuits_of_every_length_bound() {
    on_random_graphs(|g| {
        for max in 1..=g.n {
            same(run_circuits(g, 1, max), circuits(g, 1, max))
                .map_err(|e| format!("up to {max}: {e}"))?;
        }
        Ok(())
    });
}

/// The local moves end where no node gains by joining a neighbour.
#[test]
fn louvain_ends_where_no_move_gains() {
    on_random_graphs(|g| {
        let (part, _) = run_louvain(g);
        for v in 0..g.n {
            for to in g.adjacent(v) {
                let mut moved = part.clone();
                moved[v] = part[to];
                let gain = modularity(g, &moved) - modularity(g, &part);
                // Above the least gain that the configuration asks for.
                if gain > 1e-3 {
                    return Err(format!("{part:?}: {v} gains {gain} by joining {to}"));
                }
            }
        }
        Ok(())
    });
}

#[test]
fn louvain_reports_the_modularity_of_its_partition() {
    on_random_graphs(|g| {
        if g.edges.is_empty() {
            return Ok(());
        }
        let (part, reported) = run_louvain(g);
        let want = modularity(g, &part);
        if (reported - want).abs() < 1e-9 {
            Ok(())
        } else {
            Err(format!("{part:?}: reported {reported}, it has {want}"))
        }
    });
}

/// Drawing an edge twice, or a loop, tells an algorithm of simple graphs
/// nothing.
#[test]
fn doubled_edges_and_loops_change_no_simple_graph_answer() {
    on_random_graphs(|g| {
        let mut crowded = g.clone();
        crowded.edges.extend(g.edges.iter().copied());
        crowded.edges.extend((0..g.n).map(|v| (v, v)));
        let c = &crowded;
        for metric in METRICS {
            same(run_similarity(c, metric), run_similarity(g, metric))
                .map_err(|e| format!("similarity {metric:?}: {e}"))?;
        }
        same(run_triangles(c), run_triangles(g)).map_err(|e| format!("triangles: {e}"))?;
        same(run_cores(c), run_cores(g)).map_err(|e| format!("cores: {e}"))?;
        same(run_cliques(c), run_cliques(g)).map_err(|e| format!("cliques: {e}"))?;
        same(run_closeness(c), run_closeness(g)).map_err(|e| format!("closeness: {e}"))
    });
}

// ----- Cases worked out by hand -----

#[test]
fn one_shared_target_is_full_similarity() {
    let mut wrong = Vec::new();
    // The first is the control: single edges.
    for (from_a, from_b) in [(1, 1), (2, 2), (2, 3), (3, 3)] {
        let mut edges = vec![(0, 2); from_a];
        edges.extend(vec![(1, 2); from_b]);
        let g = Graph::new(3, &edges);
        for metric in METRICS {
            let got = run_similarity(&g, metric);
            let one = "1.000000".to_string();
            if got != BTreeMap::from([((0, 1), one.clone()), ((1, 0), one)]) {
                wrong.push(format!("{from_a} and {from_b} edges, {metric:?}: {got:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn a_loop_makes_no_triangle() {
    assert_eq!(run_triangles(&Graph::new(2, &[(0, 1), (0, 0)])), [0, 0]);
    let ring = [(0, 1), (1, 2), (2, 0)];
    assert_eq!(run_triangles(&Graph::new(3, &ring)), [1, 1, 1]);
    let looped = [(0, 1), (1, 2), (2, 0), (0, 0), (1, 1)];
    assert_eq!(run_triangles(&Graph::new(3, &looped)), [1, 1, 1]);
}

#[test]
fn a_loop_puts_no_node_in_a_core() {
    assert_eq!(run_cores(&Graph::new(1, &[])), [0]);
    assert_eq!(run_cores(&Graph::new(1, &[(0, 0)])), [0]);
    assert_eq!(run_cores(&Graph::new(2, &[(0, 1), (0, 0)])), [1, 1]);
}

#[test]
fn two_edges_between_two_nodes_are_no_bridge() {
    let one = Graph::new(2, &[(0, 1)]);
    assert_eq!(run_bridges(&one), BTreeSet::from([(0, 1)]));
    for edges in [[(0, 1), (0, 1)], [(0, 1), (1, 0)]] {
        let found = run_bridges(&Graph::new(2, &edges));
        assert!(found.is_empty(), "{edges:?}: {found:?}");
    }
}

/// Two groups of four that are complete in themselves. The split into the two
/// has modularity `2 * (1/2 - 1/4)`; with a loop at each node as well.
#[test]
fn loops_do_not_hold_a_node_in_a_community_of_its_own() {
    let mut edges: Vec<Edge> = Vec::new();
    for first in [0, 4] {
        for a in first..first + 4 {
            edges.extend((a + 1..first + 4).map(|b| (a, b)));
        }
    }
    for loops in [false, true] {
        if loops {
            edges.extend((0..8).map(|v| (v, v)));
        }
        let g = Graph::new(8, &edges);
        let (part, _) = run_louvain(&g);
        assert!(
            (modularity(&g, &part) - 0.5).abs() < 1e-9,
            "loops: {loops}: {part:?}"
        );
        let groups: BTreeSet<usize> = part.iter().copied().collect();
        assert_eq!(groups.len(), 2, "loops: {loops}: {part:?}");
    }
}

/// A chain of three, walked both ways, and a pair apart from it.
#[test]
fn closeness_in_parts_is_at_most_one() {
    let g = Graph::new(5, &[(0, 1), (1, 0), (1, 2), (2, 1), (3, 4), (4, 3)]);
    let want = [2.0 / 3.0, 1.0, 2.0 / 3.0, 1.0, 1.0].map(rounded);
    assert_eq!(run_closeness(&g), want);
}

/// The bound of four nodes cuts the way 0, 1, 2, 3 before it reaches 4. The
/// nodes on it must stay open for the shorter way 0, 2, 3, 4.
#[test]
fn a_way_cut_by_the_length_bound_hides_no_shorter_circuit() {
    let g = Graph::new(5, &[(0, 1), (0, 2), (1, 2), (2, 3), (3, 4), (4, 0)]);
    assert_eq!(run_circuits(&g, 1, 4), [vec![0, 2, 3, 4]]);
    // Control: no bound that cuts.
    assert_eq!(
        run_circuits(&g, 1, 5),
        [vec![0, 1, 2, 3, 4], vec![0, 2, 3, 4]]
    );
}
