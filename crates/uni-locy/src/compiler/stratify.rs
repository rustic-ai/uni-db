use std::collections::{HashMap, HashSet, VecDeque};

use super::dependency::DependencyGraph;
use super::errors::LocyCompileError;

/// Result of stratification: SCCs, topological order, and recursion flags.
pub struct StratificationResult {
    /// Each SCC is a set of mutually-recursive rule names.
    pub sccs: Vec<HashSet<String>>,
    /// Topologically sorted SCC indices (evaluation order).
    pub scc_order: Vec<usize>,
    /// Maps rule name → SCC index.
    pub scc_map: HashMap<String, usize>,
    /// Per-SCC recursion flag.
    pub is_recursive: Vec<bool>,
    /// Per-SCC: which other SCCs it depends on.
    pub scc_depends_on: Vec<HashSet<usize>>,
}

/// Run Tarjan's SCC algorithm, check for cyclic negation, and produce
/// a topological evaluation order.
pub fn stratify(graph: &DependencyGraph) -> Result<StratificationResult, LocyCompileError> {
    // Build combined adjacency (positive + negative) for SCC detection
    let mut adj: HashMap<&str, HashSet<&str>> = HashMap::new();
    for rule in &graph.all_rules {
        adj.entry(rule.as_str()).or_default();
    }
    for (from, tos) in &graph.positive_edges {
        for to in tos {
            adj.entry(from.as_str()).or_default().insert(to.as_str());
        }
    }
    for (from, tos) in &graph.negative_edges {
        for to in tos {
            adj.entry(from.as_str()).or_default().insert(to.as_str());
        }
    }

    // Sort nodes for deterministic traversal
    let mut rules: Vec<&str> = graph.all_rules.iter().map(|s| s.as_str()).collect();
    rules.sort();

    let position: HashMap<&str, usize> = rules.iter().enumerate().map(|(i, r)| (*r, i)).collect();
    let edges: Vec<Vec<usize>> = rules
        .iter()
        .map(|r| {
            let mut to: Vec<usize> = adj[r].iter().map(|t| position[t]).collect();
            to.sort_unstable();
            to
        })
        .collect();
    let sccs: Vec<HashSet<String>> = tarjan(&edges)
        .into_iter()
        .map(|scc| scc.into_iter().map(|i| rules[i].to_string()).collect())
        .collect();

    // Build scc_map
    let mut scc_map: HashMap<String, usize> = HashMap::new();
    for (i, scc) in sccs.iter().enumerate() {
        for rule in scc {
            scc_map.insert(rule.clone(), i);
        }
    }

    // Check for cyclic negation: negative edge within the same SCC
    for (from, tos) in &graph.negative_edges {
        for to in tos {
            let from_scc = scc_map[from.as_str()];
            let to_scc = scc_map[to.as_str()];
            if from_scc == to_scc {
                let mut rules: Vec<String> = sccs[from_scc].iter().cloned().collect();
                rules.sort();
                return Err(LocyCompileError::CyclicNegation { rules });
            }
        }
    }

    // Determine recursiveness per SCC
    let mut is_recursive = vec![false; sccs.len()];
    for (i, scc) in sccs.iter().enumerate() {
        if scc.len() > 1 {
            is_recursive[i] = true;
        } else {
            // Single-node SCC: recursive only if it has a self-edge
            let rule = scc.iter().next().unwrap();
            let has_self_edge = graph
                .positive_edges
                .get(rule.as_str())
                .is_some_and(|deps| deps.contains(rule));
            is_recursive[i] = has_self_edge;
        }
    }

    // Build SCC-level condensation DAG
    let mut scc_depends_on: Vec<HashSet<usize>> = vec![HashSet::new(); sccs.len()];
    for (from, tos) in graph
        .positive_edges
        .iter()
        .chain(graph.negative_edges.iter())
    {
        let from_scc = scc_map[from.as_str()];
        for to in tos {
            let to_scc = scc_map[to.as_str()];
            if from_scc != to_scc {
                scc_depends_on[from_scc].insert(to_scc);
            }
        }
    }

    // Topological sort via Kahn's algorithm
    let n = sccs.len();
    let mut in_degree = vec![0usize; n];
    let mut reverse_deps: Vec<Vec<usize>> = vec![vec![]; n];
    for (i, deps) in scc_depends_on.iter().enumerate() {
        for &dep in deps {
            reverse_deps[dep].push(i);
        }
        in_degree[i] = deps.len();
    }

    let mut queue: VecDeque<usize> = VecDeque::new();
    for (i, &deg) in in_degree.iter().enumerate() {
        if deg == 0 {
            queue.push_back(i);
        }
    }

    let mut order = Vec::with_capacity(n);
    while let Some(node) = queue.pop_front() {
        order.push(node);
        for &dependent in &reverse_deps[node] {
            in_degree[dependent] -= 1;
            if in_degree[dependent] == 0 {
                queue.push_back(dependent);
            }
        }
    }

    Ok(StratificationResult {
        sccs,
        scc_order: order,
        scc_map,
        is_recursive,
        scc_depends_on,
    })
}

// ─── Tarjan's SCC ────────────────────────────────────────────────────────────

/// The strongly connected components of a graph, dependencies first.
///
/// `edges[v]` lists what node `v` depends on. The search keeps its own work
/// stack, so its depth is bounded by the heap and not by the thread's stack: a
/// program may chain thousands of rules. Nodes and edges are visited in the
/// order given, so the result is deterministic.
pub(crate) fn tarjan(edges: &[Vec<usize>]) -> Vec<Vec<usize>> {
    let n = edges.len();
    let mut next = 0;
    let mut index: Vec<Option<usize>> = vec![None; n];
    let mut low = vec![0; n];
    let mut on_stack = vec![false; n];
    let mut stack = Vec::new();
    let mut sccs = Vec::new();

    for root in 0..n {
        if index[root].is_some() {
            continue;
        }
        // A node being searched, and how many of its edges are done.
        let mut work = vec![(root, 0)];
        while let Some((v, cursor)) = work.last_mut() {
            let v = *v;
            if *cursor == 0 {
                index[v] = Some(next);
                low[v] = next;
                next += 1;
                stack.push(v);
                on_stack[v] = true;
            } else {
                // Back from the edge searched last.
                let w = edges[v][*cursor - 1];
                if on_stack[w] {
                    low[v] = low[v].min(low[w]);
                }
            }
            let unvisited = loop {
                let Some(&w) = edges[v].get(*cursor) else {
                    break None;
                };
                *cursor += 1;
                match index[w] {
                    None => break Some(w),
                    Some(i) if on_stack[w] => low[v] = low[v].min(i),
                    Some(_) => {}
                }
            };
            if let Some(w) = unvisited {
                work.push((w, 0));
                continue;
            }
            if Some(low[v]) == index[v] {
                let mut scc = Vec::new();
                while let Some(w) = stack.pop() {
                    on_stack[w] = false;
                    scc.push(w);
                    if w == v {
                        break;
                    }
                }
                sccs.push(scc);
            }
            work.pop();
        }
    }
    sccs
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A deeply linear dependency chain `r_0 → r_1 → ... → r_{N-1}` would
    /// previously blow the thread stack via recursive `strongconnect`.
    /// The iterative implementation is bounded only by heap.
    #[test]
    fn deep_linear_chain_does_not_overflow_stack() {
        const N: usize = 5_000;

        let mut graph = DependencyGraph {
            positive_edges: HashMap::new(),
            negative_edges: HashMap::new(),
            all_rules: HashSet::new(),
        };
        for i in 0..N {
            let name = format!("r_{i}");
            graph.all_rules.insert(name.clone());
            if i + 1 < N {
                let next = format!("r_{}", i + 1);
                graph.positive_edges.entry(name).or_default().insert(next);
            }
        }

        let result = stratify(&graph).expect("stratify must succeed for an acyclic chain");
        assert_eq!(result.sccs.len(), N, "each rule should be its own SCC");
        assert!(
            result.is_recursive.iter().all(|&r| !r),
            "no rule should be flagged recursive in a pure chain"
        );
    }

    /// Mutual recursion `a ⇄ b` should collapse to a single SCC and be
    /// flagged as recursive (same behaviour as the previous recursive
    /// implementation).
    #[test]
    fn two_cycle_collapses_to_one_recursive_scc() {
        let mut graph = DependencyGraph {
            positive_edges: HashMap::new(),
            negative_edges: HashMap::new(),
            all_rules: HashSet::new(),
        };
        graph.all_rules.insert("a".to_owned());
        graph.all_rules.insert("b".to_owned());
        graph
            .positive_edges
            .entry("a".to_owned())
            .or_default()
            .insert("b".to_owned());
        graph
            .positive_edges
            .entry("b".to_owned())
            .or_default()
            .insert("a".to_owned());

        let result = stratify(&graph).expect("stratify must succeed");
        assert_eq!(result.sccs.len(), 1);
        assert_eq!(result.sccs[0].len(), 2);
        assert!(result.is_recursive[0]);
    }
}
