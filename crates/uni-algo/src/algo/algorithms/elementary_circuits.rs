// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Elementary Circuits Algorithm (Johnson's Algorithm).
//!
//! Finds all elementary circuits (cycles) in a directed graph.
//! Uses Johnson's algorithm with SCC decomposition optimization.

use crate::algo::GraphProjection;
use crate::algo::algorithms::{Algorithm, Scc, SccConfig, on_growing_stack};
use crate::algo::interrupt::checkpoint;
use crate::algo::notices::notice;
use std::collections::{HashMap, HashSet};
use uni_common::core::id::Vid;

pub struct ElementaryCircuits;

#[derive(Debug, Clone)]
pub struct ElementaryCircuitsConfig {
    pub min_length: usize,
    pub max_length: usize,
    pub limit: usize,
}

impl Default for ElementaryCircuitsConfig {
    fn default() -> Self {
        Self {
            min_length: 2,  // Simple cycle > 1 node? Or self loop allowed? Usually > 0.
            max_length: 10, // Limit depth to avoid explosion
            limit: 1000,
        }
    }
}

pub struct ElementaryCircuitsResult {
    pub cycles: Vec<Vec<Vid>>,
}

impl Algorithm for ElementaryCircuits {
    type Config = ElementaryCircuitsConfig;
    type Result = ElementaryCircuitsResult;

    fn name() -> &'static str {
        "elementary_circuits"
    }

    fn run(graph: &GraphProjection, config: Self::Config) -> Self::Result {
        let mut search = Search::new(graph, &config);
        // Every circuit is in one strongly connected component. They are taken
        // in the order of their least slots, so that a cut answer is the same
        // each time.
        for nodes in &components(graph, &mut search.component) {
            search.enter(nodes);
            // The circuits whose least node is `start`: those through it and
            // nodes above it.
            for &start in nodes {
                if search.is_done() {
                    break;
                }
                if search.rest[start as usize] {
                    search.circuit(start, start);
                    search.blocked.clear();
                    search.block_map.clear();
                    search.leave_out(start);
                }
            }
        }
        search.finish()
    }
}

/// The nodes of each strongly connected component in ascending order, the
/// components by their least node. `of` gets every slot's index in the result.
fn components(graph: &GraphProjection, of: &mut [usize]) -> Vec<Vec<u32>> {
    let mut ids = vec![0u64; graph.vertex_count()];
    for (vid, id) in Scc::run(graph, SccConfig::default()).components {
        if let Some(slot) = graph.to_slot(vid) {
            ids[slot as usize] = id;
        }
    }
    let mut nodes: Vec<Vec<u32>> = Vec::new();
    let mut index_of: HashMap<u64, usize> = HashMap::new();
    for (slot, id) in (0u32..).zip(ids) {
        let next = nodes.len();
        let index = *index_of.entry(id).or_insert(next);
        if index == next {
            nodes.push(Vec::new());
        }
        nodes[index].push(slot);
        of[slot as usize] = index;
    }
    nodes
}

struct Search<'a> {
    graph: &'a GraphProjection,
    config: &'a ElementaryCircuitsConfig,
    /// One more than `limit`, which shows that there are more.
    wanted: usize,
    cycles: Vec<Vec<Vid>>,
    /// Whether `max_length` ended a way that could have gone on.
    cut_by_length: bool,
    /// The strongly connected component of every slot.
    component: Vec<usize>,
    /// Whether a slot is part of what is still searched.
    rest: Vec<bool>,
    /// How many edges of that part lead to a slot.
    incoming: Vec<u32>,
    stack: Vec<Vid>,
    blocked: HashSet<u32>,
    block_map: HashMap<u32, HashSet<u32>>,
}

impl<'a> Search<'a> {
    fn new(graph: &'a GraphProjection, config: &'a ElementaryCircuitsConfig) -> Self {
        let n = graph.vertex_count();
        Self {
            graph,
            config,
            wanted: config.limit.saturating_add(1),
            cycles: Vec::new(),
            cut_by_length: false,
            component: vec![0; n],
            rest: vec![false; n],
            incoming: vec![0; n],
            stack: Vec::new(),
            blocked: HashSet::new(),
            block_map: HashMap::new(),
        }
    }

    fn is_done(&self) -> bool {
        self.cycles.len() >= self.wanted
    }

    /// Makes the component of `nodes` the part that is searched.
    fn enter(&mut self, nodes: &[u32]) {
        for &u in nodes {
            self.rest[u as usize] = true;
            for &v in self.graph.out_neighbors(u) {
                if self.component[v as usize] == self.component[u as usize] {
                    self.incoming[v as usize] += 1;
                }
            }
        }
        // A node alone, without an edge to itself.
        if let [only] = *nodes
            && self.incoming[only as usize] == 0
        {
            self.rest[only as usize] = false;
        }
    }

    /// Takes `u` out of the part that is searched, and with it every node that
    /// no edge leads to any more. Such a node is on no circuit; without this,
    /// each node of a long ring would be a start whose way ends in nothing.
    fn leave_out(&mut self, u: u32) {
        self.rest[u as usize] = false;
        let mut pending = vec![u];
        while let Some(u) = pending.pop() {
            for &v in self.graph.out_neighbors(u) {
                if !self.contains(v, u) {
                    continue;
                }
                self.incoming[v as usize] -= 1;
                if self.incoming[v as usize] == 0 {
                    self.rest[v as usize] = false;
                    pending.push(v);
                }
            }
        }
    }

    /// Whether `v` is in the part that is searched, which `from` is or was in.
    fn contains(&self, v: u32, from: u32) -> bool {
        self.rest[v as usize] && self.component[v as usize] == self.component[from as usize]
    }

    /// Follows every way on from `u`, the last node of the stack once pushed,
    /// and keeps the circuits that end at `start`.
    ///
    /// Returns whether another way may still pass through `u`: a circuit was
    /// found from here, whatever its length, or `max_length` ended a way
    /// before it could show that there is none. The second matters to every
    /// node on the way: one that stays blocked hides a shorter circuit through
    /// it.
    fn circuit(&mut self, u: u32, start: u32) -> bool {
        checkpoint();
        if self.is_done() {
            return false;
        }
        self.stack.push(self.graph.to_vid(u));
        self.blocked.insert(u);
        let mut open = false;

        let graph = self.graph;
        for &v in graph.out_neighbors(u) {
            if !self.contains(v, start) {
                continue;
            }
            if v == start {
                open = true;
                let length = self.stack.len();
                if (self.config.min_length..=self.config.max_length).contains(&length)
                    && !self.is_done()
                {
                    self.cycles.push(self.stack.clone());
                }
            } else if !self.blocked.contains(&v) {
                if self.stack.len() < self.config.max_length {
                    open |= on_growing_stack(|| self.circuit(v, start));
                } else {
                    self.cut_by_length = true;
                    open = true;
                }
            }
        }

        if open {
            unblock(u, &mut self.blocked, &mut self.block_map);
        } else {
            for &v in graph.out_neighbors(u) {
                if self.contains(v, start) {
                    self.block_map.entry(v).or_default().insert(u);
                }
            }
        }
        self.stack.pop();
        open
    }

    /// The circuits, with a notice of what cut them.
    fn finish(mut self) -> ElementaryCircuitsResult {
        let ElementaryCircuitsConfig {
            min_length: _,
            max_length,
            limit,
        } = *self.config;
        if self.cycles.len() > limit {
            self.cycles.truncate(limit);
            notice(|| {
                format!("there are more circuits than the {limit} returned; raise limit for more")
            });
        } else if self.cut_by_length {
            notice(|| {
                format!(
                    "circuits of more than {max_length} nodes were not searched for; \
                     raise maxLength to find them"
                )
            });
        }
        ElementaryCircuitsResult {
            cycles: self.cycles,
        }
    }
}

fn unblock(u: u32, blocked: &mut HashSet<u32>, block_map: &mut HashMap<u32, HashSet<u32>>) {
    let mut pending = vec![u];
    while let Some(u) = pending.pop() {
        blocked.remove(&u);
        if let Some(list) = block_map.remove(&u) {
            pending.extend(list.into_iter().filter(|w| blocked.contains(w)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::test_utils::build_test_graph;

    #[test]
    fn test_elementary_circuits() {
        // 0->1->2->0 (Cycle 1)
        // 1->2->1 (Cycle 2 - nested)
        // 0->1, 1->2, 2->0, 2->1

        let vids = vec![Vid::from(0), Vid::from(1), Vid::from(2)];
        let edges = vec![
            (Vid::from(0), Vid::from(1)),
            (Vid::from(1), Vid::from(2)),
            (Vid::from(2), Vid::from(0)),
            (Vid::from(2), Vid::from(1)),
        ];
        let graph = build_test_graph(vids, edges);

        let config = ElementaryCircuitsConfig {
            min_length: 2,
            ..Default::default()
        };
        let result = ElementaryCircuits::run(&graph, config);

        assert_eq!(result.cycles.len(), 2);
        // Cycles: [0,1,2], [1,2]
    }
}
