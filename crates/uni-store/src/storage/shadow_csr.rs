// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Shadow CSR for time-travel deleted edge tracking.
//!
//! Stores edges that have been deleted from the Main CSR along with
//! their version lifecycle (created_version, deleted_version). Only
//! queried during snapshot/time-travel reads — never on the hot path.

use crate::storage::direction::Direction;
use dashmap::DashMap;
use std::collections::{HashMap, HashSet};
use uni_common::core::id::{Eid, Vid};

/// A deleted edge with version range for time-travel reconstruction.
#[derive(Clone, Debug)]
pub struct ShadowEdge {
    /// Neighbor vertex ID.
    pub neighbor_vid: Vid,
    /// Edge ID.
    pub eid: Eid,
    /// Edge type ID (bit 31 = 0 for schema'd, 1 for schemaless).
    pub edge_type: u32,
    /// The lowest version known to have created this edge.
    ///
    /// `None` when no layer that recorded the deletion held the edge: it was
    /// created and deleted between two steps that move edges between layers,
    /// or its creation is in storage and the next warm supplies it. No reader
    /// is shown such an entry. Reading "not known" as version 0, which every
    /// reader admits, showed an open transaction edges created after it began.
    pub created_version: Option<u64>,
    /// Version at which this edge was deleted.
    pub deleted_version: u64,
}

/// Shadow CSR storing deleted edges with their version lifecycle.
///
/// Only queried during snapshot/time-travel reads. Uses `HashMap`
/// rather than packed CSR because deleted edges are typically few,
/// append-heavy, and never on the regular query hot path.
pub struct ShadowCsr {
    /// `(edge_type, direction) -> vid -> Vec<ShadowEdge>`.
    /// Edge type is u32 with bit 31 = 0 for schema'd, 1 for schemaless.
    entries: DashMap<(u32, Direction), HashMap<Vid, Vec<ShadowEdge>>>,
}

impl ShadowCsr {
    /// Creates an empty shadow CSR.
    pub fn new() -> Self {
        Self {
            entries: DashMap::new(),
        }
    }

    /// Records a deleted edge with its version lifecycle, merging a repeat into
    /// the entry already recorded.
    ///
    /// The dedup is load-bearing, not tidiness. `AdjacencyManager::warm` pushes
    /// a shadow entry for every `op == 1` row it scans out of the L1 delta, and
    /// unlike `warm_coalesced` it has no `has_csr` short-circuit — so each warm
    /// of the same `(edge_type, direction)` re-pushed the *entire* delete
    /// history. Growth was therefore unbounded in the number of warms rather
    /// than in the number of deletes, and invisible to the cache budget.
    ///
    /// `Eid` identifies the edge, and a given edge has one deletion, so all a
    /// same-eid repeat can add is an earlier creation: a compaction of a type
    /// without a CSR knows only what the overlay held, and the warm that
    /// follows finds the creation in storage. The lowest known version is kept.
    pub fn add_deleted_edge(&self, src_vid: Vid, edge: ShadowEdge, direction: Direction) {
        let mut bucket = self.entries.entry((edge.edge_type, direction)).or_default();
        let edges = bucket.entry(src_vid).or_default();
        match edges.iter_mut().find(|e| e.eid == edge.eid) {
            Some(known) => {
                known.created_version = match (known.created_version, edge.created_version) {
                    (Some(a), Some(b)) => Some(a.min(b)),
                    (a, b) => a.or(b),
                };
            }
            None => edges.push(edge),
        }
    }

    /// Drops every entry.
    pub fn clear(&self) {
        self.entries.clear();
    }

    /// Total shadow entries retained, across every key.
    ///
    /// Exposed so retention is observable directly. `current_bytes` in
    /// `AdjacencyManager` tracks only the main CSR, so `memory_usage` folds in
    /// [`Self::approx_bytes`] rather than counting shadow entries
    /// incrementally.
    pub fn entry_count(&self) -> usize {
        self.entries
            .iter()
            .map(|kv| kv.value().values().map(Vec::len).sum::<usize>())
            .sum()
    }

    /// Approximate retained bytes, for the same observability reason.
    pub fn approx_bytes(&self) -> usize {
        self.entry_count() * std::mem::size_of::<ShadowEdge>()
    }

    /// Returns edges that were alive at the given `version`.
    ///
    /// An edge is considered alive at `version` when
    /// `created_version <= version < deleted_version`; one whose creation is
    /// not known is not reported.
    pub fn get_entries_at_version(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        version: u64,
    ) -> Vec<(Vid, Eid)> {
        let mut result = Vec::new();

        if let Some(map) = self.entries.get(&(edge_type, direction))
            && let Some(edges) = map.get(&vid)
        {
            for edge in edges {
                if edge
                    .created_version
                    .is_some_and(|created| created <= version)
                    && edge.deleted_version > version
                {
                    result.push((edge.neighbor_vid, edge.eid));
                }
            }
        }

        result
    }

    /// Returns edges a reader with `visibility` sees: those whose creating
    /// version it admits and whose deleting version it does not.
    ///
    /// With nothing hidden this is [`Self::get_entries_at_version`] at the
    /// visibility's ceiling.
    pub fn get_entries_visible(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        visibility: &crate::storage::bulk_gate::RowVisibility,
    ) -> Vec<(Vid, Eid)> {
        let mut result = Vec::new();
        if let Some(map) = self.entries.get(&(edge_type, direction))
            && let Some(edges) = map.get(&vid)
        {
            for edge in edges {
                if edge
                    .created_version
                    .is_some_and(|created| visibility.admits(created))
                    && !visibility.admits(edge.deleted_version)
                {
                    result.push((edge.neighbor_vid, edge.eid));
                }
            }
        }
        result
    }

    /// Adds to `out` every vertex holding a shadow entry for
    /// `(edge_type, direction)`, whatever its versions.
    ///
    /// A superset of the vertices [`Self::get_entries_at_version`] can return
    /// entries for at any version.
    pub fn collect_vids(&self, edge_type: u32, direction: Direction, out: &mut HashSet<Vid>) {
        if let Some(map) = self.entries.get(&(edge_type, direction)) {
            out.extend(
                map.iter()
                    .filter(|(_, edges)| !edges.is_empty())
                    .map(|(vid, _)| *vid),
            );
        }
    }

    /// Returns raw shadow entries for a vertex (all versions).
    pub fn get_entries(&self, vid: Vid, edge_type: u32, direction: Direction) -> Vec<ShadowEdge> {
        if let Some(map) = self.entries.get(&(edge_type, direction))
            && let Some(edges) = map.get(&vid)
        {
            return edges.clone();
        }
        Vec::new()
    }

    /// Garbage-collects shadow entries no longer needed.
    ///
    /// Removes entries where `deleted_version <= oldest_active_snapshot_version`,
    /// since no active snapshot can reference those edges.
    ///
    /// # Choosing the bound
    ///
    /// Callers must pass the floor computed by
    /// [`AdjacencyManager::gc_shadow`](crate::storage::adjacency_manager::AdjacencyManager::gc_shadow),
    /// never a raw version. The bound is narrower than "the oldest snapshot",
    /// and getting it wrong drops entries a live reader still resolves through
    /// [`Self::get_entries_at_version`]:
    ///
    /// * `StorageManager::pinned()` and `at_fork` each build a **fresh**
    ///   `AdjacencyManager` with its own empty `ShadowCsr`, so those readers
    ///   never consult this instance.
    /// * `StorageManager::pinned_at_version` **shares** the live
    ///   `AdjacencyManager`, and is the path every read-write transaction
    ///   takes.
    ///
    /// So the floor is the minimum version among in-flight `pinned_at_version`
    /// views — tracked by `PinnedVersions`, refcounted so it cannot rise while
    /// another reader holds the same version — falling back to the current
    /// version when nothing is pinned. `SnapshotManager` cannot supply this: it
    /// is a manifest reader-writer and tracks no live readers.
    pub fn gc(&self, oldest_active_snapshot_version: u64) {
        for mut entry in self.entries.iter_mut() {
            let map = entry.value_mut();
            for edge_list in map.values_mut() {
                edge_list.retain(|e| e.deleted_version > oldest_active_snapshot_version);
            }
            // Remove empty vertex entries
            map.retain(|_, edges| !edges.is_empty());
        }
    }
}

impl Default for ShadowCsr {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for ShadowCsr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let total_edges: usize = self
            .entries
            .iter()
            .map(|e| e.value().values().map(|v| v.len()).sum::<usize>())
            .sum();
        f.debug_struct("ShadowCsr")
            .field("buckets", &self.entries.len())
            .field("total_edges", &total_edges)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_shadow_edge(neighbor: u64, eid: u64, created: u64, deleted: u64) -> ShadowEdge {
        ShadowEdge {
            neighbor_vid: Vid::new(neighbor),
            eid: Eid::new(eid),
            edge_type: 1,
            created_version: Some(created),
            deleted_version: deleted,
        }
    }

    #[test]
    fn test_add_and_query() {
        let shadow = ShadowCsr::new();
        let src = Vid::new(1);

        // Edge created at v1, deleted at v5
        shadow.add_deleted_edge(src, make_shadow_edge(2, 100, 1, 5), Direction::Outgoing);

        // At v3 the edge should be visible
        let result = shadow.get_entries_at_version(src, 1, Direction::Outgoing, 3);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], (Vid::new(2), Eid::new(100)));

        // At v5 the edge is deleted
        let result = shadow.get_entries_at_version(src, 1, Direction::Outgoing, 5);
        assert!(result.is_empty());

        // At v0 the edge doesn't exist yet
        let result = shadow.get_entries_at_version(src, 1, Direction::Outgoing, 0);
        assert!(result.is_empty());
    }

    /// An edge whose creation is not known is shown to nobody, until a repeat
    /// supplies it; the earliest creation wins, whatever the order.
    #[test]
    fn a_repeat_supplies_the_creation() {
        let src = Vid::new(1);
        let out = Direction::Outgoing;
        let entry = |created| ShadowEdge {
            created_version: created,
            ..make_shadow_edge(2, 100, 0, 9)
        };
        let shadow = ShadowCsr::new();
        let seen = || [2, 4, 6, 9].map(|v| shadow.get_entries_at_version(src, 1, out, v).len());
        shadow.add_deleted_edge(src, entry(None), out);
        assert_eq!(seen(), [0, 0, 0, 0]);
        for (created, want) in [
            (Some(5), [0, 0, 1, 0]),
            (None, [0, 0, 1, 0]),
            (Some(3), [0, 1, 1, 0]),
            (Some(7), [0, 1, 1, 0]),
        ] {
            shadow.add_deleted_edge(src, entry(created), out);
            assert_eq!(seen(), want, "after {created:?}");
        }
        assert_eq!(shadow.entry_count(), 1);
    }

    #[test]
    fn test_gc_removes_old_entries() {
        let shadow = ShadowCsr::new();
        let src = Vid::new(1);

        shadow.add_deleted_edge(src, make_shadow_edge(2, 100, 1, 3), Direction::Outgoing);
        shadow.add_deleted_edge(src, make_shadow_edge(3, 101, 2, 10), Direction::Outgoing);

        // GC with oldest snapshot at v5 — first entry (deleted_version=3) gets removed
        shadow.gc(5);

        let entries = shadow.get_entries(src, 1, Direction::Outgoing);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].eid, Eid::new(101));
    }

    #[test]
    fn test_empty_shadow() {
        let shadow = ShadowCsr::new();
        let result = shadow.get_entries_at_version(Vid::new(0), 1, Direction::Outgoing, 5);
        assert!(result.is_empty());
    }

    #[test]
    fn test_multiple_edges_same_vertex() {
        let shadow = ShadowCsr::new();
        let src = Vid::new(1);

        shadow.add_deleted_edge(src, make_shadow_edge(2, 100, 1, 5), Direction::Outgoing);
        shadow.add_deleted_edge(src, make_shadow_edge(3, 101, 2, 8), Direction::Outgoing);

        // At v4: both alive
        let result = shadow.get_entries_at_version(src, 1, Direction::Outgoing, 4);
        assert_eq!(result.len(), 2);

        // At v6: only second alive
        let result = shadow.get_entries_at_version(src, 1, Direction::Outgoing, 6);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1, Eid::new(101));
    }
}
