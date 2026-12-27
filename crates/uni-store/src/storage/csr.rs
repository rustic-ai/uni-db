// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Compressed Sparse Row (CSR) representation of adjacency.
//!
//! In the new storage model, CSR uses DenseIdx for internal indexing.
//! VidRemapper handles the mapping between sparse VIDs and dense indices.

use crate::runtime::VidRemapper;
use uni_common::core::id::{DenseIdx, Eid, Vid};

/// Where the entries of each vertex start, in an array of entries sorted by
/// vertex.
///
/// Ids are handed out in sequence, so an array indexed by the raw VID is dense
/// and answers in one step. An id read from a store is not to be trusted to be
/// one of those: one row with VID 2^40 asked for four terabytes, which aborted
/// the process at every read. The array therefore covers the ids below a bound
/// that depends on the number of entries, and the few above it are searched.
#[derive(Clone, Debug)]
struct VertexOffsets {
    /// `dense[v]..dense[v + 1]` for each vertex below `dense.len() - 1`.
    dense: Vec<u32>,
    /// `(vid, start)` of each vertex with an entry above those, ascending; an
    /// entry range ends where the next starts.
    above: Vec<(u64, u32)>,
    /// How many entries there are.
    len: u32,
}

impl VertexOffsets {
    /// Vertices the array covers whatever the number of entries: 4 MB.
    const MIN_DENSE: usize = 1 << 20;
    /// Vertices it covers for each entry. An entry is 24 bytes, so the array
    /// is at most some ten times the entries it indexes.
    const DENSE_PER_ENTRY: usize = 64;

    /// The offsets of entries whose vertices are `vids`, ascending.
    ///
    /// # Panics
    ///
    /// Panics for 2^32 entries or more.
    fn new(vids: impl ExactSizeIterator<Item = u64> + Clone) -> Self {
        let len = u32::try_from(vids.len()).expect("a CSR holds fewer than 2^32 entries");
        let bound = vids
            .len()
            .saturating_mul(Self::DENSE_PER_ENTRY)
            .max(Self::MIN_DENSE) as u64;
        let covered = vids
            .clone()
            .last()
            .map_or(0, |highest| highest.saturating_add(1).min(bound));

        let mut dense = vec![0u32; covered as usize + 1];
        let mut above: Vec<(u64, u32)> = Vec::new();
        for (start, vid) in (0u32..).zip(vids) {
            if vid < covered {
                dense[vid as usize + 1] = start + 1;
            } else if above.last().is_none_or(|&(last, _)| last != vid) {
                above.push((vid, start));
            }
        }
        // A vertex without entries ends where the one before it does.
        let mut end = 0;
        for offset in &mut dense {
            end = end.max(*offset);
            *offset = end;
        }
        Self { dense, above, len }
    }

    /// The entries of `vid`.
    #[inline]
    fn range(&self, vid: Vid) -> std::ops::Range<usize> {
        let vid = vid.as_u64();
        if vid < (self.dense.len() - 1) as u64 {
            let vid = vid as usize;
            return self.dense[vid] as usize..self.dense[vid + 1] as usize;
        }
        self.range_above(vid)
    }

    #[cold]
    fn range_above(&self, vid: u64) -> std::ops::Range<usize> {
        match self.above.binary_search_by_key(&vid, |&(v, _)| v) {
            Ok(i) => {
                let end = self.above.get(i + 1).map_or(self.len, |&(_, start)| start);
                self.above[i].1 as usize..end as usize
            }
            Err(_) => 0..0,
        }
    }

    /// The vertices with at least one entry, ascending.
    fn vids(&self) -> impl Iterator<Item = Vid> + '_ {
        let dense = self
            .dense
            .windows(2)
            .enumerate()
            .filter(|(_, w)| w[1] > w[0])
            .map(|(vid, _)| Vid::from(vid as u64));
        dense.chain(self.above.iter().map(|&(vid, _)| Vid::from(vid)))
    }

    /// Heap bytes allocated.
    fn capacity_bytes(&self) -> usize {
        self.dense.capacity() * size_of::<u32>() + self.above.capacity() * size_of::<(u64, u32)>()
    }
}

/// Compressed Sparse Row (CSR) representation of adjacency
///
/// Optimized for:
/// 1. Low memory footprint (offsets are u32)
/// 2. O(1) neighbor lookup using DenseIdx
/// 3. CPU cache locality (contiguous memory)
///
/// Note: CSR uses DenseIdx internally. Use VidRemapper to convert Vid ↔ DenseIdx.
#[derive(Clone)]
pub struct CompressedSparseRow {
    /// Where each vertex's neighbors are, by the vertex's index: its DenseIdx,
    /// or its raw VID in a CSR from [`Self::new`].
    offsets: VertexOffsets,

    /// Flattened neighbor list (stored as DenseIdx for internal operations)
    neighbors: Vec<DenseIdx>,

    /// Neighbor VIDs (for when caller needs actual VIDs)
    neighbor_vids: Vec<Vid>,

    /// Edge IDs parallel to neighbors
    edge_ids: Vec<Eid>,
}

impl CompressedSparseRow {
    /// Creates a new CSR from a list of edges.
    ///
    /// # Arguments
    /// * `entries` - List of (src_vid, dst_vid, eid) tuples
    /// * `remapper` - Mutable remapper that will be populated with all VIDs
    ///
    /// Returns the CSR with all vertices remapped to dense indices.
    pub fn from_edges(entries: Vec<(Vid, Vid, Eid)>, remapper: &mut VidRemapper) -> Self {
        if entries.is_empty() {
            return Self {
                offsets: VertexOffsets::new(std::iter::empty()),
                neighbors: Vec::new(),
                neighbor_vids: Vec::new(),
                edge_ids: Vec::new(),
            };
        }

        // First pass: insert all VIDs into remapper
        for (src, dst, _) in &entries {
            remapper.insert(*src);
            remapper.insert(*dst);
        }

        // Convert to (dense_src, dst_vid, eid) and sort by src
        let mut edges: Vec<(DenseIdx, Vid, Eid)> = entries
            .iter()
            .map(|(src, dst, eid)| (remapper.to_dense(*src).unwrap(), *dst, *eid))
            .collect();

        edges.sort_by_key(|(src, _, _)| *src);

        let offsets = VertexOffsets::new(edges.iter().map(|(src, _, _)| u64::from(src.as_u32())));
        let mut neighbors = Vec::with_capacity(edges.len());
        let mut neighbor_vids = Vec::with_capacity(edges.len());
        let mut edge_ids = Vec::with_capacity(edges.len());
        for (_, dst_vid, eid) in edges {
            neighbors.push(remapper.to_dense(dst_vid).unwrap());
            neighbor_vids.push(dst_vid);
            edge_ids.push(eid);
        }

        Self {
            offsets,
            neighbors,
            neighbor_vids,
            edge_ids,
        }
    }

    /// Creates a CSR from pre-sorted edges with src as u64 offset.
    ///
    /// Entries are (src_offset, neighbor_vid, eid).
    pub fn new(entries: Vec<(u64, Vid, Eid)>) -> Self {
        if entries.is_empty() {
            return Self {
                offsets: VertexOffsets::new(std::iter::empty()),
                neighbors: Vec::new(),
                neighbor_vids: Vec::new(),
                edge_ids: Vec::new(),
            };
        }

        // Sort by src_offset
        let mut sorted = entries;
        sorted.sort_by_key(|(src, _, _)| *src);

        let offsets = VertexOffsets::new(sorted.iter().map(|(src, _, _)| *src));
        let mut neighbors = Vec::with_capacity(sorted.len());
        let mut neighbor_vids = Vec::with_capacity(sorted.len());
        let mut edge_ids = Vec::with_capacity(sorted.len());

        for (_, neighbor, eid) in sorted {
            // Store neighbor as DenseIdx (using VID's raw value as dense index).
            // This legacy dense index is a u32; a VID >= 2^32 cannot be
            // represented here. The full-width VID is preserved in
            // `neighbor_vids` (returned by `get_neighbors`), so rather than
            // silently wrapping the raw value (corrupting the dense slice), we
            // enforce the domain with a loud, documented failure. (review H13)
            let dense = u32::try_from(neighbor.as_u64()).expect(
                "CompressedSparseRow dense index is u32; VID exceeds u32 range \
                 (use MainCsr/VidRemapper for full-width VIDs)",
            );
            neighbors.push(DenseIdx::new(dense));
            neighbor_vids.push(neighbor);
            edge_ids.push(eid);
        }

        Self {
            offsets,
            neighbors,
            neighbor_vids,
            edge_ids,
        }
    }

    /// O(1) neighbor lookup using DenseIdx.
    ///
    /// Returns slices of (neighbor dense indices, neighbor VIDs, edge IDs).
    pub fn get_neighbors_dense(&self, idx: DenseIdx) -> (&[DenseIdx], &[Vid], &[Eid]) {
        let range = self.offsets.range(Vid::from(u64::from(idx.as_u32())));
        (
            &self.neighbors[range.clone()],
            &self.neighbor_vids[range.clone()],
            &self.edge_ids[range],
        )
    }

    /// O(1) neighbor lookup using Vid directly.
    ///
    /// Looks up using VID's raw value as offset.
    /// Returns slices of (neighbor VIDs, edge IDs).
    pub fn get_neighbors(&self, vid: Vid) -> (&[Vid], &[Eid]) {
        let range = self.offsets.range(vid);
        (&self.neighbor_vids[range.clone()], &self.edge_ids[range])
    }

    /// Approximate memory usage in bytes.
    pub fn memory_usage(&self) -> usize {
        self.offsets.capacity_bytes()
            + self.neighbors.len() * 4
            + self.neighbor_vids.len() * 8
            + self.edge_ids.len() * 8
    }

    /// Returns the number of vertices with at least one edge.
    pub fn num_vertices(&self) -> usize {
        self.offsets.vids().count()
    }

    /// Returns the number of edges in the CSR.
    pub fn num_edges(&self) -> usize {
        self.edge_ids.len()
    }

    /// Iterate over all edges in the CSR.
    /// Returns iterator over (src_offset, dst_vid, eid).
    pub fn iter_all(&self) -> impl Iterator<Item = (u64, Vid, Eid)> + '_ {
        self.offsets.vids().flat_map(move |vid| {
            let (neighbors, edges) = self.get_neighbors(vid);
            neighbors
                .iter()
                .zip(edges)
                .map(move |(neighbor, eid)| (vid.as_u64(), *neighbor, *eid))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_csr_from_edges() {
        let mut remapper = VidRemapper::new();

        let edges = vec![
            (Vid::new(100), Vid::new(200), Eid::new(1)),
            (Vid::new(100), Vid::new(300), Eid::new(2)),
            (Vid::new(200), Vid::new(300), Eid::new(3)),
        ];

        let csr = CompressedSparseRow::from_edges(edges, &mut remapper);

        // Check remapper has all VIDs
        assert_eq!(remapper.len(), 3);
        assert!(remapper.contains(Vid::new(100)));
        assert!(remapper.contains(Vid::new(200)));
        assert!(remapper.contains(Vid::new(300)));

        // Check neighbors for vid=100
        let idx100 = remapper.to_dense(Vid::new(100)).unwrap();
        let (_, vids, eids) = csr.get_neighbors_dense(idx100);
        assert_eq!(vids.len(), 2);
        assert_eq!(eids.len(), 2);
    }

    #[test]
    fn test_csr_empty() {
        let mut remapper = VidRemapper::new();
        let csr = CompressedSparseRow::from_edges(vec![], &mut remapper);
        assert_eq!(csr.num_edges(), 0);
    }
}

/// Entry in a versioned CSR that tracks when each edge was created.
#[derive(Debug, Clone, Copy)]
pub struct CsrEdgeEntry {
    /// Neighbor vertex ID.
    pub neighbor_vid: Vid,
    /// Edge ID.
    pub eid: Eid,
    /// Version at which this edge was created.
    pub created_version: u64,
}

/// Versioned CSR for the dual-CSR adjacency architecture.
///
/// Stores adjacency with per-edge version metadata, enabling
/// snapshot queries that filter by version without rebuilding.
/// Uses VID raw values as offsets (same as [`CompressedSparseRow`]).
#[derive(Clone)]
pub struct MainCsr {
    /// Where each vertex's entries are.
    offsets: VertexOffsets,
    /// Flattened entries with version metadata.
    entries: Vec<CsrEdgeEntry>,
}

impl MainCsr {
    /// Creates a MainCsr from versioned edge entries.
    ///
    /// # Arguments
    /// * `raw` - (src_offset, neighbor_vid, eid, created_version) tuples
    pub fn from_edge_entries(mut raw: Vec<(u64, Vid, Eid, u64)>) -> Self {
        raw.sort_by_key(|(src, _, _, _)| *src);
        let offsets = VertexOffsets::new(raw.iter().map(|(src, _, _, _)| *src));
        let entries = raw
            .into_iter()
            .map(|(_, neighbor_vid, eid, created_version)| CsrEdgeEntry {
                neighbor_vid,
                eid,
                created_version,
            })
            .collect();
        Self { offsets, entries }
    }

    /// O(1) versioned entry lookup by VID.
    pub fn get_entries(&self, vid: Vid) -> &[CsrEdgeEntry] {
        &self.entries[self.offsets.range(vid)]
    }

    /// O(1) neighbor lookup (ignores version).
    pub fn get_neighbors_unversioned(&self, vid: Vid) -> (Vec<Vid>, Vec<Eid>) {
        let entries = self.get_entries(vid);
        let vids: Vec<Vid> = entries.iter().map(|e| e.neighbor_vid).collect();
        let eids: Vec<Eid> = entries.iter().map(|e| e.eid).collect();
        (vids, eids)
    }

    /// Heap bytes this CSR holds: the allocated capacity of its vectors.
    ///
    /// Capacity rather than length, since the allocation is what the process
    /// holds. This is the figure the adjacency cache budget is charged.
    pub fn memory_usage(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.offsets.capacity_bytes()
            + self.entries.capacity() * std::mem::size_of::<CsrEdgeEntry>()
    }

    /// Returns the number of edges.
    pub fn num_edges(&self) -> usize {
        self.entries.len()
    }

    /// Returns the number of vertices with at least one edge.
    pub fn num_vertices(&self) -> usize {
        self.offsets.vids().count()
    }

    /// The vertices with at least one entry, any version, in ascending order.
    ///
    /// Exactly the vids for which [`Self::get_entries`] is non-empty, so a
    /// caller that wants every vertex a read of this CSR can return neighbors
    /// for may enumerate them here instead of probing every vid.
    pub fn vids_with_entries(&self) -> impl Iterator<Item = Vid> + '_ {
        self.offsets.vids()
    }
}

#[cfg(test)]
mod main_csr_tests {
    use super::*;

    #[test]
    fn test_main_csr_basic() {
        let entries = vec![
            (0u64, Vid::new(1), Eid::new(100), 1u64),
            (0u64, Vid::new(2), Eid::new(101), 2u64),
            (1u64, Vid::new(2), Eid::new(102), 1u64),
        ];

        let csr = MainCsr::from_edge_entries(entries);

        let e0 = csr.get_entries(Vid::new(0));
        assert_eq!(e0.len(), 2);
        assert_eq!(e0[0].neighbor_vid, Vid::new(1));
        assert_eq!(e0[0].created_version, 1);
        assert_eq!(e0[1].neighbor_vid, Vid::new(2));

        let e1 = csr.get_entries(Vid::new(1));
        assert_eq!(e1.len(), 1);
        assert_eq!(e1[0].eid, Eid::new(102));
    }

    #[test]
    fn test_main_csr_empty() {
        let csr = MainCsr::from_edge_entries(vec![]);
        assert_eq!(csr.num_edges(), 0);
        assert_eq!(csr.get_entries(Vid::new(0)).len(), 0);
    }

    #[test]
    fn test_main_csr_get_neighbors() {
        let entries = vec![
            (0u64, Vid::new(10), Eid::new(100), 1u64),
            (0u64, Vid::new(20), Eid::new(101), 2u64),
        ];
        let csr = MainCsr::from_edge_entries(entries);
        let (vids, eids) = csr.get_neighbors_unversioned(Vid::new(0));
        assert_eq!(vids, vec![Vid::new(10), Vid::new(20)]);
        assert_eq!(eids, vec![Eid::new(100), Eid::new(101)]);
    }

    /// One huge id costs its own entries, and every other vertex keeps its.
    #[test]
    fn a_huge_vid_is_looked_up_without_an_array_of_its_size() {
        let far = [1u64 << 40, (1 << 40) + 7, i64::MAX as u64, u64::MAX];
        let mut raw = vec![
            (0, Vid::new(1), Eid::new(1), 1),
            (3, Vid::new(2), Eid::new(2), 1),
        ];
        for (i, &vid) in far.iter().enumerate() {
            for n in 0..=i as u64 {
                raw.push((vid, Vid::new(n), Eid::new(100 * (i as u64 + 1) + n), 1));
            }
        }
        raw.reverse();
        let csr = MainCsr::from_edge_entries(raw);
        for (i, &vid) in far.iter().enumerate() {
            assert_eq!(csr.get_entries(Vid::new(vid)).len(), i + 1, "{vid}");
        }
        let lens = |vids: [u64; 5]| vids.map(|v| csr.get_entries(Vid::new(v)).len());
        assert_eq!(lens([0, 1, 2, 3, 4]), [1, 0, 0, 1, 0]);
        assert_eq!(
            lens([1 << 19, 1 << 21, (1 << 40) - 1, (1 << 40) + 1, u64::MAX - 1]),
            [0; 5]
        );
        let vids: Vec<u64> = csr.vids_with_entries().map(|v| v.as_u64()).collect();
        assert_eq!(vids, [&[0, 3][..], &far].concat());
        assert!(csr.memory_usage() < 8 << 20, "{}", csr.memory_usage());
    }

    /// Ids handed out in sequence are answered by the array alone.
    #[test]
    fn sequential_ids_are_all_in_the_array() {
        let n = 3 << 20;
        let raw = (0..n)
            .step_by(40)
            .map(|v| (v, Vid::new(v), Eid::new(v), 1))
            .collect();
        let csr = MainCsr::from_edge_entries(raw);
        assert!(csr.offsets.above.is_empty());
        assert_eq!(csr.get_entries(Vid::new(40 << 10)).len(), 1);
        assert!(csr.get_entries(Vid::new((40 << 10) + 1)).is_empty());
    }

    /// H13: a neighbor VID beyond u32 range must NOT be silently truncated into
    /// the legacy dense-index slice — it fails loudly instead.
    #[test]
    #[should_panic(expected = "VID exceeds u32 range")]
    fn test_csr_new_rejects_vid_beyond_u32() {
        let big = Vid::new(1u64 << 33); // > u32::MAX
        let _ = CompressedSparseRow::new(vec![(0u64, big, Eid::new(1))]);
    }
}
