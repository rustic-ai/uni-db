// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Graph Projection - Dense CSR representation for algorithm execution.
//!
//! A `GraphProjection` is a materialized, algorithm-optimized view of a subgraph.
//! It provides:
//! - Dense vertex indexing (0..V) for efficient array-based state
//! - CSR format for cache-friendly neighbor iteration
//! - Optional reverse edges for algorithms like PageRank
//! - Optional edge weights for weighted algorithms

use crate::algo::IdMap;
use anyhow::{Result, anyhow};
use arrow_array::Array;
use std::collections::HashMap;
use uni_common::core::id::{Eid, Vid};
use uni_store::runtime::L0Manager;
use uni_store::runtime::l0_manager::SnapshotView;
use uni_store::runtime::property_manager::PropertyManager;
use uni_store::storage::direction::Direction as CacheDir;
use uni_store::storage::manager::StorageManager;

/// Edge list for CSR construction: (source_slot, destination_slot, weight) pairs.
type WeightedEdgeList = Vec<(u32, u32, f64)>;

/// CSR arrays returned by [`build_csr`]: offsets `[V+1]`, neighbor slots `[E]`,
/// optional weights `[E]`, and the co-permuted edge-property columns (each `[E]`).
type CsrParts = (Vec<u32>, Vec<u32>, Option<Vec<f64>>, Vec<Vec<f64>>);

/// Configuration for building a graph projection.
#[derive(Debug, Clone, Default)]
pub struct ProjectionConfig {
    /// Node labels to include (empty = all)
    pub node_labels: Vec<String>,
    /// Edge types to include (empty = all)
    pub edge_types: Vec<String>,
    /// Property to use as edge weight
    pub weight_property: Option<String>,
    /// Whether to build reverse edges (in_neighbors)
    pub include_reverse: bool,
    /// Vertex properties to materialize as per-vertex `[V]` f64 columns.
    pub node_properties: Vec<String>,
    /// Edge properties to materialize as per-edge `[E]` f64 columns (CSR order).
    pub edge_properties: Vec<String>,
}

/// Dense CSR representation optimized for algorithm execution.
#[derive(Debug, Clone)]
pub struct GraphProjection {
    /// Number of vertices in the projection
    pub(crate) vertex_count: usize,

    /// Outbound edges: CSR format
    pub(crate) out_offsets: Vec<u32>, // [V+1] vertex slot -> edge start
    pub(crate) out_neighbors: Vec<u32>, // [E] neighbor slots

    /// Inbound edges: CSR format (optional, for PageRank/SCC)
    pub(crate) in_offsets: Vec<u32>, // [V+1]
    pub(crate) in_neighbors: Vec<u32>, // [E]
    /// Whether the inbound CSR was built. An empty one does not tell: a graph
    /// without an edge has no inbound neighbor either.
    pub(crate) reverse_built: bool,

    /// Optional edge weights
    pub(crate) out_weights: Option<Vec<f64>>,

    /// Materialized per-vertex property columns (`[V]`, vertex-slot order),
    /// keyed by property name (issue #151). Empty unless requested at build.
    pub(crate) node_properties: std::collections::HashMap<String, Vec<f64>>,
    /// Materialized per-edge property columns (`[E]`, CSR out-edge order),
    /// keyed by property name (issue #151). Empty unless requested at build.
    pub(crate) edge_properties: std::collections::HashMap<String, Vec<f64>>,

    /// Identity mapping
    pub(crate) id_map: IdMap,
}

/// The edges [`GraphProjection::simple_neighbors`] follows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Side {
    /// Those that start at the vertex.
    Out,
    /// Those that end at it.
    In,
    /// All of them.
    Both,
}

impl GraphProjection {
    /// Number of vertices in the projection.
    #[inline]
    pub fn vertex_count(&self) -> usize {
        self.vertex_count
    }

    /// Number of edges in the projection.
    #[inline]
    pub fn edge_count(&self) -> usize {
        self.out_neighbors.len()
    }

    /// Outbound neighbors of a vertex (by slot).
    #[inline]
    pub fn out_neighbors(&self, slot: u32) -> &[u32] {
        let start = self.out_offsets[slot as usize] as usize;
        let end = self.out_offsets[slot as usize + 1] as usize;
        &self.out_neighbors[start..end]
    }

    /// Outbound degree of a vertex.
    #[inline]
    pub fn out_degree(&self, slot: u32) -> u32 {
        self.out_offsets[slot as usize + 1] - self.out_offsets[slot as usize]
    }

    /// Inbound neighbors of a vertex (by slot).
    ///
    /// Empty for every vertex if the projection was built without
    /// `include_reverse`; ask [`Self::has_reverse`] first.
    #[inline]
    pub fn in_neighbors(&self, slot: u32) -> &[u32] {
        let start = self.in_offsets[slot as usize] as usize;
        let end = self.in_offsets[slot as usize + 1] as usize;
        &self.in_neighbors[start..end]
    }

    /// Inbound degree of a vertex; 0 without the reverse edges, as for
    /// [`Self::in_neighbors`].
    #[inline]
    pub fn in_degree(&self, slot: u32) -> u32 {
        self.in_offsets[slot as usize + 1] - self.in_offsets[slot as usize]
    }

    /// The vertices `slot` shares an edge with on the given side: in ascending
    /// order, each once, without `slot` itself.
    ///
    /// A projection keeps parallel edges and self-loops, because flows and
    /// PageRank read them. An algorithm defined on a simple graph takes its
    /// neighbors and its degrees from here; the raw adjacency gave a pair with
    /// two edges a similarity of 2, and a node with a loop a triangle.
    ///
    /// Without the reverse edges, [`Side::Both`] is [`Side::Out`] and
    /// [`Side::In`] is empty.
    pub(crate) fn simple_neighbors(&self, slot: u32, side: Side) -> Vec<u32> {
        let mut neighbors = Vec::new();
        if side != Side::In {
            neighbors.extend_from_slice(self.out_neighbors(slot));
        }
        if side != Side::Out {
            neighbors.extend_from_slice(self.in_neighbors(slot));
        }
        neighbors.sort_unstable();
        neighbors.dedup();
        neighbors.retain(|&neighbor| neighbor != slot);
        neighbors
    }

    /// Get edge weight for outbound edge.
    ///
    /// Panics if projection was built without weights.
    #[inline]
    pub fn out_weight(&self, slot: u32, edge_idx: usize) -> f64 {
        let start = self.out_offsets[slot as usize] as usize;
        self.out_weights.as_ref().expect("no weights")[start + edge_idx]
    }

    /// Global index of a vertex's first outbound edge in CSR edge order.
    ///
    /// Outbound edges are numbered `0..edge_count()` in CSR layout order, so
    /// slot `u`'s `k`-th out-neighbor is edge `out_edge_start(u) + k`. This is the
    /// canonical `[E]` edge index a per-edge tensor or edge mask addresses
    /// (plugin-compute proposal §5, `Shape::E`).
    ///
    /// # Examples
    /// ```
    /// # use uni_algo::algo::projection::GraphProjection;
    /// # fn demo(g: &GraphProjection) {
    /// // The first out-edge of slot 0 is global edge index out_edge_start(0).
    /// let e0 = g.out_edge_start(0);
    /// assert_eq!(e0, 0);
    /// # }
    /// ```
    #[inline]
    pub fn out_edge_start(&self, slot: u32) -> usize {
        self.out_offsets[slot as usize] as usize
    }

    /// Check if weights are available.
    #[inline]
    pub fn has_weights(&self) -> bool {
        self.out_weights.is_some()
    }

    /// Materialized per-vertex property column (`[V]`, vertex-slot order), if the
    /// projection was built with this vertex property (issue #151).
    #[inline]
    pub fn node_property(&self, name: &str) -> Option<&[f64]> {
        self.node_properties.get(name).map(Vec::as_slice)
    }

    /// Materialized per-edge property column (`[E]`, CSR out-edge order), if the
    /// projection was built with this edge property (issue #151).
    #[inline]
    pub fn edge_property(&self, name: &str) -> Option<&[f64]> {
        self.edge_properties.get(name).map(Vec::as_slice)
    }

    /// Whether the projection was built with its reverse edges, also when it
    /// has no edge at all.
    #[inline]
    pub fn has_reverse(&self) -> bool {
        self.reverse_built
    }

    /// Map slot back to VID.
    #[inline]
    pub fn to_vid(&self, slot: u32) -> Vid {
        self.id_map.to_vid_unchecked(slot)
    }

    /// Map VID to slot.
    #[inline]
    pub fn to_slot(&self, vid: Vid) -> Option<u32> {
        self.id_map.to_slot(vid)
    }

    /// Iterate over all vertices as (slot, vid).
    pub fn vertices(&self) -> impl Iterator<Item = (u32, Vid)> + '_ {
        self.id_map.iter()
    }

    /// Memory usage in bytes.
    pub fn memory_size(&self) -> usize {
        self.out_offsets.len() * 4
            + self.out_neighbors.len() * 4
            + self.in_offsets.len() * 4
            + self.in_neighbors.len() * 4
            + self.out_weights.as_ref().map_or(0, |w| w.len() * 8)
            + self
                .node_properties
                .values()
                .map(|c| c.len() * 8)
                .sum::<usize>()
            + self
                .edge_properties
                .values()
                .map(|c| c.len() * 8)
                .sum::<usize>()
            + self.id_map.memory_size()
    }
}

use std::sync::Arc;

/// Builder for constructing a `GraphProjection` from storage.
pub struct ProjectionBuilder {
    storage: Arc<StorageManager>,
    /// L0 manager for scanning in-memory vertices not yet flushed.
    l0_manager: Option<Arc<L0Manager>>,
    /// Opt-in escape hatch for a caller that genuinely wants flushed-only data
    /// from a live storage view. Off by default — see [`Self::build`].
    allow_detached_l0: bool,
    /// The calling query's property manager (see [`Self::property_manager`]).
    property_manager: Option<Arc<PropertyManager>>,
    config: ProjectionConfig,
}

impl ProjectionBuilder {
    /// Create a new projection builder.
    pub fn new(storage: Arc<StorageManager>) -> Self {
        Self {
            storage,
            l0_manager: None,
            allow_detached_l0: false,
            property_manager: None,
            config: ProjectionConfig::default(),
        }
    }

    /// Read edge weights and properties through the calling query's property
    /// manager.
    ///
    /// Inside a transaction the builder's storage is version-pinned, and a
    /// property manager over pinned storage skips the transaction's own
    /// buffer, so the projection would read committed values where the
    /// transaction's Cypher reads its own. `None` (the default) builds one
    /// over the builder's storage.
    pub fn property_manager(mut self, property_manager: Option<Arc<PropertyManager>>) -> Self {
        self.property_manager = property_manager;
        self
    }

    /// Permit building with no L0 tier against a *live* storage view.
    ///
    /// Off by default. A live view with no L0 is the silent-degrade shape:
    /// committed-but-unflushed rows vanish and the algorithm computes correct
    /// arithmetic over stale inputs, with no error anywhere. Set this only when
    /// flushed-only data is the deliberate contract.
    pub fn allow_detached_l0(mut self, allow: bool) -> Self {
        self.allow_detached_l0 = allow;
        self
    }

    /// Set the L0 manager for scanning in-memory vertices.
    pub fn l0_manager(mut self, l0_manager: Option<Arc<L0Manager>>) -> Self {
        self.l0_manager = l0_manager;
        self
    }

    /// Set node labels to include.
    pub fn node_labels(mut self, labels: &[&str]) -> Self {
        self.config.node_labels = labels.iter().map(|s| s.to_string()).collect();
        self
    }

    /// Set edge types to include.
    pub fn edge_types(mut self, types: &[&str]) -> Self {
        self.config.edge_types = types.iter().map(|s| s.to_string()).collect();
        self
    }

    /// Set weight property.
    pub fn weight_property(mut self, prop: &str) -> Self {
        self.config.weight_property = Some(prop.to_string());
        self
    }

    /// Include reverse edges for in_neighbors access.
    pub fn include_reverse(mut self, enabled: bool) -> Self {
        self.config.include_reverse = enabled;
        self
    }

    /// Materialize these vertex properties as per-vertex `[V]` f64 columns.
    pub fn node_properties(mut self, props: &[&str]) -> Self {
        self.config.node_properties = props.iter().map(|s| s.to_string()).collect();
        self
    }

    /// Materialize these edge properties as per-edge `[E]` f64 columns (CSR order).
    pub fn edge_properties(mut self, props: &[&str]) -> Self {
        self.config.edge_properties = props.iter().map(|s| s.to_string()).collect();
        self
    }

    /// Build the projection.
    ///
    /// Isolation: the L0 tier is read through a snapshot pinned once at the
    /// start of the build, so a concurrent commit cannot rotate buffers
    /// between the Lance scan and the L0 overlay (torn projection). Lance
    /// data committed *during* the build may still be picked up by the scan
    /// — the projection is an analytics view, not a serializable read.
    pub async fn build(self) -> Result<GraphProjection> {
        // Typed intent: no L0 tier is legitimate for exactly one kind of storage
        // view — a manifest-pinned time-travel snapshot. `create_snapshot`
        // flushes before pinning, so such a view's rows are entirely in L1 and
        // the live L0 holds only post-snapshot writes that must stay invisible.
        // `snapshot_version_hwm` is `Some` iff that is the case; it deliberately
        // excludes transaction-level version pins, which DO carry L0 (see its
        // rustdoc — `version_high_water_mark` would be the wrong signal here).
        //
        // Any other detached construction is the silent-stale-read shape, so it
        // fails loud instead of quietly projecting a partially-flushed graph.
        if self.l0_manager.is_none()
            && self.storage.snapshot_version_hwm().is_none()
            && !self.allow_detached_l0
        {
            return Err(anyhow!(
                "projection has no L0 tier and its storage view is not a pinned \
                 snapshot: committed-but-unflushed rows would be silently \
                 omitted. Pass the query's L0Manager via \
                 ProjectionBuilder::l0_manager, or opt in with \
                 allow_detached_l0(true) if flushed-only data is intended."
            ));
        }

        let schema = self.storage.schema_manager().schema();

        // Pin the L0 view for the whole build. Holding the SnapshotView's
        // pin marker makes concurrent committers clone-on-freeze instead of
        // mutating the captured generation.
        let l0_snapshot = self.l0_manager.as_ref().map(|m| m.pin_snapshot());

        // 1. Resolve label and edge type IDs
        let (label_ids, edge_type_ids) = self.resolve_ids(&schema)?;

        // 2. Warm cache for all requested edge types
        // Held until the projection is built: it reads neighbors below.
        let csr_leases = self.warm_caches(&label_ids, &edge_type_ids).await?;

        // 3. Collect VIDs from storage and the pinned L0 view
        let all_vids = self
            .collect_vertices(&schema, &label_ids, l0_snapshot.as_ref())
            .await?;

        let mut id_map = IdMap::with_capacity(all_vids.len());
        for vid in all_vids {
            id_map.insert(vid);
        }
        let vertex_count = id_map.len();

        // 4. Collect edges (with weights + requested edge-property columns).
        //    The pinned L0 snapshot is threaded through so property/weight reads
        //    overlay committed-but-unflushed L0 (G12) exactly as the structure
        //    read above already does.
        let (out_edges, in_edges, out_edge_props, weight_resolved) = self
            .collect_edges(&id_map, &edge_type_ids, l0_snapshot.as_ref(), &csr_leases)
            .await?;

        // 5. Materialize requested per-vertex property columns in slot order.
        let node_properties = self
            .collect_node_properties(&id_map, l0_snapshot.as_ref())
            .await?;

        // 5b. A requested name that is declared on none of the projected
        //     labels/edge types AND resolved for none of the projected elements
        //     is a typo, not data. Left unchecked it produces an all-`NaN`
        //     column, or — worse, for a weight — a column of silent `1.0`s that
        //     is indistinguishable from real weights. Both are the
        //     plausible-but-wrong shape this contract exists to prevent.
        //
        //     Only names Tier 1 could not confirm reach the data check, so a
        //     schemaless property that genuinely resolves at runtime (via
        //     `overflow_json`) still passes. Empty element sets are skipped —
        //     nothing can be concluded from a graph with no rows.
        let label_scope = self.scoped_label_names(&schema);
        let edge_scope = self.scoped_edge_type_names(&schema);

        if vertex_count > 0 {
            for name in Self::undeclared_names(&schema, &self.config.node_properties, &label_scope)
            {
                let unresolved = node_properties
                    .get(&name)
                    .is_none_or(|col| col.iter().all(|v| !v.is_finite()));
                if unresolved {
                    return Err(anyhow!(
                        "nodeProperties `{name}` is declared on none of the projected \
                         labels [{}] and no projected vertex carries a value for it — \
                         every value would be NaN. Check the spelling, or declare it \
                         via schema().label(..).property(..).",
                        label_scope.join(", ")
                    ));
                }
            }
        }

        if !out_edges.is_empty() {
            for name in Self::undeclared_names(&schema, &self.config.edge_properties, &edge_scope) {
                let unresolved = out_edge_props
                    .iter()
                    .find(|(n, _)| *n == name)
                    .is_none_or(|(_, col)| col.iter().all(|v| !v.is_finite()));
                if unresolved {
                    return Err(anyhow!(
                        "edgeProperties `{name}` is declared on none of the projected \
                         edge types [{}] and no projected edge carries a value for it — \
                         every value would be NaN. Check the spelling, or declare it \
                         via schema().edge_type(..).property(..).",
                        edge_scope.join(", ")
                    ));
                }
            }

            if let Some(weight) = self.config.weight_property.as_deref()
                && !weight_resolved
                && !Self::undeclared_names(
                    &schema,
                    std::slice::from_ref(&weight.to_owned()),
                    &edge_scope,
                )
                .is_empty()
            {
                return Err(anyhow!(
                    "weightProperty `{weight}` is declared on none of the projected \
                     edge types [{}] and no projected edge carries a value for it — \
                     every weight would silently default to 1.0. Check the spelling, \
                     or declare it via schema().edge_type(..).property(..).",
                    edge_scope.join(", ")
                ));
            }
        }

        // Compact IdMap (drops hash map, enables binary search)
        id_map.compact();

        // Split edge-property (name, column) pairs; build_csr permutes the value
        // columns into CSR `[E]` order, then re-zip with their names.
        let (edge_prop_names, edge_prop_values): (Vec<String>, Vec<Vec<f64>>) =
            out_edge_props.into_iter().unzip();
        let (out_offsets, out_neighbors, out_weights, permuted_cols) =
            build_csr(vertex_count, &out_edges, true, &edge_prop_values);
        let edge_properties: std::collections::HashMap<String, Vec<f64>> =
            edge_prop_names.into_iter().zip(permuted_cols).collect();
        let (in_offsets, in_neighbors, _, _) = if self.config.include_reverse {
            build_csr(vertex_count, &in_edges, false, &[])
        } else {
            (vec![0; vertex_count + 1], Vec::new(), None, Vec::new())
        };

        Ok(GraphProjection {
            vertex_count,
            out_offsets,
            out_neighbors,
            in_offsets,
            in_neighbors,
            reverse_built: self.config.include_reverse,
            out_weights,
            node_properties,
            edge_properties,
            id_map,
        })
    }

    /// Resolve label and edge type IDs from configuration.
    fn resolve_ids(
        &self,
        schema: &uni_common::core::schema::Schema,
    ) -> Result<(Vec<u16>, Vec<u32>)> {
        let mut label_ids = Vec::new();
        for label_name in &self.config.node_labels {
            let meta = schema.resolve_label(label_name).ok_or_else(|| {
                anyhow!(
                    "Label {label_name} not found{}",
                    schema.label_hint(label_name)
                )
            })?;
            label_ids.push(meta.id);
        }

        let mut edge_type_ids = Vec::new();
        for type_name in &self.config.edge_types {
            let meta = schema.resolve_edge_type(type_name).ok_or_else(|| {
                anyhow!(
                    "Edge type {type_name} not found{}",
                    schema.edge_type_hint(type_name)
                )
            })?;
            edge_type_ids.push(meta.id);
        }

        // If empty, include all from schema
        if label_ids.is_empty() {
            label_ids = schema.labels.values().map(|m| m.id).collect();
        }
        if edge_type_ids.is_empty() {
            edge_type_ids = schema.edge_types.values().map(|m| m.id).collect();
        }

        Ok((label_ids, edge_type_ids))
    }

    /// Names from `requested` that no entry in `scope` declares.
    ///
    /// The rule is a **union**, not an intersection: a property declared on at
    /// least one projected label/edge type is accepted, and the entries that do
    /// not carry it yield `NaN` — the honest "no value on this label". Demanding
    /// it everywhere would break ordinary heterogeneous projections.
    ///
    /// A name declared *nowhere* is not necessarily a typo: uni-db permits
    /// schemaless properties, which land in `overflow_json` and are still
    /// readable by name. So this returns candidates for the data check in
    /// [`Self::build`] rather than an error on its own.
    fn undeclared_names(
        schema: &uni_common::core::schema::Schema,
        requested: &[String],
        scope: &[String],
    ) -> Vec<String> {
        requested
            .iter()
            .filter(|name| {
                !scope.iter().any(|owner| {
                    schema
                        .properties
                        .get(owner)
                        .is_some_and(|props| props.contains_key(name.as_str()))
                })
            })
            .cloned()
            .collect()
    }

    /// The label names this projection covers (explicit scope, else the schema).
    fn scoped_label_names(&self, schema: &uni_common::core::schema::Schema) -> Vec<String> {
        if self.config.node_labels.is_empty() {
            schema.labels.keys().cloned().collect()
        } else {
            self.config.node_labels.clone()
        }
    }

    /// The edge-type names this projection covers (explicit scope, else schema).
    fn scoped_edge_type_names(&self, schema: &uni_common::core::schema::Schema) -> Vec<String> {
        if self.config.edge_types.is_empty() {
            schema.edge_types.keys().cloned().collect()
        } else {
            self.config.edge_types.clone()
        }
    }

    /// Warm adjacency manager for all requested edge types.
    ///
    /// Returns a lease per warmed CSR; the caller holds them while it reads
    /// neighbors, so the cache budget cannot evict a CSR mid-projection.
    async fn warm_caches(
        &self,
        _label_ids: &[u16],
        edge_type_ids: &[u32],
    ) -> Result<uni_store::storage::adjacency_budget::CsrLeaseSet> {
        let mut leases = uni_store::storage::adjacency_budget::CsrLeaseSet::new();
        for &type_id in edge_type_ids {
            // A pinned view warms its own CSR at the snapshot's row-version
            // ceiling, as `ensure_adjacency_warmed` does; a live view, unfiltered.
            let edge_ver = self.storage.snapshot_version_hwm();
            leases.push(
                self.storage
                    .warm_adjacency(type_id, CacheDir::Outgoing, edge_ver)
                    .await?,
            );
            if self.config.include_reverse {
                leases.push(
                    self.storage
                        .warm_adjacency(type_id, CacheDir::Incoming, edge_ver)
                        .await?,
                );
            }
        }
        Ok(leases)
    }

    /// Collect VIDs from storage and L0 buffers.
    async fn collect_vertices(
        &self,
        schema: &uni_common::core::schema::Schema,
        label_ids: &[u16],
        l0_snapshot: Option<&uni_store::runtime::l0_manager::SnapshotView>,
    ) -> Result<Vec<Vid>> {
        let mut all_vids = Vec::new();

        for &lid in label_ids {
            let label_name = schema.label_name_by_id(lid).unwrap();
            let scan = self
                .storage
                .scan_vertex_table(label_name, &["_vid", "_version", "_deleted"], None)
                .await;
            append_scanned_vids(scan, label_name, &mut all_vids)?;
        }

        // Overlay L0 vertices (not yet flushed to Lance) from the snapshot
        // pinned at the start of the build — never from live manager
        // accessors, which can rotate mid-build under concurrent commits.
        if let Some(snapshot) = l0_snapshot {
            let label_names: Vec<&str> = label_ids
                .iter()
                .filter_map(|id| schema.label_name_by_id(*id))
                .collect();

            // Whether each vertex the buffers know is one of `label_names` now.
            // The newest buffer that says decides: a later one may have deleted
            // the vertex, or replaced the labels an older one, or storage, still
            // lists it under. Labels that were not replaced may be a part of the
            // vertex's set, so they can only say yes.
            let mut member: HashMap<Vid, bool> = HashMap::new();
            for layer in snapshot.chain().newest_first() {
                let l0 = layer.read();
                for vid in &l0.vertex_tombstones {
                    member.entry(*vid).or_insert(false);
                }
                for (vid, labels) in &l0.vertex_labels {
                    let listed = labels.iter().any(|l| label_names.contains(&l.as_str()));
                    if listed || l0.vertex_label_overwrites.contains(vid) {
                        member.entry(*vid).or_insert(listed);
                    }
                }
            }
            all_vids.retain(|vid| member.get(vid) != Some(&false));
            all_vids.extend(member.iter().filter(|(_, is)| **is).map(|(vid, _)| *vid));
        }

        // Sort and dedup to ensure IdMap is sorted for compaction
        all_vids.sort_unstable();
        all_vids.dedup();

        Ok(all_vids)
    }

    /// Collect edges from adjacency manager; `csr_leases` are the leases
    /// [`Self::warm_caches`] took, shown with each neighbor read.
    async fn collect_edges(
        &self,
        id_map: &IdMap,
        edge_type_ids: &[u32],
        l0_snapshot: Option<&uni_store::runtime::l0_manager::SnapshotView>,
        csr_leases: &uni_store::storage::adjacency_budget::CsrLeaseSet,
    ) -> Result<(
        WeightedEdgeList,
        WeightedEdgeList,
        Vec<(String, Vec<f64>)>,
        bool,
    )> {
        // Phase 1: Collect topology from AdjacencyManager
        let mut raw_out_edges = Vec::new(); // (src_slot, dst_vid, eid)
        let mut raw_in_edges = Vec::new();

        {
            // The adjacency tier holds committed edges; a reading
            // transaction's own edges and edge deletions live only in its
            // private buffer, overlaid here exactly as Cypher's expansion
            // overlays it (`overlay_l0_neighbors`).
            let tx_guard = l0_snapshot
                .and_then(|snap| snap.transaction.as_ref())
                .map(|tx| tx.read());
            let neighbors_of = |vid: Vid, type_id: u32, dir: CacheDir| {
                let mut neighbors = self.storage.neighbors(vid, type_id, dir, csr_leases);
                if let Some(tx) = tx_guard.as_deref() {
                    uni_store::runtime::l0_visibility::overlay_l0_neighbors(
                        vid,
                        type_id,
                        dir,
                        tx,
                        &mut neighbors,
                        None,
                    );
                }
                neighbors
            };

            for (src_slot, src_vid) in id_map.iter() {
                for &type_id in edge_type_ids {
                    for (dst_vid, eid) in neighbors_of(src_vid, type_id, CacheDir::Outgoing) {
                        raw_out_edges.push((src_slot, dst_vid, eid));
                    }
                    if self.config.include_reverse {
                        for (dst_vid, eid) in neighbors_of(src_vid, type_id, CacheDir::Incoming) {
                            raw_in_edges.push((src_slot, dst_vid, eid));
                        }
                    }
                }
            }

            // Inside a read-write transaction everything the projection read
            // joins the SSI read set, as a Cypher scan and expansion record
            // theirs, so a concurrent commit that changes it fails the
            // transaction's commit instead of going unnoticed.
            if let Some(read_set) = tx_guard.as_deref().and_then(|tx| tx.occ_read_set.as_ref()) {
                let mut rs = read_set.lock();
                rs.vertices.extend(id_map.iter().map(|(_, vid)| vid));
                for &(_, dst, eid) in raw_out_edges.iter().chain(raw_in_edges.iter()) {
                    rs.vertices.insert(dst);
                    rs.edges.insert(eid);
                }
            }
        }

        // Phase 2: fetch the weight property AND any requested edge properties
        // (issue #151) in a single batch, then map destination slots. Property
        // *values* are read through the same pinned L0 snapshot the structure
        // read uses (G12), so committed-but-unflushed L0 weights/props are
        // visible instead of silently falling back to the 1.0 / NaN default.
        // Inside a transaction the view's newest layer is the transaction's
        // own buffer, so its uncommitted values win, as in its Cypher reads.
        let edge_prop_names = &self.config.edge_properties;
        let weight_prop = self.config.weight_property.as_deref();
        let need_props = weight_prop.is_some() || !edge_prop_names.is_empty();
        let pm = need_props.then(|| {
            self.property_manager.clone().unwrap_or_else(|| {
                Arc::new(PropertyManager::new(
                    self.storage.clone(),
                    self.storage.schema_manager_arc(),
                    uni_store::runtime::property_manager::PRIVATE_CACHE_BYTES,
                ))
            })
        });

        // Union of property names to fetch (weight + edge props), deduplicated.
        let mut fetch_names: Vec<&str> = Vec::new();
        if let Some(w) = weight_prop {
            fetch_names.push(w);
        }
        for name in edge_prop_names {
            if !fetch_names.contains(&name.as_str()) {
                fetch_names.push(name.as_str());
            }
        }

        // eid -> (property name -> f64), populated only for fetched properties.
        let mut props_cache: std::collections::HashMap<
            Eid,
            std::collections::HashMap<String, f64>,
        > = std::collections::HashMap::new();

        if let Some(pm) = pm.as_ref().filter(|_| !fetch_names.is_empty()) {
            // Collect and deduplicate EIDs from both edge lists
            let mut all_eids: Vec<Eid> = raw_out_edges
                .iter()
                .map(|(_, _, eid)| *eid)
                .chain(
                    self.config
                        .include_reverse
                        .then(|| raw_in_edges.iter().map(|(_, _, eid)| *eid))
                        .into_iter()
                        .flatten(),
                )
                .collect();
            all_eids.sort_unstable();
            all_eids.dedup();

            // Overlay the pinned L0 snapshot (committed-but-unflushed) so edge
            // weights/properties are read consistently with the structure read.
            let edge_ctx = l0_snapshot.map(SnapshotView::query_context);
            // The projection's scoped edge types. `scoped_edge_type_names`
            // already returns every type when the user scoped none, so this is
            // never narrower than the edges actually collected (#222).
            let hinted_types = self.scoped_edge_type_names(&self.storage.schema_manager().schema());
            let batch_props = pm
                .get_batch_edge_props(
                    &all_eids,
                    &fetch_names,
                    Some(&hinted_types),
                    edge_ctx.as_ref(),
                )
                .await?;
            for eid in all_eids {
                let vid_key = Vid::from(eid.as_u64());
                if let Some(props) = batch_props.get(&vid_key) {
                    let mut entry = std::collections::HashMap::new();
                    for name in &fetch_names {
                        if let Some(v) = props.get(*name).and_then(uni_common::Value::as_f64) {
                            entry.insert((*name).to_owned(), v);
                        }
                    }
                    if !entry.is_empty() {
                        props_cache.insert(eid, entry);
                    }
                }
            }
        }

        // Did the requested weight name resolve for ANY projected edge? An
        // all-defaulted weight column is indistinguishable from real 1.0 weights,
        // so the caller cannot infer this from the values — it has to be reported.
        let weight_resolved =
            weight_prop.is_some_and(|w| props_cache.values().any(|m| m.contains_key(w)));

        // Missing weight -> 1.0 (traversal default); missing edge property -> NaN
        // (an honest "no value", distinct from a real 0.0 weight).
        let weight_of = |eid: &Eid| -> f64 {
            weight_prop
                .and_then(|w| props_cache.get(eid).and_then(|m| m.get(w)).copied())
                .unwrap_or(1.0)
        };

        // Convert raw edges to weighted edges, filtering to projected vertices,
        // and build the aligned per-edge property columns in the same pass so
        // they line up with `out_edges` before the CSR permutation.
        let mut out_edges: WeightedEdgeList = Vec::with_capacity(raw_out_edges.len());
        let mut out_prop_cols: Vec<Vec<f64>> = edge_prop_names
            .iter()
            .map(|_| Vec::with_capacity(raw_out_edges.len()))
            .collect();
        for (src_slot, dst_vid, eid) in raw_out_edges {
            if let Some(dst_slot) = id_map.to_slot(dst_vid) {
                out_edges.push((src_slot, dst_slot, weight_of(&eid)));
                for (col, name) in out_prop_cols.iter_mut().zip(edge_prop_names) {
                    let v = props_cache
                        .get(&eid)
                        .and_then(|m| m.get(name))
                        .copied()
                        .unwrap_or(f64::NAN);
                    col.push(v);
                }
            }
        }

        let in_edges: WeightedEdgeList = raw_in_edges
            .into_iter()
            .filter_map(|(src_slot, dst_vid, eid)| {
                id_map
                    .to_slot(dst_vid)
                    .map(|dst_slot| (src_slot, dst_slot, weight_of(&eid)))
            })
            .collect();

        let out_edge_props: Vec<(String, Vec<f64>)> =
            edge_prop_names.iter().cloned().zip(out_prop_cols).collect();

        Ok((out_edges, in_edges, out_edge_props, weight_resolved))
    }

    /// Fetch the configured per-vertex property columns in vertex-slot order
    /// (issue #151). Returns an empty map when no node properties are requested.
    /// Missing values become NaN (an honest "no value" for the guest tensor).
    async fn collect_node_properties(
        &self,
        id_map: &IdMap,
        l0_snapshot: Option<&uni_store::runtime::l0_manager::SnapshotView>,
    ) -> Result<std::collections::HashMap<String, Vec<f64>>> {
        let names = &self.config.node_properties;
        if names.is_empty() {
            return Ok(std::collections::HashMap::new());
        }
        // Vids in slot order: column index i corresponds to vertex slot i.
        let vids: Vec<Vid> = id_map.iter().map(|(_, vid)| vid).collect();
        // Overlay the pinned L0 snapshot (committed-but-unflushed) so stored
        // node-property values are read consistently with the structure read
        // (G12) instead of returning NaN until flush.
        let node_ctx = l0_snapshot.map(SnapshotView::query_context);
        // Read columnarly rather than through `get_batch_vertex_props`, whose
        // `HashMap<Vid, HashMap<String, Value>>` costs a heap map per vertex --
        // for a whole-projection read that is every vertex of every scoped
        // label (#209). `columnar_scan_vertex_batch` is single-label, so scan
        // each scoped label in turn and scatter the rows back into slot order;
        // that mirrors what the map path did internally anyway, since it also
        // looped the candidate label tables.
        let schema = self.storage.schema_manager().schema();
        let mut cols: std::collections::HashMap<String, Vec<f64>> = names
            .iter()
            .map(|n| (n.clone(), vec![f64::NAN; vids.len()]))
            .collect();

        // Slot of each vid, so a scanned row can be placed without a search.
        let slot_of: std::collections::HashMap<u64, usize> = vids
            .iter()
            .enumerate()
            .map(|(i, v)| (v.as_u64(), i))
            .collect();

        let l0_ctx = node_ctx
            .as_ref()
            .map(uni_store::runtime::l0_visibility::L0Context::from_query_context)
            .unwrap_or_default();
        let raw_vids: Vec<u64> = vids.iter().map(|v| v.as_u64()).collect();

        for label in self.scoped_label_names(&schema) {
            let label_props = schema.label_properties(&label);
            // Only the requested names this label actually declares; a name it
            // does not have simply leaves NaN in place, as before.
            let wanted: Vec<String> = names
                .iter()
                .filter(|n| label_props.is_some_and(|lp| lp.contains_key(n.as_str())))
                .cloned()
                .collect();
            if wanted.is_empty() {
                continue;
            }
            let mut fields =
                vec![
                    arrow_schema::Field::new("_vid", arrow_schema::DataType::UInt64, false),
                    arrow_schema::Field::new(
                        "_labels",
                        arrow_schema::DataType::List(std::sync::Arc::new(
                            arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, true),
                        )),
                        true,
                    ),
                ];
            for prop in &wanted {
                let ty =
                    uni_store::runtime::columnar_scan::resolve_property_type(prop, label_props);
                fields.push(uni_store::runtime::columnar_scan::property_field(
                    prop,
                    ty,
                    label_props.and_then(|lp| lp.get(prop)).map(|m| &m.r#type),
                ));
            }
            let out_schema: arrow_schema::SchemaRef =
                std::sync::Arc::new(arrow_schema::Schema::new(fields));

            let batch = uni_store::runtime::columnar_scan::columnar_scan_vertex_batch(
                &self.storage,
                &l0_ctx,
                None,
                None,
                uni_store::runtime::columnar_scan::ColumnarVertexScanRequest {
                    label: &label,
                    projected_properties: &wanted,
                    output_schema: &out_schema,
                    target_vid: None,
                    vid_list_filter: Some(&raw_vids),
                    vid_range: None,
                    extra_lance_filter: None,
                    l0_prefilter: None,
                },
                None,
            )
            .await?;

            // Rows come back in scan order; place each by its `_vid`.
            let Some(vid_col) = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::UInt64Array>()
            else {
                continue;
            };
            for (col_idx, prop) in wanted.iter().enumerate() {
                let arr = batch.column(col_idx + 2);
                let out = cols
                    .get_mut(prop)
                    .expect("column pre-inserted for every name");
                for row in 0..batch.num_rows() {
                    if vid_col.is_null(row) {
                        continue;
                    }
                    let Some(&slot) = slot_of.get(&vid_col.value(row)) else {
                        continue;
                    };
                    let decoded =
                        uni_store::storage::arrow_convert::arrow_to_value(arr.as_ref(), row, None)?;
                    if let Some(v) = decoded.as_f64() {
                        out[slot] = v;
                    }
                }
            }
        }

        Ok(cols)
    }
}

/// Row shape carried back from an inner Cypher projection query.
///
/// Node rows carry an `id` column (Int) plus arbitrary other columns
/// that this builder ignores; edge rows carry `source`, `target`
/// (required, Int) plus an optional weight column whose name the caller
/// passes to [`GraphProjection::from_rows`].
pub type ProjectionRow = std::collections::HashMap<String, uni_common::Value>;

impl GraphProjection {
    /// Build a [`GraphProjection`] from inner-query row data.
    ///
    /// Schema requirements:
    /// - `node_rows`: every row must carry an `id` column (Int / UInt /
    ///   any integer-typed value); other columns are ignored.
    /// - `edge_rows`: every row must carry `source` and `target` (both
    ///   Int) and may carry a column named `weight_column` (Float /
    ///   convertible numeric) when the caller passes
    ///   `weight_column = Some(name)`.
    ///
    /// Each `id` is mapped to a dense slot via [`IdMap`]; the same
    /// `IdMap` resolves `source` / `target` ids to slots. Edges whose
    /// endpoints are not in the node set are silently dropped (the
    /// node query is the canonical projection of vertex membership).
    ///
    /// `include_reverse` mirrors the equivalent flag on
    /// [`ProjectionConfig`]: when true, the in-CSR is built alongside
    /// the out-CSR so PageRank-style algorithms can iterate in-neighbors.
    ///
    /// # Errors
    ///
    /// Returns a descriptive error when a required column is missing or
    /// has the wrong type. Edges referencing unknown ids are skipped
    /// (not an error — they may represent edges out of the projection).
    pub fn from_rows(
        node_rows: &[ProjectionRow],
        edge_rows: &[ProjectionRow],
        weight_column: Option<&str>,
        include_reverse: bool,
    ) -> Result<Self> {
        let mut id_map = IdMap::with_capacity(node_rows.len());
        for (i, row) in node_rows.iter().enumerate() {
            let vid_u = row
                .get("id")
                .and_then(value_as_u64)
                .ok_or_else(|| anyhow!("node row {i} missing `id` (Int) column"))?;
            id_map.insert(Vid::new(vid_u));
        }
        let vertex_count = id_map.len();

        // Did ANY edge row actually carry a numeric value under `weight_column`?
        // There is no schema on the Cypher/Named path, so this data check is the
        // only way to catch a misspelled / unprojected weight column before it
        // becomes a column of silent 1.0s that is indistinguishable from real
        // weights (Dijkstra/MST/Louvain would return plausible unweighted answers).
        let mut weight_resolved = false;
        let mut out_edges: WeightedEdgeList = Vec::with_capacity(edge_rows.len());
        let mut in_edges: WeightedEdgeList = if include_reverse {
            Vec::with_capacity(edge_rows.len())
        } else {
            Vec::new()
        };
        for (i, row) in edge_rows.iter().enumerate() {
            let src_u = row
                .get("source")
                .and_then(value_as_u64)
                .ok_or_else(|| anyhow!("edge row {i} missing `source` (Int) column"))?;
            let dst_u = row
                .get("target")
                .and_then(value_as_u64)
                .ok_or_else(|| anyhow!("edge row {i} missing `target` (Int) column"))?;
            let weight = if let Some(name) = weight_column {
                match row.get(name).and_then(value_as_f64) {
                    Some(w) => {
                        weight_resolved = true;
                        w
                    }
                    None => 1.0,
                }
            } else {
                1.0
            };
            let (Some(src_slot), Some(dst_slot)) = (
                id_map.to_slot(Vid::new(src_u)),
                id_map.to_slot(Vid::new(dst_u)),
            ) else {
                log::debug!(
                    "from_rows: edge endpoint (src={src_u}, dst={dst_u}) not in node id map; dropping"
                );
                continue; // endpoint outside projection — drop silently
            };
            out_edges.push((src_slot, dst_slot, weight));
            if include_reverse {
                in_edges.push((dst_slot, src_slot, weight));
            }
        }

        if let Some(name) = weight_column
            && !edge_rows.is_empty()
            && !weight_resolved
        {
            return Err(anyhow!(
                "weightColumn `{name}` is not yielded by the edge query (none of the \
                 {} edge rows carries a numeric value for it) — every weight would \
                 silently default to 1.0. Check the spelling, or RETURN the column \
                 from the edgeQuery.",
                edge_rows.len()
            ));
        }

        // NOTE: deliberately *not* calling `id_map.compact()` — the
        // node-row insertion order is whatever the Cypher result
        // returned, which is generally unsorted, and `compact`'s
        // binary-search lookup assumes sorted insertion (see
        // `IdMap::compact` warning). For Cypher / Named projections the
        // memory overhead of keeping the hashmap is negligible relative
        // to the actual algorithm working set.

        // Cypher/Named projections have no PropertyManager-backed columns; any
        // per-vertex/edge tensors a guest wants there must come from query
        // columns (a follow-up), so the property maps are empty here.
        let (out_offsets, out_neighbors, out_weights, _) =
            build_csr(vertex_count, &out_edges, weight_column.is_some(), &[]);
        let (in_offsets, in_neighbors, _, _) = if include_reverse {
            build_csr(vertex_count, &in_edges, false, &[])
        } else {
            (vec![0; vertex_count + 1], Vec::new(), None, Vec::new())
        };

        Ok(GraphProjection {
            vertex_count,
            out_offsets,
            out_neighbors,
            in_offsets,
            in_neighbors,
            reverse_built: include_reverse,
            out_weights,
            node_properties: std::collections::HashMap::new(),
            edge_properties: std::collections::HashMap::new(),
            id_map,
        })
    }
}

impl GraphProjection {
    /// Builds a projection from a dense, slot-indexed edge list.
    ///
    /// [`from_rows`](Self::from_rows) exists for storage-shaped input — row maps
    /// keyed by external [`Vid`] that must be interned into slots. Synthetic
    /// structure is already dense: a guest's mutable graph arena, frozen
    /// (GraphCompute proposal §13.8), numbers its own slots `0..vertex_count`.
    /// Routing it through row maps would mean fabricating `Vid`s purely to look
    /// them straight back up, so this takes the slots directly and uses an
    /// identity id map.
    ///
    /// Sharing the private `build_csr` helper with `from_rows` is the point: a frozen arena gets
    /// the *same* canonical edge ordering as a stored projection, so every
    /// existing kernel behaves identically on it.
    #[must_use]
    pub fn from_dense_edges(
        vertex_count: usize,
        edges: &[(u32, u32, f64)],
        weighted: bool,
        include_reverse: bool,
    ) -> Self {
        let mut id_map = IdMap::with_capacity(vertex_count);
        for slot in 0..vertex_count {
            id_map.insert(Vid::new(slot as u64));
        }
        let (out_offsets, out_neighbors, out_weights, _) =
            build_csr(vertex_count, edges, weighted, &[]);
        let (in_offsets, in_neighbors) = if include_reverse {
            let rev: Vec<(u32, u32, f64)> = edges.iter().map(|&(s, d, w)| (d, s, w)).collect();
            let (o, n, _, _) = build_csr(vertex_count, &rev, false, &[]);
            (o, n)
        } else {
            (vec![0; vertex_count + 1], Vec::new())
        };
        GraphProjection {
            vertex_count,
            out_offsets,
            out_neighbors,
            in_offsets,
            in_neighbors,
            reverse_built: include_reverse,
            out_weights,
            node_properties: std::collections::HashMap::new(),
            edge_properties: std::collections::HashMap::new(),
            id_map,
        }
    }
}

/// Appends the vertices a label's table holds now.
///
/// The table keeps a row per flushed version of a vertex until compaction, and a
/// tombstone for one that was deleted or lost the label. So the newest row of
/// each vertex decides, a tombstone winning a tie; listing every row's `_vid`
/// projected vertices that were gone.
///
/// A scan failure is not "this label has no vertices": swallowed, it dropped
/// every vertex of the label and the algorithm scored a subgraph nobody asked
/// for. `Ok(None)` (the table does not exist) is the one empty case.
///
/// # Errors
///
/// The scan's failure, naming the label; a column the table lacks.
fn append_scanned_vids(
    scan: Result<Option<arrow_array::RecordBatch>>,
    label_name: &str,
    out: &mut Vec<Vid>,
) -> Result<()> {
    use arrow_array::{BooleanArray, UInt64Array};

    let Some(batch) = scan.map_err(|e| {
        anyhow!("projection: scanning vertices for label `{label_name}` failed: {e}")
    })?
    else {
        return Ok(());
    };
    let missing = |column: &str| {
        anyhow!("projection: vertex table for label `{label_name}` has no `{column}` column")
    };
    let ids = |column: &str| {
        batch
            .column_by_name(column)
            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| missing(column))
    };
    let (vids, versions) = (ids("_vid")?, ids("_version")?);
    let deleted = batch
        .column_by_name("_deleted")
        .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
        .ok_or_else(|| missing("_deleted"))?;
    let mut newest: HashMap<u64, (u64, bool)> = HashMap::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let row = (versions.value(i), deleted.value(i));
        newest
            .entry(vids.value(i))
            .and_modify(|best| *best = (*best).max(row))
            .or_insert(row);
    }
    out.extend(
        newest
            .into_iter()
            .filter(|(_, (_, dead))| !dead)
            .map(|(vid, _)| Vid::from(vid)),
    );
    Ok(())
}

fn value_as_u64(v: &uni_common::Value) -> Option<u64> {
    use uni_common::Value;
    match v {
        Value::Int(i) if *i >= 0 => Some(*i as u64),
        Value::Float(f) if f.is_finite() && *f >= 0.0 => Some(*f as u64),
        _ => None,
    }
}

fn value_as_f64(v: &uni_common::Value) -> Option<f64> {
    use uni_common::Value;
    match v {
        Value::Float(f) => Some(*f),
        Value::Int(i) => Some(*i as f64),
        _ => None,
    }
}

/// Build CSR from an edge list, co-permuting weights and any extra per-edge
/// property columns into the same canonical order.
///
/// The final edge order is deterministic-by-construction (GraphCompute proposal
/// §5.3): the upstream adjacency source returns neighbors in `HashMap`
/// iteration order, so edges are bucketed by source and then each row is sorted
/// by `(dst, weight, prop0, prop1, …)` using `f64::total_cmp`. A single
/// permutation drives `neighbors`, `weights`, and every `edge_prop_cols` column
/// so they stay aligned; extending the sort key with the property values keeps
/// parallel edges (same dst+weight) deterministic even when their properties
/// differ. Each column in `edge_prop_cols` has length `edges.len()` and is
/// returned permuted into the same `[E]` CSR order.
fn build_csr(
    vertex_count: usize,
    edges: &[(u32, u32, f64)],
    include_weights: bool,
    edge_prop_cols: &[Vec<f64>],
) -> CsrParts {
    let empty_cols = || -> Vec<Vec<f64>> { edge_prop_cols.iter().map(|_| Vec::new()).collect() };
    if vertex_count == 0 {
        return (vec![0], Vec::new(), None, empty_cols());
    }

    // Count degrees
    let mut degrees = vec![0u32; vertex_count];
    for &(src, _, _) in edges {
        degrees[src as usize] += 1;
    }

    // Build offsets (prefix sum)
    let mut offsets = vec![0u32; vertex_count + 1];
    for i in 0..vertex_count {
        offsets[i + 1] = offsets[i] + degrees[i];
    }

    // Bucket-fill a permutation: perm[csr_position] = original edge index.
    let mut perm = vec![0usize; edges.len()];
    let mut current = offsets.clone();
    for (edge_i, &(src, _, _)) in edges.iter().enumerate() {
        let idx = current[src as usize] as usize;
        perm[idx] = edge_i;
        current[src as usize] += 1;
    }

    // Sort each CSR row's permutation slice into canonical
    // `(dst, weight, props…)` order so identical edge sets always yield
    // byte-identical CSR arrays regardless of adjacency iteration order.
    for row in offsets.windows(2) {
        let (start, end) = (row[0] as usize, row[1] as usize);
        if end - start <= 1 {
            continue;
        }
        perm[start..end].sort_by(|&a, &b| {
            edges[a]
                .1
                .cmp(&edges[b].1)
                .then_with(|| edges[a].2.total_cmp(&edges[b].2))
                .then_with(|| {
                    for col in edge_prop_cols {
                        let ord = col[a].total_cmp(&col[b]);
                        if ord != std::cmp::Ordering::Equal {
                            return ord;
                        }
                    }
                    std::cmp::Ordering::Equal
                })
        });
    }

    // Materialize every array by applying the single permutation.
    let neighbors: Vec<u32> = perm.iter().map(|&i| edges[i].1).collect();
    let weights = include_weights.then(|| perm.iter().map(|&i| edges[i].2).collect());
    let permuted_cols: Vec<Vec<f64>> = edge_prop_cols
        .iter()
        .map(|col| perm.iter().map(|&i| col[i]).collect())
        .collect();

    (offsets, neighbors, weights, permuted_cols)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_csr() {
        // Triangle: 0 -> 1, 1 -> 2, 2 -> 0
        let edges = vec![(0, 1, 1.0), (1, 2, 1.0), (2, 0, 1.0), (0, 2, 0.5)];
        let (offsets, neighbors, weights, _) = build_csr(3, &edges, true, &[]);

        assert_eq!(offsets, vec![0, 2, 3, 4]);
        // Node 0 has edges to 1 and 2
        assert_eq!(&neighbors[0..2], &[1, 2]);
        if let Some(w) = weights {
            assert_eq!(&w[0..2], &[1.0, 0.5]);
        }
        // Node 1 has edge to 2
        assert_eq!(&neighbors[2..3], &[2]);
        // Node 2 has edge to 0
        assert_eq!(&neighbors[3..4], &[0]);
    }

    #[test]
    fn csr_is_permutation_invariant() {
        // P0-1 (build-level): the same edge set in any per-row insertion order
        // yields byte-identical CSR arrays, killing the HashMap-order
        // nondeterminism inherited from the adjacency source (proposal §5.3).
        // Node 5 has out-neighbors {1, 3, 8} with distinct weights; the two
        // permutations below feed those edges to `build_csr` in different order.
        let perm_a = vec![
            (5, 8, 0.2),
            (5, 1, 0.9),
            (5, 3, 0.5),
            (2, 4, 1.0),
            (2, 0, 1.0),
        ];
        let perm_b = vec![
            (2, 0, 1.0),
            (5, 3, 0.5),
            (5, 8, 0.2),
            (2, 4, 1.0),
            (5, 1, 0.9),
        ];
        let a = build_csr(9, &perm_a, true, &[]);
        let b = build_csr(9, &perm_b, true, &[]);
        assert_eq!(a, b, "CSR must be identical across input permutations");
        // And the canonical order is ascending by dst within each row.
        let (offsets, neighbors, weights, _) = a;
        let row5 = &neighbors[offsets[5] as usize..offsets[6] as usize];
        assert_eq!(row5, &[1, 3, 8]);
        let w = weights.expect("weights requested");
        let w5 = &w[offsets[5] as usize..offsets[6] as usize];
        assert_eq!(w5, &[0.9, 0.5, 0.2]);
    }

    #[test]
    fn csr_rows_sorted_without_weights() {
        // The unweighted path sorts neighbor slots too (uses `sort_unstable`).
        let edges = vec![(0, 7, 0.0), (0, 2, 0.0), (0, 4, 0.0), (0, 2, 0.0)];
        let (offsets, neighbors, _, _) = build_csr(1, &edges, false, &[]);
        let row = &neighbors[offsets[0] as usize..offsets[1] as usize];
        assert_eq!(row, &[2, 2, 4, 7]);
    }

    #[test]
    fn csr_co_permutes_edge_property_columns() {
        // Issue #151: an edge-property column must ride the same permutation as
        // neighbors + weights, so property[k] still describes CSR out-edge k
        // after the canonical (dst, weight) row sort.
        // Node 5 -> {8 w0.2, 1 w0.9, 3 w0.5}; the prop column mirrors dst * 10.
        let edges = vec![(5u32, 8u32, 0.2), (5, 1, 0.9), (5, 3, 0.5)];
        let prop = vec![vec![80.0, 10.0, 30.0]]; // aligned to `edges` order
        let (offsets, neighbors, weights, cols) = build_csr(9, &edges, true, &prop);
        let (s, e) = (offsets[5] as usize, offsets[6] as usize);
        // Canonical order by dst -> [1, 3, 8].
        assert_eq!(&neighbors[s..e], &[1, 3, 8]);
        assert_eq!(&weights.unwrap()[s..e], &[0.9, 0.5, 0.2]);
        // The property column is permuted identically: dst * 10 for [1, 3, 8].
        assert_eq!(&cols[0][s..e], &[10.0, 30.0, 80.0]);
    }

    /// A scanned vertex table of `(vid, version, deleted)` rows.
    fn vid_batch(rows: &[(u64, u64, bool)]) -> arrow_array::RecordBatch {
        use arrow_array::{ArrayRef, BooleanArray, UInt64Array};
        let vids: ArrayRef = std::sync::Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|(vid, _, _)| *vid),
        ));
        let versions: ArrayRef = std::sync::Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|(_, version, _)| *version),
        ));
        let deleted: ArrayRef = std::sync::Arc::new(BooleanArray::from_iter(
            rows.iter().map(|(_, _, deleted)| Some(*deleted)),
        ));
        arrow_array::RecordBatch::try_from_iter([
            ("_vid", vids),
            ("_version", versions),
            ("_deleted", deleted),
        ])
        .unwrap()
    }

    #[test]
    fn the_newest_row_of_a_vertex_decides_whether_it_is_scanned() {
        let rows = [
            (1, 5, false),
            // Deleted since, in either row order.
            (2, 5, false),
            (2, 8, true),
            (3, 8, true),
            (3, 5, false),
            // Updated: one entry.
            (4, 5, false),
            (4, 9, false),
        ];
        let mut out = Vec::new();
        append_scanned_vids(Ok(Some(vid_batch(&rows))), "Person", &mut out).unwrap();
        out.sort_unstable();
        assert_eq!(out, [1u64, 4].map(Vid::from));
    }

    #[test]
    fn scan_error_propagates_instead_of_dropping_a_label() {
        // A1: `if let Ok(Some(batch))` used to swallow the error and leave the
        // label's vertices out of the projection entirely.
        let mut out = Vec::new();

        // Happy path still collects — so a typo'd helper can't pass for free.
        append_scanned_vids(
            Ok(Some(vid_batch(&[(7, 1, false), (9, 1, false)]))),
            "Person",
            &mut out,
        )
        .expect("a successful scan must contribute its vids");
        out.sort_unstable();
        assert_eq!(out, vec![Vid::from(7u64), Vid::from(9u64)]);

        // Ok(None) = table does not exist: legitimately empty, not an error.
        append_scanned_vids(Ok(None), "Ghost", &mut out).expect("Ok(None) must be skipped");
        assert_eq!(out, vec![Vid::from(7u64), Vid::from(9u64)]);

        // Err must surface, naming the label.
        let err = append_scanned_vids(Err(anyhow!("lance decode blew up")), "Person", &mut out)
            .expect_err("a failed scan must not be silently treated as an empty label");
        let msg = err.to_string();
        assert!(msg.contains("Person"), "error must name the label: {msg}");
        assert!(
            msg.contains("lance decode blew up"),
            "error must carry the cause: {msg}"
        );
    }

    #[test]
    fn from_rows_rejects_a_weight_column_no_edge_row_carries() {
        use std::collections::HashMap;
        use uni_common::Value;

        let node_rows: Vec<HashMap<String, Value>> = [1u64, 2]
            .iter()
            .map(|id| HashMap::from([("id".to_owned(), Value::Int(*id as i64))]))
            .collect();
        let edge_with = |w: Option<f64>| {
            let mut m = HashMap::from([
                ("source".to_owned(), Value::Int(1)),
                ("target".to_owned(), Value::Int(2)),
            ]);
            if let Some(w) = w {
                m.insert("cost".to_owned(), Value::Float(w));
            }
            m
        };

        // Happy path: the column is present, weights are real.
        let ok =
            GraphProjection::from_rows(&node_rows, &[edge_with(Some(4.5))], Some("cost"), false)
                .expect("a yielded weight column must build");
        assert_eq!(ok.out_weights.as_deref(), Some(&[4.5f64][..]));

        // A4: the edge query never yields `cost` -> every weight would be a
        // silent 1.0, indistinguishable from a real unit-weighted graph.
        let err = GraphProjection::from_rows(&node_rows, &[edge_with(None)], Some("cost"), false)
            .expect_err("an unyielded weightColumn must be rejected, not defaulted to 1.0");
        let msg = err.to_string();
        assert!(msg.contains("cost"), "error must name the column: {msg}");
        assert!(
            msg.contains("1.0"),
            "error must say what the silent default was: {msg}"
        );

        // No weight column requested at all is still fine.
        GraphProjection::from_rows(&node_rows, &[edge_with(None)], None, false)
            .expect("no weightColumn requested -> no check");
        // And an edge-less graph can't be checked, so it must not error.
        GraphProjection::from_rows(&node_rows, &[], Some("cost"), false)
            .expect("no edges -> nothing to resolve against");
    }
}
