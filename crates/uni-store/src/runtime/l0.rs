// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::runtime::key_index::KeyIndex;
use crate::runtime::wal::{Mutation, WriteAheadLog};
use crate::storage::property_change::{PropertyChange, RowsInTheWay};
use anyhow::Result;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{instrument, trace};
use uni_common::core::id::{Eid, Vid};
use uni_common::graph::simple_graph::{Direction, SimpleGraph};
use uni_common::{Properties, Value};
use uni_crdt::Crdt;

/// Items a read-write transaction observed during execution, used for SSI
/// read-write antidependency detection at commit.
///
/// Shared (via `Arc<Mutex<_>>`) between the read path — which records reads
/// through the transaction's `QueryContext` — and the commit path, which checks
/// it against concurrently-committed write-sets. Item-level granularity;
/// phantoms are out of scope (handled by the `FOR UPDATE` escape hatch).
#[derive(Debug, Default)]
pub struct OccReadSet {
    /// Vertices the transaction read.
    pub vertices: HashSet<Vid>,
    /// Edges the transaction read.
    pub edges: HashSet<Eid>,
}

impl OccReadSet {
    /// `true` when nothing has been read yet. Used to decide whether a `FOR
    /// UPDATE` acquisition may safely re-pin a still-fresh transaction.
    pub fn is_empty(&self) -> bool {
        self.vertices.is_empty() && self.edges.is_empty()
    }
}

/// Returns the current timestamp in nanoseconds since Unix epoch.
fn now_nanos() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Returns the [`Crdt`] a property value encodes, or `None` if it is not one.
///
/// `Crdt` is `#[serde(tag = "t", content = "d")]`, so it deserializes only from a
/// JSON object, and only `Value::Map(_)` produces one — gating on `Map` avoids
/// allocating a JSON tree for large non-map values (e.g. embedding columns).
///
/// This is the single source of truth for "is this value CRDT-mergeable": both
/// the commit-time merge ([`L0Buffer::merge_crdt_properties`]) and the OCC
/// write-set carve-out ([`crate::runtime::occ::WriteSet::from_l0`]) consult it,
/// so the carve-out can never exclude an item the merge would actually overwrite
/// (which would silently lose an update).
///
/// Decodes through [`uni_crdt::decode()`], so an invalid CRDT-shaped map is
/// "not a CRDT" here: it is never merged, and the write path has already
/// refused it for a declared CRDT property.
pub(crate) fn try_as_crdt(v: &Value) -> Option<Crdt> {
    if !matches!(v, Value::Map(_)) {
        return None;
    }
    let json: serde_json::Value = v.clone().into();
    uni_crdt::decode(&json)
        .ok()
        .map(uni_crdt::Validated::into_inner)
}

#[doc(inline)]
pub use crate::runtime::constraints::serialize_constraint_key;
use crate::runtime::constraints::{KeySlot, constraint_key_shape};

/// A row that says only that `keys` were removed.
pub(crate) fn nulls_of(keys: &[String]) -> Properties {
    keys.iter().map(|k| (k.clone(), Value::Null)).collect()
}

/// Nulls the CRDT values among `keys`; any other value the coming write simply
/// replaces.
fn drop_crdts(row: &mut Properties, keys: &[String]) {
    for key in keys {
        if let Some(value) = row.get_mut(key)
            && try_as_crdt(value).is_some()
        {
            *value = Value::Null;
        }
    }
}

/// Whether `slots` give the constraint of `key` another key, or none.
fn gave_up(slots: Option<&Vec<KeySlot>>, key: &[u8]) -> bool {
    let shape = constraint_key_shape(key);
    slots
        .into_iter()
        .flatten()
        .find(|slot| slot.shape() == shape)
        .is_some_and(|slot| !matches!(slot, KeySlot::Held(held) if held == key))
}

/// Records `slot` as what an entity holds under the slot's constraint, taking
/// back the key it held before.
fn set_key_slot<Id: Copy + Eq>(
    index: &mut KeyIndex<Vec<u8>, Id>,
    held: &mut Vec<KeySlot>,
    slot: KeySlot,
    id: Id,
) {
    if let Some(at) = held.iter().position(|old| old.shape() == slot.shape()) {
        let old = std::mem::replace(&mut held[at], slot);
        if let KeySlot::Held(key) = &old
            && old != held[at]
        {
            index.remove(key, id);
        }
        if let KeySlot::Held(key) = &held[at] {
            index.insert(key.clone(), id);
        }
        return;
    }
    if let KeySlot::Held(key) = &slot {
        index.insert(key.clone(), id);
    }
    held.push(slot);
}

/// Per-type mutation counters accumulated by the L0 buffer.
///
/// Used to provide detailed mutation statistics (e.g., `nodes_created`,
/// `relationships_deleted`) on `ExecuteResult`. Callers snapshot before/after
/// execution and call [`diff()`](MutationStats::diff) to get the delta.
#[derive(Debug, Clone, Default)]
pub struct MutationStats {
    pub nodes_created: usize,
    pub nodes_deleted: usize,
    pub relationships_created: usize,
    pub relationships_deleted: usize,
    pub properties_set: usize,
    pub properties_removed: usize,
    pub labels_added: usize,
    pub labels_removed: usize,
}

impl MutationStats {
    /// Compute the field-wise difference `self - before`.
    pub fn diff(&self, before: &Self) -> Self {
        Self {
            nodes_created: self.nodes_created.saturating_sub(before.nodes_created),
            nodes_deleted: self.nodes_deleted.saturating_sub(before.nodes_deleted),
            relationships_created: self
                .relationships_created
                .saturating_sub(before.relationships_created),
            relationships_deleted: self
                .relationships_deleted
                .saturating_sub(before.relationships_deleted),
            properties_set: self.properties_set.saturating_sub(before.properties_set),
            properties_removed: self
                .properties_removed
                .saturating_sub(before.properties_removed),
            labels_added: self.labels_added.saturating_sub(before.labels_added),
            labels_removed: self.labels_removed.saturating_sub(before.labels_removed),
        }
    }
}

/// The entity a property side effect belongs to; see
/// [`L0Buffer::record_property_effect`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatEntity {
    /// A vertex.
    Vertex(Vid),
    /// An edge.
    Edge(Eid),
}

/// A statement (or bulk batch) running against a transaction's L0 buffer.
///
/// Opens a scope on creation and closes it on drop, including when the
/// statement's future is dropped by a timeout or a cancellation. Within it
/// the write throttle is charged once, by the first write
/// (`Writer::check_write_pressure`), rather than once per row, and the
/// entities the statement creates are remembered for its side-effect counts.
#[must_use = "the scope closes when this guard drops"]
pub struct StatementScope {
    l0: Arc<parking_lot::RwLock<L0Buffer>>,
    /// Whether the rows written in it are checked when it ends.
    defers_checks: bool,
}

impl StatementScope {
    /// Opens a statement scope on `l0`: one throttle charge, and the
    /// entities the statement creates are remembered for its side effects.
    pub fn begin(l0: Arc<parking_lot::RwLock<L0Buffer>>) -> Self {
        l0.write().begin_statement(true);
        Self {
            l0,
            defers_checks: false,
        }
    }

    /// Opens a statement scope for a statement that may write: what it writes
    /// is held to the constraints as it stands when the statement ends, not row
    /// by row as it is written.
    ///
    /// The statement ends with `Writer::check_statement_writes`, called before
    /// the scope closes.
    pub fn writing(l0: Arc<parking_lot::RwLock<L0Buffer>>) -> Self {
        {
            let mut buffer = l0.write();
            buffer.begin_statement(true);
            buffer.unchecked.scopes += 1;
        }
        Self {
            l0,
            defers_checks: true,
        }
    }

    /// Opens a bulk-batch scope on `l0`: one throttle charge for the batch.
    /// A batch reports no side effects, so it does not track what it creates.
    pub fn begin_batch(l0: Arc<parking_lot::RwLock<L0Buffer>>) -> Self {
        l0.write().begin_statement(false);
        Self {
            l0,
            defers_checks: false,
        }
    }
}

impl Drop for StatementScope {
    fn drop(&mut self) {
        let mut l0 = self.l0.write();
        if self.defers_checks {
            l0.unchecked.scopes = l0.unchecked.scopes.saturating_sub(1);
        }
        l0.end_statement();
    }
}

/// The constraints a vertex written by a statement is still to be held to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum OwedCheck {
    /// Those of every label it has: its properties were written.
    Row,
    /// Those of the labels it gained; its properties were not written.
    Gained(Vec<String>),
}

/// One end of an edge, whose vertex must carry a label the edge type declares
/// for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdgeEnd {
    /// The edge.
    pub eid: Eid,
    /// The edge's type.
    pub edge_type: u32,
    /// The vertex at this end.
    pub vid: Vid,
    /// Whether it is the source; the target otherwise.
    pub is_source: bool,
}

/// What the running statements wrote and nothing has checked yet.
#[derive(Debug, Default)]
pub(crate) struct Unchecked {
    /// The open scopes of statements whose writes are checked at their end.
    scopes: usize,
    pub(crate) vertices: HashMap<Vid, OwedCheck>,
    /// The edges written, and whether they are new: only then are their ends
    /// checked too.
    pub(crate) edges: HashMap<Eid, bool>,
    /// The ends of older edges whose vertex lost the labels they need.
    pub(crate) ends: Vec<EdgeEnd>,
}

impl std::fmt::Debug for StatementScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementScope").finish_non_exhaustive()
    }
}

#[derive(Clone, Debug)]
pub struct TombstoneEntry {
    pub eid: Eid,
    pub src_vid: Vid,
    pub dst_vid: Vid,
    pub edge_type: u32,
}

/// Edge identities already resolved for `Writer::update_edge`'s check that
/// a property write does not move an edge.
///
/// An edge id is never reused and an edge's endpoints and type never change,
/// so an identity once read stays true. Reading one from the adjacency
/// returns every edge of a `(source, type)` at once; memoizing them all makes
/// a `SET` over a hub's edges one adjacency read rather than one per edge,
/// which was quadratic in the hub's degree.
#[derive(Debug, Default, Clone)]
pub struct EdgeIdentityMemo {
    /// `eid -> (src, dst, type id)`.
    pub identities: HashMap<Eid, (Vid, Vid, u32)>,
    /// `(src, type id)` pairs whose outgoing adjacency is in `identities`.
    pub scanned: HashSet<(Vid, u32)>,
    /// Per type id, how many identities had to be read from storage because
    /// the type's adjacency was not loaded.
    pub storage_reads: HashMap<u32, usize>,
    /// Bytes of the memo charged to the owning buffer's `estimated_size`
    /// ([`Self::charge`]). The memo is never merged or copied with its
    /// buffer, so a merge or a fork leaves this share out.
    pub charged_bytes: usize,
}

impl EdgeIdentityMemo {
    /// Estimated bytes per memoized identity: the `Eid` key, the
    /// `(Vid, Vid, u32)` value and the map's per-entry overhead.
    pub const IDENTITY_BYTES: usize = 40;
    /// Estimated bytes per scanned `(Vid, u32)` pair, overhead included.
    pub const SCANNED_BYTES: usize = 24;

    /// The estimated bytes that growing the memo from `identities` and
    /// `scanned` entries to its current size added; recorded in
    /// [`Self::charged_bytes`]. The caller adds it to the buffer's
    /// `estimated_size`.
    pub fn charge(&mut self, identities: usize, scanned: usize) -> usize {
        let added = self.identities.len().saturating_sub(identities) * Self::IDENTITY_BYTES
            + self.scanned.len().saturating_sub(scanned) * Self::SCANNED_BYTES;
        self.charged_bytes += added;
        added
    }
}

pub struct L0Buffer {
    /// Graph topology using simple adjacency lists
    pub graph: SimpleGraph,
    /// Soft-deleted edges (tombstones for LSM-style merging)
    pub tombstones: HashMap<Eid, TombstoneEntry>,
    /// Soft-deleted vertices
    pub vertex_tombstones: HashSet<Vid>,
    /// Edge version tracking for MVCC
    pub edge_versions: HashMap<Eid, u64>,
    /// Vertex version tracking for MVCC
    pub vertex_versions: HashMap<Vid, u64>,
    /// Edge properties (stored separately from topology)
    pub edge_properties: HashMap<Eid, Properties>,
    /// Vertex properties (stored separately from topology)
    pub vertex_properties: HashMap<Vid, Properties>,
    /// Edge endpoint lookup: eid -> (src, dst, type)
    pub edge_endpoints: HashMap<Eid, (Vid, Vid, u32)>,
    /// Vertex labels (VID -> list of label names)
    /// New in storage design: vertices can have multiple labels
    pub vertex_labels: HashMap<Vid, Vec<String>>,
    /// Reverse index: label name → set of VIDs with that label. Maintained
    /// alongside `vertex_labels` for O(1) label-based vertex lookups.
    pub label_to_vids: HashMap<String, HashSet<Vid>>,
    /// Vids whose FULL label set was explicitly replaced by a label mutation
    /// (`SET n:Label` / `REMOVE n:Label`) in this buffer, via
    /// [`L0Buffer::set_vertex_labels`]. Distinguishes a deliberate label
    /// replacement from the empty `vertex_labels` entry a property-only write
    /// incidentally creates (`entry().or_default()`), so `merge` knows to REPLACE
    /// (not append) these vids' labels and `WriteSet::from_l0` knows they are
    /// conflictable writes. A transaction-buffer concept; empty on main L0.
    pub vertex_label_overwrites: HashSet<Vid>,
    /// Each relabeled vid's labels as they stood before this buffer's first
    /// `SET n:Label` / `REMOVE n:Label` of it ([`L0Buffer::relabel_vertex`]).
    ///
    /// What the commit's `LABEL_ADDED` / `LABEL_REMOVED` trigger and CDC
    /// events are the difference from: `vertex_labels` holds only the final
    /// set, and a vertex committed earlier has no labels in this buffer at
    /// all before the relabel.
    pub vertex_labels_before: HashMap<Vid, Vec<String>>,
    /// Version of each vid's latest label mutation in this buffer.
    ///
    /// Kept apart from `vertex_versions` because the L0 read paths take a
    /// `vertex_versions` entry to mean that this buffer holds the vertex's
    /// newest *properties*; a relabel holds none, and stamping it there made
    /// the scans drop the flushed properties. Read only by the flush, which
    /// stamps a relabeled vertex's re-appended row with it (see
    /// [`L0Buffer::vertex_write_version`]).
    pub vertex_label_versions: HashMap<Vid, u64>,
    /// Edge types (EID -> type name)
    pub edge_types: HashMap<Eid, String>,
    /// Current version counter
    pub current_version: u64,
    /// Mutation count for flush decisions
    pub mutation_count: usize,
    /// Per-type mutation counters for detailed statistics.
    pub mutation_stats: MutationStats,
    /// Write-ahead log for durability
    pub wal: Option<Arc<WriteAheadLog>>,
    /// WAL LSN at the time this L0 was rotated for flush.
    /// Used to ensure WAL truncation doesn't remove entries needed by pending flushes.
    pub wal_lsn_at_flush: u64,
    /// WAL LSN at the time this L0 became active (the previous rotation point).
    ///
    /// Everything at or below this LSN is durable in L1 before this buffer's own
    /// data begins; while the buffer is pending flush its committed WAL entries
    /// live strictly ABOVE it. It is therefore the floor below which WAL
    /// truncation and a published `wal_high_water_mark` may safely advance —
    /// using `wal_lsn_at_flush` (the high watermark) there would discard a
    /// pending buffer's own not-yet-flushed entries (lost-commit on a graceful
    /// close after a failed flush).
    pub wal_lsn_at_start: u64,
    /// Bulk-load versions at or below `current_version` that were not
    /// visible when this buffer was rotated for flush. The flush's manifest
    /// records them, so a reader pinned to it never sees those loads
    /// ([`crate::runtime::l0_manager::L0Manager::reserve_bulk_version`]).
    pub unpublished_bulk_at_rotation: Vec<u64>,
    /// Vertex creation timestamps (nanoseconds since epoch)
    pub vertex_created_at: HashMap<Vid, i64>,
    /// Vertex update timestamps (nanoseconds since epoch)
    pub vertex_updated_at: HashMap<Vid, i64>,
    /// Stored `created_at` stamps of flushed vertices a statement is about
    /// to update, read in one batch ahead of the writes
    /// ([`crate::runtime::writer::Writer::carry_stored_created_at`]). An
    /// update takes its vertex's stamp from here instead of reading storage
    /// per row. Never merged or flushed: the update moves the stamp into
    /// `vertex_created_at`.
    pub stored_created_at_hints: HashMap<Vid, i64>,
    /// Stored CRDT state of the edges a statement is about to update, read in
    /// one batch ahead of the writes
    /// ([`crate::runtime::writer::Writer::carry_stored_edge_crdts`]); an edge
    /// present without a property has none stored. Transaction buffers only,
    /// never merged or flushed.
    pub stored_edge_crdt_hints: HashMap<Eid, Properties>,
    /// Whether the relationships written here are proposals, whose required
    /// properties nobody has given a value yet.
    ///
    /// ABDUCE sets it on the copy it tries a proposal in. A missing property is
    /// then no violation of NOT NULL, EXISTS or NODE KEY; every value that
    /// is there is still checked. Set only on a copy that is thrown away: such rows must never be
    /// merged or flushed.
    pub proposals: bool,
    /// The properties a write in this buffer removed from each vertex, with
    /// the version of the removal.
    ///
    /// A CRDT value merges with every older one it meets. The removal ends that:
    /// a value written after it has nothing to do with the state before it, in
    /// an older buffer, in storage, or in the buffer a commit merges into. The
    /// null alone cannot say so once a new value has replaced it.
    pub vertex_removals: Removals<Vid>,
    /// Edge form of [`Self::vertex_removals`].
    pub edge_removals: Removals<Eid>,
    /// Version the buffer started at. For a transaction's buffer, that of the
    /// state its statements read.
    pub base_version: u64,
    /// Edge creation timestamps (nanoseconds since epoch)
    pub edge_created_at: HashMap<Eid, i64>,
    /// Edge update timestamps (nanoseconds since epoch)
    pub edge_updated_at: HashMap<Eid, i64>,
    /// Estimated size in bytes for memory limit enforcement.
    /// Incremented O(1) on each mutation to avoid O(V+E) size_bytes() calls.
    pub estimated_size: usize,
    /// Per-constraint index for O(1) unique key checks.
    /// Key: constraint composite key (label + sorted property values serialized).
    /// Value: Vid that owns this key.
    pub constraint_index: KeyIndex<Vec<u8>, Vid>,
    /// Reverse of [`constraint_index`](Self::constraint_index): the keys each
    /// vertex holds. Lets [`insert_constraint_key`](Self::insert_constraint_key)
    /// retire a vertex's previous key for the same constraint when a `SET`
    /// moves it; without it the old key stayed indexed to the vertex and was
    /// reported as taken — at write time and again at commit.
    ///
    /// A slot without a key says the vertex gave its key up, or left the label:
    /// a commit carries that to the main buffer, whose own entry would
    /// otherwise keep the key taken.
    pub constraint_keys_by_vid: HashMap<Vid, Vec<KeySlot>>,
    /// Implicit MERGE-key guard for phantom-free `MERGE` *without* a declared
    /// `UNIQUE` constraint. Same key format as `constraint_index` (built by
    /// [`serialize_constraint_key`]), but populated only by a `MERGE` that
    /// *creates* a node, and compared at commit with those of the commits
    /// since the transaction began (see `occ::WriteSet::merge_keys`) — so two concurrent `MERGE`s of the same key converge to
    /// one node (the loser aborts retriably) instead of silently duplicating,
    /// while a plain `CREATE` of the same properties is unaffected (it never
    /// registers a key). Tombstoned with the owning vid. Not merged into the
    /// main buffer: a key an earlier commit merged is nobody's to hold.
    pub merge_guard_index: HashMap<Vec<u8>, Vid>,
    merge_keys_by_vid: HashMap<Vid, Vec<Vec<u8>>>,
    /// Per-edge-constraint index for O(1) unique edge-key checks. Mirrors
    /// [`constraint_index`](Self::constraint_index) but keyed to a live edge's
    /// `Eid` (built by [`serialize_constraint_key`] with the edge-type name as the
    /// discriminator). Populated by the edge-insert path for declared edge-type
    /// `Unique`/`NodeKey` constraints, tombstoned in `apply_edge_deletion`, and
    /// rebuilt from live edge properties on recovery.
    pub edge_constraint_index: KeyIndex<Vec<u8>, Eid>,
    edge_keys_by_eid: HashMap<Eid, Vec<KeySlot>>,
    /// Reverse index `ext_id` → owning vid for O(1) global ext_id uniqueness
    /// checks (`Writer::check_extid_globally_unique` previously scanned every
    /// `vertex_properties` map per insert — O(n²) ingest). Maintained by the
    /// vertex insert impls (synced to the post-CRDT-merge value) and by
    /// `apply_vertex_deletion`, so merge and WAL replay keep it consistent
    /// for free.
    pub extid_index: KeyIndex<String, Vid>,
    /// Rows written by the running statements that are held to the constraints
    /// when the statement ends. See [`StatementScope::writing`].
    unchecked: Unchecked,
    /// Nesting depth of the statements (or bulk batches) running against
    /// this buffer; zero outside one. See [`StatementScope`].
    statement_depth: usize,
    /// Whether the running statement has already paid the write throttle,
    /// so its later writes do not pay it again.
    statement_write_admitted: bool,
    /// Vertices the running statement created, for its side-effect counts.
    statement_created_vertices: HashSet<Vid>,
    /// Edges the running statement created, for its side-effect counts.
    statement_created_edges: HashSet<Eid>,
    /// Whether the running scope records what it creates (a statement does;
    /// a bulk batch, which reports no side effects, does not).
    statement_tracks_created: bool,
    /// Edges created in this buffer through [`Self::insert_edge`]: each got
    /// a fresh id from the allocator, so none has committed state anywhere
    /// else. Lets the commit-time trigger/CDC pre-image probe skip them.
    pub created_edges: HashSet<Eid>,
    /// Vertices created in this buffer through
    /// [`Self::insert_vertex_with_labels`]: each got a fresh id from the
    /// allocator, so none has committed state anywhere else. Lets the
    /// commit-time trigger/CDC pre-image probe skip them, as for
    /// `created_edges`.
    pub created_vertices: HashSet<Vid>,
    /// Stored edge identities `Writer::update_edge` has already confirmed
    /// for writes into this buffer; transient, never merged or logged.
    pub edge_identity_memo: EdgeIdentityMemo,
    /// Phase B (UniConfig::defer_embeddings): VIDs whose auto-embedding
    /// was skipped at insert time and is owed at flush. Value = the vertex's
    /// labels, every one of which may declare auto-embedding (the embedding
    /// configs are looked up from the schema at flush time). Drained by `flush_stream_l1` before column
    /// extraction; entries are removed when the embedding lands in the
    /// vertex's L0 property map.
    pub pending_embeddings: HashMap<Vid, Vec<String>>,
    /// Optimistic-concurrency read sequence (SSI). Stamped on a transaction's
    /// private L0 at creation with the Writer's commit-sequence at that moment,
    /// and consulted at commit to detect intervening conflicting commits. `0`
    /// for the main L0 and when SSI is disabled.
    pub occ_read_seq: u64,
    /// The bulk loads that became visible since a transaction began, whose keys
    /// its own checks could not see, and when it began. `None` for the main L0.
    pub loads_seen: Option<Arc<crate::runtime::load_keys::LoadsSeen>>,
    /// The state of the store a transaction began in, stamped on its private L0
    /// at creation: its statements and its commit fail once a restore replaced
    /// it. `None` for the main L0.
    pub state_seen: Option<crate::storage::store_state::SeenState>,
    /// The schema version a transaction's writes were validated under.
    /// Stamped on a transaction's private L0 at creation; `None` for the main
    /// L0. A commit that finds the schema moved since re-validates the
    /// declared properties it carries (`Writer::revalidate_declared_properties`).
    pub validated_schema_version: Option<u32>,
    /// The live catalog, in a transaction's buffer: it tells which of the edges
    /// here are of a type that was declared since they were written
    /// (`Self::is_of_type`).
    pub(crate) catalog: Option<Arc<uni_common::core::schema::SchemaManager>>,
    /// Optimistic-concurrency read-set (SSI). `Some` on a read-write
    /// transaction's private L0 when SSI tracking is active; the read path
    /// records observed ids here and commit checks them for antidependencies.
    /// `None` for the main L0 and read-only / SSI-disabled paths.
    pub occ_read_set: Option<Arc<parking_lot::Mutex<OccReadSet>>>,
    /// Optional plugin registry for registry-dispatched CRDT merges at
    /// commit-time property merge (`merge_crdt_properties`).
    ///
    /// Behavior-preserving when absent: falls back to native
    /// [`uni_crdt::Crdt::try_merge`] bit-for-bit when no provider is
    /// registered. Stamped onto every live buffer by the owning `L0Manager`.
    /// Not part of buffer identity — cloned buffers (forked ASSUME/ABDUCE L0s)
    /// inherit it, but it is never serialized or flushed.
    pub plugin_registry: Option<Arc<uni_plugin::PluginRegistry>>,
}

/// Removed properties by entity, each with the version of its removal.
#[derive(Debug, Clone)]
pub struct Removals<Id> {
    by_entity: HashMap<Id, HashMap<String, u64>>,
}

impl<Id> Default for Removals<Id> {
    fn default() -> Self {
        Self {
            by_entity: HashMap::new(),
        }
    }
}

impl<Id: Copy + Eq + std::hash::Hash> Removals<Id> {
    /// Records the removals a write of `props` at `version` makes: its nulls.
    fn note(&mut self, id: Id, props: &Properties, version: u64) {
        for (key, _) in props.iter().filter(|(_, v)| v.is_null()) {
            self.by_entity
                .entry(id)
                .or_default()
                .insert(key.clone(), version);
        }
    }

    /// Whether `key` of `id` was removed, whatever was written to it since.
    pub fn contains(&self, id: Id, key: &str) -> bool {
        self.version(id, key).is_some()
    }

    /// Version of the latest removal of `key` of `id`.
    pub fn version(&self, id: Id, key: &str) -> Option<u64> {
        self.by_entity.get(&id)?.get(key).copied()
    }

    /// Every `(entity, property)` removed.
    pub fn iter(&self) -> impl Iterator<Item = (Id, &str)> {
        self.by_entity
            .iter()
            .flat_map(|(id, keys)| keys.keys().map(|k| (*id, k.as_str())))
    }

    /// The removed properties `props`, the row of `id`, holds a value for
    /// again.
    pub fn refilled(&self, id: Id, props: &Properties) -> Vec<String> {
        self.by_entity
            .get(&id)
            .into_iter()
            .flat_map(HashMap::keys)
            .filter(|key| props.get(*key).is_some_and(|v| !v.is_null()))
            .cloned()
            .collect()
    }

    fn forget(&mut self, id: Id) {
        self.by_entity.remove(&id);
    }

    /// Follows the rename of property `old` of `id` to `new`, or its drop.
    fn rename(&mut self, id: Id, old: &str, new: Option<&str>) {
        let Some(keys) = self.by_entity.get_mut(&id) else {
            return;
        };
        let version = keys.remove(old);
        if let Some(new) = new {
            // What was removed under the new name before is gone with it.
            keys.remove(new);
            if let Some(version) = version {
                keys.insert(new.to_string(), version);
            }
        }
        if keys.is_empty() {
            self.forget(id);
        }
    }
}

impl std::fmt::Debug for L0Buffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("L0Buffer")
            .field("vertex_count", &self.graph.vertex_count())
            .field("edge_count", &self.graph.edge_count())
            .field("tombstones", &self.tombstones.len())
            .field("vertex_tombstones", &self.vertex_tombstones.len())
            .field("current_version", &self.current_version)
            .field("mutation_count", &self.mutation_count)
            .finish()
    }
}

impl Clone for L0Buffer {
    /// Clone the L0 buffer for fork/restore (ASSUME/ABDUCE).
    ///
    /// The cloned buffer does NOT share the WAL reference — forked L0s are
    /// ephemeral and should not write to the WAL.
    fn clone(&self) -> Self {
        Self {
            graph: self.graph.clone(),
            tombstones: self.tombstones.clone(),
            vertex_tombstones: self.vertex_tombstones.clone(),
            edge_versions: self.edge_versions.clone(),
            vertex_versions: self.vertex_versions.clone(),
            edge_properties: self.edge_properties.clone(),
            vertex_properties: self.vertex_properties.clone(),
            edge_endpoints: self.edge_endpoints.clone(),
            vertex_labels: self.vertex_labels.clone(),
            label_to_vids: self.label_to_vids.clone(),
            vertex_label_overwrites: self.vertex_label_overwrites.clone(),
            vertex_labels_before: self.vertex_labels_before.clone(),
            vertex_label_versions: self.vertex_label_versions.clone(),
            edge_types: self.edge_types.clone(),
            current_version: self.current_version,
            mutation_count: self.mutation_count,
            mutation_stats: self.mutation_stats.clone(),
            wal: None, // Forked L0s don't share the WAL
            wal_lsn_at_flush: self.wal_lsn_at_flush,
            wal_lsn_at_start: self.wal_lsn_at_start,
            unpublished_bulk_at_rotation: self.unpublished_bulk_at_rotation.clone(),
            vertex_created_at: self.vertex_created_at.clone(),
            vertex_updated_at: self.vertex_updated_at.clone(),
            stored_created_at_hints: self.stored_created_at_hints.clone(),
            stored_edge_crdt_hints: self.stored_edge_crdt_hints.clone(),
            proposals: self.proposals,
            vertex_removals: self.vertex_removals.clone(),
            edge_removals: self.edge_removals.clone(),
            base_version: self.base_version,
            edge_created_at: self.edge_created_at.clone(),
            edge_updated_at: self.edge_updated_at.clone(),
            // The memo is not copied (below), so neither is its charge.
            estimated_size: self
                .estimated_size
                .saturating_sub(self.edge_identity_memo.charged_bytes),
            constraint_index: self.constraint_index.clone(),
            constraint_keys_by_vid: self.constraint_keys_by_vid.clone(),
            edge_constraint_index: self.edge_constraint_index.clone(),
            merge_guard_index: self.merge_guard_index.clone(),
            merge_keys_by_vid: self.merge_keys_by_vid.clone(),
            edge_keys_by_eid: self.edge_keys_by_eid.clone(),
            extid_index: self.extid_index.clone(),
            // A statement scope belongs to the buffer it was opened on, and so
            // does what its statement has yet to answer for.
            unchecked: Unchecked::default(),
            statement_depth: 0,
            statement_write_admitted: false,
            statement_created_vertices: HashSet::new(),
            statement_created_edges: HashSet::new(),
            statement_tracks_created: false,
            created_edges: self.created_edges.clone(),
            created_vertices: self.created_vertices.clone(),
            edge_identity_memo: EdgeIdentityMemo::default(),
            pending_embeddings: self.pending_embeddings.clone(),
            occ_read_seq: self.occ_read_seq,
            loads_seen: self.loads_seen.clone(),
            state_seen: self.state_seen.clone(),
            validated_schema_version: self.validated_schema_version,
            catalog: self.catalog.clone(),
            // Forked L0s (ASSUME/ABDUCE) do not participate in OCC tracking.
            occ_read_set: None,
            // Inherit the registry so forked buffers merge custom CRDTs the
            // same way the parent does.
            plugin_registry: self.plugin_registry.clone(),
        }
    }
}

impl L0Buffer {
    /// The labels this buffer gives `vid`, or `None` where it says nothing: a
    /// write of properties alone leaves an empty entry.
    fn labels_given(&self, vid: Vid) -> Option<&[String]> {
        let labels = self.vertex_labels.get(&vid)?;
        (!labels.is_empty() || self.vertex_label_overwrites.contains(&vid))
            .then_some(labels.as_slice())
    }

    /// The vertices with properties here whose labels must be looked up in
    /// older layers.
    #[must_use]
    pub fn vids_without_labels(&self) -> HashSet<Vid> {
        self.vertex_properties
            .keys()
            .copied()
            .filter(|vid| self.labels_given(*vid).is_none())
            .collect()
    }

    /// The live vertices whose labels this buffer gives.
    #[must_use]
    pub fn vids_with_labels(&self) -> HashSet<Vid> {
        self.vertex_labels
            .keys()
            .copied()
            .filter(|vid| self.labels_given(*vid).is_some())
            .filter(|vid| !self.vertex_tombstones.contains(vid))
            .collect()
    }

    /// Reports the nodes that have or had the label `change` is about, and
    /// other labels here than in `committed`, which holds the labels of those
    /// of the [`Self::vids_with_labels`] that are committed.
    ///
    /// This buffer has the new labels of such a node and not its properties,
    /// and the stored rows are looked at and changed by the committed labels.
    pub fn look_for_relabeled_nodes(
        &self,
        change: &PropertyChange,
        committed: &HashMap<Vid, Vec<String>>,
        found: &mut RowsInTheWay,
    ) {
        for (vid, before) in committed {
            let Some(given) = self.labels_given(*vid) else {
                continue;
            };
            // Given labels are all there are after `SET n:Label` or `REMOVE`;
            // from any other write they are added.
            let gained = given.iter().any(|label| !before.contains(label));
            let lost = self.vertex_label_overwrites.contains(vid)
                && before.iter().any(|label| !given.contains(label));
            let entity = &change.entity;
            if (gained || lost) && (before.contains(entity) || given.contains(entity)) {
                found.look_at_relabeled();
            }
        }
    }

    /// The type of `eid` as this buffer or `schema` names it.
    fn edge_type_of(&self, eid: Eid, schema: &uni_common::Schema) -> Option<String> {
        self.edge_types.get(&eid).cloned().or_else(|| {
            let (_, _, type_id) = self.edge_endpoints.get(&eid)?;
            schema.edge_type_name_by_id_unified(*type_id)
        })
    }

    /// Reports the live rows here that `change` is about, nodes and
    /// relationships.
    ///
    /// `labels` holds the labels of the [`Self::vids_without_labels`].
    pub fn look_for_rows_in_the_way(
        &self,
        schema: &uni_common::Schema,
        change: &PropertyChange,
        labels: &HashMap<Vid, Vec<String>>,
        found: &mut RowsInTheWay,
    ) {
        if change.covers_nodes(schema) {
            for (vid, props) in &self.vertex_properties {
                let labels = self
                    .labels_given(*vid)
                    .or_else(|| labels.get(vid).map(Vec::as_slice))
                    .unwrap_or_default();
                if labels.contains(&change.entity) && !self.vertex_tombstones.contains(vid) {
                    found.look_at_node(schema, change, labels, props);
                }
            }
        }
        for (eid, props) in &self.edge_properties {
            if self.edge_type_of(*eid, schema).as_ref() == Some(&change.entity)
                && !self.tombstones.contains_key(eid)
            {
                found.look_at_relationship(change, props);
            }
        }
    }

    /// Makes `change` in every row it is about that is held here, for a
    /// buffer that a transaction goes on with after the stored rows changed.
    ///
    /// `labels` is as in [`Self::look_for_rows_in_the_way`]. As in storage, a
    /// row that another label shares keeps what it has.
    pub fn change_property(
        &mut self,
        schema: &uni_common::Schema,
        change: &PropertyChange,
        labels: &HashMap<Vid, Vec<String>>,
    ) {
        let new = change.renamed_to.as_deref();
        if change.covers_nodes(schema) {
            let vids: Vec<Vid> = self
                .vertex_properties
                .keys()
                .copied()
                .filter(|vid| {
                    self.labels_given(*vid)
                        .or_else(|| labels.get(vid).map(Vec::as_slice))
                        .is_some_and(|labels| {
                            labels.contains(&change.entity)
                                && change.sharers(schema, labels).next().is_none()
                        })
                })
                .collect();
            for vid in vids {
                if let Some(props) = self.vertex_properties.get_mut(&vid) {
                    change.apply(props);
                }
                self.vertex_removals.rename(vid, &change.property, new);
            }
        }
        let eids: Vec<Eid> = self
            .edge_properties
            .keys()
            .copied()
            .filter(|eid| self.edge_type_of(*eid, schema).as_ref() == Some(&change.entity))
            .collect();
        for eid in eids {
            if let Some(props) = self.edge_properties.get_mut(&eid) {
                change.apply(props);
            }
            if let Some(props) = self.stored_edge_crdt_hints.get_mut(&eid) {
                change.apply(props);
            }
            self.edge_removals.rename(eid, &change.property, new);
        }
    }

    /// Append labels to a vec, skipping duplicates.
    fn append_unique_labels(existing: &mut Vec<String>, labels: &[String]) {
        for label in labels {
            if !existing.contains(label) {
                existing.push(label.clone());
            }
        }
    }

    /// Add a VID to the reverse label index for each of the given labels.
    fn index_labels_for_vid(&mut self, vid: Vid, labels: &[String]) {
        for label in labels {
            self.label_to_vids
                .entry(label.clone())
                .or_default()
                .insert(vid);
        }
    }

    /// Read a vertex's current string `ext_id` from a property map.
    fn extid_of(props: &Properties) -> Option<String> {
        props
            .get("ext_id")
            .and_then(|v| v.as_str())
            .map(str::to_owned)
    }

    /// Sync `extid_index` for `vid` around a property write.
    ///
    /// `old` / `new` are the vertex's ext_id before / after the CRDT merge —
    /// the index always reflects the post-merge value, matching what the old
    /// full scan in `Writer::check_extid_globally_unique` observed. Only
    /// called when the incoming properties contain an `ext_id` key (the merge
    /// cannot change the value otherwise).
    fn sync_extid_index(&mut self, vid: Vid, old: Option<String>, new: Option<String>) {
        if old == new {
            return;
        }
        if let Some(old) = old {
            self.extid_index.remove(&old, vid);
        }
        if let Some(new) = new {
            self.extid_index.insert(new, vid);
        }
    }

    /// Remove a VID from all label entries in the reverse index.
    fn remove_vid_from_label_index(&mut self, vid: Vid) {
        if let Some(labels) = self.vertex_labels.get(&vid) {
            for label in labels {
                if let Some(set) = self.label_to_vids.get_mut(label) {
                    set.remove(&vid);
                }
            }
        }
    }

    /// Replaces a vertex's FULL label set — the semantics of `SET n:Label` /
    /// `REMOVE n:Label`, which resolve the new complete set before writing.
    ///
    /// Unlike [`add_vertex_labels`](Self::add_vertex_labels) (append), this clears
    /// the vid's existing labels from the reverse index, sets the new set, and
    /// re-indexes — so a removal actually removes. It marks the vid in
    /// `vertex_label_overwrites` so `merge` REPLACES (not appends) these labels at
    /// commit and `WriteSet::from_l0` treats the change as a conflictable write.
    /// Increments `mutation_count` (a label change is a real mutation; its sibling
    /// `remove_vertex_label` already does so).
    pub fn set_vertex_labels(&mut self, vid: Vid, labels: &[String]) {
        self.remove_vid_from_label_index(vid);
        self.vertex_labels.insert(vid, labels.to_vec());
        self.index_labels_for_vid(vid, labels);
        self.vertex_label_overwrites.insert(vid);
        self.current_version += 1;
        // Without a version the flush re-appended the relabeled row at version
        // 0, and the vertex's older row, which still carried the old labels,
        // won every latest-version read: the flush undid the relabel.
        self.vertex_label_versions.insert(vid, self.current_version);
        self.mutation_count += 1;
    }

    /// [`Self::set_vertex_labels`] for a relabel whose labels before it are
    /// `previous`; the first relabel of `vid` in this buffer records them for
    /// the commit's label events (`vertex_labels_before`).
    pub fn relabel_vertex(&mut self, vid: Vid, previous: &[String], labels: &[String]) {
        self.vertex_labels_before
            .entry(vid)
            .or_insert_with(|| previous.to_vec());
        self.set_vertex_labels(vid, labels);
    }

    /// Version of `vid`'s latest write in this buffer, properties or labels.
    ///
    /// What the flush stamps on the vertex's rows. A relabel after a property
    /// write in the same buffer is the later write, and a pure relabel has no
    /// `vertex_versions` entry at all.
    pub fn vertex_write_version(&self, vid: Vid) -> u64 {
        let props = self.vertex_versions.get(&vid).copied().unwrap_or(0);
        let labels = self.vertex_label_versions.get(&vid).copied().unwrap_or(0);
        props.max(labels)
    }

    /// The properties vertex `vid` has once this buffer commits over `stored`.
    ///
    /// `stored` is its committed row, `None` for a new vertex. A CRDT merges
    /// with the stored state, as the commit merges it, unless this buffer
    /// removed the property first. Removed properties are left out.
    #[must_use]
    pub fn vertex_row_over(&self, vid: Vid, stored: Option<&Properties>) -> Properties {
        self.row_over(self.vertex_properties.get(&vid), stored, |key| {
            self.vertex_removals.contains(vid, key)
        })
    }

    /// Edge form of [`Self::vertex_row_over`].
    #[must_use]
    pub fn edge_row_over(&self, eid: Eid, stored: Option<&Properties>) -> Properties {
        self.row_over(self.edge_properties.get(&eid), stored, |key| {
            self.edge_removals.contains(eid, key)
        })
    }

    fn row_over(
        &self,
        written: Option<&Properties>,
        stored: Option<&Properties>,
        removed: impl Fn(&str) -> bool,
    ) -> Properties {
        let mut row = Properties::new();
        for (key, value) in written.into_iter().flatten() {
            if value.is_null() {
                continue;
            }
            // Anything but a map answers without decoding.
            let older = stored.and_then(|s| s.get(key)).filter(|older| {
                *older != value
                    && !removed(key)
                    && try_as_crdt(value).is_some()
                    && try_as_crdt(older).is_some()
            });
            let Some(older) = older else {
                row.insert(key.clone(), value.clone());
                continue;
            };
            let mut merged = Properties::from([(key.clone(), older.clone())]);
            Self::merge_crdt_properties(
                &mut merged,
                Properties::from([(key.clone(), value.clone())]),
                self.plugin_registry.as_ref(),
            );
            row.extend(merged);
        }
        row
    }

    /// Merge CRDT properties into an existing property map.
    /// Attempts CRDT merge if both values are valid CRDTs, falls back to overwrite.
    ///
    /// When the entry is empty (new vertex insert), skips the expensive JSON
    /// round-trip and directly assigns the properties.
    ///
    /// Logs a warning when a CRDT value is overwritten by a non-CRDT scalar
    /// (limitation R1).
    fn merge_crdt_properties(
        entry: &mut Properties,
        properties: Properties,
        registry: Option<&Arc<uni_plugin::PluginRegistry>>,
    ) {
        // Fast path: new vertex with no existing properties — skip JSON round-trip
        if entry.is_empty() {
            *entry = properties;
            return;
        }

        for (k, v) in properties {
            // `try_as_crdt` performs the Map-gated CRDT probe (see its docs for the
            // wide-row perf rationale). Sharing it with `WriteSet::from_l0` keeps the
            // OCC carve-out consistent with this merge-versus-overwrite decision.
            if let Some(mut new_crdt) = try_as_crdt(&v)
                && let Some(existing_v) = entry.get(&k)
                && let Some(existing_crdt) = try_as_crdt(existing_v)
            {
                // Use a fallible merge to avoid panic on type mismatch.
                // Operand order: self=new (new_crdt), other=existing
                // (existing_crdt) — existing-into-new. Preserve — a custom
                // provider's merge may be non-commutative.
                let merged = match registry {
                    // #233: `.is_ok()` collapsed a PROVIDER failure
                    // (`from_persisted` / `merge` / `persist` on a registered
                    // `CrdtKindProvider`) into the same `false` as a genuine
                    // variant mismatch, so the fall-through below warned
                    // "overwriting CRDT property with a different CRDT variant"
                    // — naming the wrong cause — and discarded merged state. The
                    // two are distinguishable: only `TypeMismatch` is a variant
                    // mismatch.
                    Some(reg) => match new_crdt.merge_via_registry(&existing_crdt, reg) {
                        Ok(()) => true,
                        Err(uni_crdt::CrdtError::TypeMismatch(..)) => false,
                        Err(e) => {
                            metrics::counter!("uni_crdt_provider_merge_failures_total")
                                .increment(1);
                            tracing::error!(
                                property = %k,
                                existing_variant = existing_crdt.type_name(),
                                error = %e,
                                "registered CRDT provider failed to merge; falling back to \
                                 last-writer-wins and discarding the merged state (this is a \
                                 provider failure, NOT a variant mismatch)"
                            );
                            false
                        }
                    },
                    None => new_crdt.try_merge(&existing_crdt).is_ok(),
                };
                if merged {
                    match serde_json::to_value(new_crdt) {
                        Ok(merged_json) => {
                            entry.insert(k, uni_common::Value::from(merged_json));
                            continue;
                        }
                        Err(e) => {
                            // A merge that succeeded and then failed to serialize
                            // is a bug, not a variant mismatch, and the two used to
                            // share one `if let` and one warning — so the only
                            // signal for it was a message naming the wrong cause
                            // (#233).
                            //
                            // Still last-writer-wins. Propagating would make
                            // `merge_crdt_properties`, `apply_vertex_write`,
                            // `insert_vertex_with_labels_impl` and
                            // the three public inserts above them fallible, which is
                            // 52 non-test call sites across five crates — for a
                            // value that was deserialized as a `Crdt` moments
                            // earlier and merged successfully, so re-serializing it
                            // can realistically only fail on OOM. Kept fail-open
                            // deliberately, and made *observable* instead: a metric
                            // and an `error` log of its own, so discarded state is
                            // countable rather than only greppable.
                            metrics::counter!("uni_crdt_merge_serialize_failures_total")
                                .increment(1);
                            tracing::error!(
                                property = %k,
                                error = %e,
                                "merged CRDT failed to serialize; falling back to \
                                 last-writer-wins and discarding the merged state"
                            );
                            entry.insert(k, v);
                            continue;
                        }
                    }
                }
                // CRDT variant mismatch: fall through to a last-writer-wins
                // overwrite, discarding the existing CRDT's merged state. The OCC commit-time carve-out check
                // (`occ::crdt_carveout_overwrite`) aborts a *concurrent* writer
                // before reaching here, and write-time schema enforcement rejects a
                // wrong declared variant; this warns on any residual (e.g. a
                // single-writer variant change) so the discarded state is visible.
                tracing::warn!(
                    property = %k,
                    existing_variant = existing_crdt.type_name(),
                    "overwriting CRDT property with a different CRDT variant \
                     (last-writer-wins); merged CRDT state is discarded"
                );
            } else if try_as_crdt(&v).is_none()
                && entry.get(&k).is_some_and(|e| try_as_crdt(e).is_some())
            {
                // R1: an existing CRDT value is overwritten by a non-CRDT scalar
                // (last-writer-wins), silently discarding the CRDT's merged state
                // — a property written as BOTH a CRDT and last-writer-wins. The OCC
                // write-set carve-out lets CRDT-only writers commit without
                // conflicting, so a concurrent LWW write on the same property
                // cannot be flagged as a conflict; surface it here instead.
                tracing::warn!(
                    property = %k,
                    "overwriting CRDT property with non-CRDT value (last-writer-wins); \
                     merged CRDT state is discarded"
                );
            }
            // Fallback: Overwrite (last-writer-wins).
            entry.insert(k, v);
        }
    }

    /// Helper function to estimate property map size in bytes.
    fn estimate_properties_size(props: &Properties) -> usize {
        props.keys().map(|k| k.len() + 32).sum()
    }

    /// Returns an estimate of the buffer size in bytes.
    /// Includes all fields for accurate memory accounting.
    pub fn size_bytes(&self) -> usize {
        let mut total = 0;

        // Topology
        total += self.graph.vertex_count() * 8;
        total += self.graph.edge_count() * 24;

        // Properties (rough estimate: key string + 32 bytes for value)
        for props in self.vertex_properties.values() {
            total += Self::estimate_properties_size(props);
        }
        for props in self.edge_properties.values() {
            total += Self::estimate_properties_size(props);
        }

        // Metadata
        total += self.tombstones.len() * 64;
        total += self.vertex_tombstones.len() * 8;
        total += self.edge_versions.len() * 16;
        total += self.vertex_versions.len() * 16;
        total += self.vertex_label_versions.len() * 16;
        total += self.edge_endpoints.len() * 28; // (Vid, Vid, u32) = 8+8+4 + overhead

        // Vertex labels
        for labels in self.vertex_labels.values() {
            total += labels.iter().map(|l| l.len() + 24).sum::<usize>();
        }

        // Reverse label index (label_to_vids)
        for (label, vids) in &self.label_to_vids {
            total += label.len() + 24 + vids.len() * 8 + 48; // string + HashSet overhead
        }

        // Edge types
        for type_name in self.edge_types.values() {
            total += type_name.len() + 24;
        }

        // Timestamps (4 maps, each entry is 16 bytes: 8-byte key + 8-byte i64 value)
        total += self.vertex_created_at.len() * 16;
        total += self.vertex_updated_at.len() * 16;
        total += self.edge_created_at.len() * 16;
        total += self.edge_updated_at.len() * 16;

        // Edge identity memo (see `EdgeIdentityMemo::charge`)
        total += self.edge_identity_memo.identities.len() * EdgeIdentityMemo::IDENTITY_BYTES;
        total += self.edge_identity_memo.scanned.len() * EdgeIdentityMemo::SCANNED_BYTES;

        total
    }

    pub fn new(start_version: u64, wal: Option<Arc<WriteAheadLog>>) -> Self {
        Self {
            graph: SimpleGraph::new(),
            tombstones: HashMap::new(),
            vertex_tombstones: HashSet::new(),
            edge_versions: HashMap::new(),
            vertex_versions: HashMap::new(),
            edge_properties: HashMap::new(),
            vertex_properties: HashMap::new(),
            edge_endpoints: HashMap::new(),
            vertex_labels: HashMap::new(),
            label_to_vids: HashMap::new(),
            vertex_label_overwrites: HashSet::new(),
            vertex_labels_before: HashMap::new(),
            vertex_label_versions: HashMap::new(),
            edge_types: HashMap::new(),
            current_version: start_version,
            mutation_count: 0,
            mutation_stats: MutationStats::default(),
            wal,
            wal_lsn_at_flush: 0,
            wal_lsn_at_start: 0,
            unpublished_bulk_at_rotation: Vec::new(),
            vertex_created_at: HashMap::new(),
            vertex_updated_at: HashMap::new(),
            stored_created_at_hints: HashMap::new(),
            stored_edge_crdt_hints: HashMap::new(),
            proposals: false,
            vertex_removals: Removals::default(),
            edge_removals: Removals::default(),
            base_version: start_version,
            edge_created_at: HashMap::new(),
            edge_updated_at: HashMap::new(),
            estimated_size: 0,
            constraint_index: KeyIndex::default(),
            constraint_keys_by_vid: HashMap::new(),
            edge_constraint_index: KeyIndex::default(),
            merge_guard_index: HashMap::new(),
            merge_keys_by_vid: HashMap::new(),
            edge_keys_by_eid: HashMap::new(),
            extid_index: KeyIndex::default(),
            unchecked: Unchecked::default(),
            statement_depth: 0,
            statement_write_admitted: false,
            statement_created_vertices: HashSet::new(),
            statement_created_edges: HashSet::new(),
            statement_tracks_created: false,
            created_edges: HashSet::new(),
            created_vertices: HashSet::new(),
            edge_identity_memo: EdgeIdentityMemo::default(),
            pending_embeddings: HashMap::new(),
            occ_read_seq: 0,
            loads_seen: None,
            state_seen: None,
            validated_schema_version: None,
            catalog: None,
            occ_read_set: None,
            plugin_registry: None,
        }
    }

    /// Install the plugin registry used for registry-dispatched CRDT merges.
    ///
    /// Stamped by the owning `L0Manager` onto every buffer it mints so the
    /// commit-time merge (`merge_crdt_properties`) can route custom
    /// CRDT kinds through a registered provider. Absent registry preserves
    /// native [`uni_crdt::Crdt::try_merge`] behavior.
    pub fn set_plugin_registry(&mut self, registry: Arc<uni_plugin::PluginRegistry>) {
        self.plugin_registry = Some(registry);
    }

    pub fn insert_vertex(&mut self, vid: Vid, properties: Properties) {
        self.insert_vertex_with_labels(vid, properties, &[]);
    }

    /// Insert a newly created vertex with associated labels.
    ///
    /// Counts as a create in [`MutationStats`]: one node, its labels, and its
    /// non-null properties. Use [`Self::update_vertex_with_labels`] to rewrite
    /// an existing vertex's row.
    pub fn insert_vertex_with_labels(
        &mut self,
        vid: Vid,
        properties: Properties,
        labels: &[String],
    ) {
        let props_count = properties.values().filter(|v| !v.is_null()).count();
        self.insert_vertex_with_labels_impl(vid, properties, labels, false, None);
        self.mutation_stats.nodes_created += 1;
        self.mutation_stats.labels_added += labels.len();
        self.mutation_stats.properties_set += props_count;
        if self.created_vertices.insert(vid) {
            self.estimated_size += 16;
        }
        if self.statement_depth > 0 && self.statement_tracks_created {
            self.statement_created_vertices.insert(vid);
        }
    }

    /// Rewrite an existing vertex's full row (a `SET` / `REMOVE` / `MERGE`
    /// action, or a promote upsert).
    ///
    /// Same storage effect as [`Self::insert_vertex_with_labels`], but it is
    /// not a create: the caller records the statement's property side
    /// effects itself ([`Self::record_property_effect`]), since only it knows
    /// which values changed.
    pub fn update_vertex_with_labels(
        &mut self,
        vid: Vid,
        properties: Properties,
        labels: &[String],
    ) {
        self.insert_vertex_with_labels_impl(vid, properties, labels, false, None);
    }

    /// [`Self::update_vertex_with_labels`] for a vertex whose stored
    /// `created_at` the caller read: the row keeps that stamp (or this
    /// buffer's, if earlier) instead of taking the update's clock, and the WAL
    /// record carries it so a replay keeps it too.
    pub fn update_vertex_with_labels_created(
        &mut self,
        vid: Vid,
        properties: Properties,
        labels: &[String],
        stored_created_at: Option<i64>,
    ) {
        self.insert_vertex_with_labels_impl(vid, properties, labels, false, stored_created_at);
    }

    /// Core vertex insertion. When `skip_wal` is true, skips WAL append
    /// (used during merge where the caller already wrote to WAL).
    fn insert_vertex_with_labels_impl(
        &mut self,
        vid: Vid,
        properties: Properties,
        labels: &[String],
        skip_wal: bool,
        stored_created_at: Option<i64>,
    ) {
        self.current_version += 1;
        let version = self.current_version;
        let now = now_nanos();
        // The creation stamp this write proposes: the stored row's when the
        // caller supplied it (an update of a flushed vertex), else this write's
        // clock. `apply_vertex_write` keeps the earlier of it and the buffer's.
        let created = stored_created_at.map_or(now, |ts| ts.min(now));

        if !skip_wal && let Some(wal) = &self.wal {
            let _ = wal.append(Mutation::InsertVertex {
                vid,
                properties: properties.clone(),
                labels: labels.to_vec(),
                // Both stamped with this write's `now`; replay applies
                // `or_insert` to `created_at`, reproducing the live
                // "oldest wins" rule in `apply_vertex_write`.
                created_at: Some(
                    self.vertex_created_at
                        .get(&vid)
                        .map_or(created, |c| (*c).min(created)),
                ),
                updated_at: Some(now),
            });
        }

        self.apply_vertex_write(vid, properties, labels, version, now, created);
    }

    /// Shared body of the vertex-write paths: clear the tombstone,
    /// CRDT-merge the properties (keeping the `ext_id` index in sync), stamp
    /// version/timestamps, append the labels, and update the mutation count
    /// and size estimate. Side-effect counters ([`MutationStats`]) are left
    /// to the callers, which know whether the write is a create.
    fn apply_vertex_write(
        &mut self,
        vid: Vid,
        properties: Properties,
        labels: &[String],
        version: u64,
        now: i64,
        created: i64,
    ) {
        self.vertex_tombstones.remove(&vid);

        // Size/count computed up front so `properties` can be moved into the
        // CRDT merge below instead of deep-cloned.
        let props_size = Self::estimate_properties_size(&properties);
        let tracks_extid = properties.contains_key("ext_id");
        self.vertex_removals.note(vid, &properties, version);

        let entry = self.vertex_properties.entry(vid).or_default();
        let old_extid = if tracks_extid {
            Self::extid_of(entry)
        } else {
            None
        };
        Self::merge_crdt_properties(entry, properties, self.plugin_registry.as_ref());
        if tracks_extid {
            let new_extid =
                Self::extid_of(self.vertex_properties.get(&vid).expect("just inserted"));
            self.sync_extid_index(vid, old_extid, new_extid);
        }
        self.vertex_versions.insert(vid, version);

        // Timestamps: the earliest creation stamp this buffer has seen for the
        // vertex (a stored one carried in by an update included), the latest
        // update.
        let created_at = self.vertex_created_at.entry(vid).or_insert(created);
        *created_at = (*created_at).min(created);
        self.vertex_updated_at.insert(vid, now);

        // Track labels — always create an entry so unlabeled vertices are
        // distinguishable from "not in L0" when queried via get_vertex_labels.
        let labels_size: usize = labels.iter().map(|l| l.len() + 24).sum();
        let existing = self.vertex_labels.entry(vid).or_default();
        Self::append_unique_labels(existing, labels);
        self.index_labels_for_vid(vid, labels);

        self.graph.add_vertex(vid);
        self.mutation_count += 1;

        self.estimated_size += 8 + props_size + 16 + labels_size + 32;
    }

    /// Opens a statement scope on this buffer (nesting allowed).
    ///
    /// While a scope is open the buffer remembers whether the statement paid
    /// the write throttle and, when `track_created`, which entities it
    /// created. The outermost scope decides `track_created`. Prefer
    /// [`StatementScope`], which closes the scope on drop.
    pub fn begin_statement(&mut self, track_created: bool) {
        if self.statement_depth == 0 {
            self.statement_write_admitted = false;
            self.statement_tracks_created = track_created;
            self.statement_created_vertices.clear();
            self.statement_created_edges.clear();
        }
        self.statement_depth += 1;
    }

    /// Closes a scope opened by [`Self::begin_statement`].
    pub fn end_statement(&mut self) {
        self.statement_depth = self.statement_depth.saturating_sub(1);
        if self.statement_depth == 0 {
            self.statement_write_admitted = false;
            self.statement_tracks_created = false;
            self.statement_created_vertices = HashSet::new();
            self.statement_created_edges = HashSet::new();
        }
    }

    /// Leaves the check of `vid` to the end of the running statement: under
    /// every label, or under those in `gained` when only they are new. `false`
    /// when no statement answers for it, and it is to be checked now.
    pub(crate) fn defer_vertex_check(&mut self, vid: Vid, gained: Option<&[String]>) -> bool {
        if self.unchecked.scopes == 0 {
            return false;
        }
        let owed = self
            .unchecked
            .vertices
            .entry(vid)
            .or_insert_with(|| OwedCheck::Gained(Vec::new()));
        match (gained, owed) {
            (None, owed) => *owed = OwedCheck::Row,
            (Some(gained), OwedCheck::Gained(labels)) => {
                for label in gained {
                    if !labels.contains(label) {
                        labels.push(label.clone());
                    }
                }
            }
            (Some(_), OwedCheck::Row) => {}
        }
        true
    }

    /// Edge form of [`Self::defer_vertex_check`]; the ends of a `new` edge are
    /// checked with it.
    pub(crate) fn defer_edge_check(&mut self, eid: Eid, new: bool) -> bool {
        let deferred = self.unchecked.scopes > 0;
        if deferred {
            *self.unchecked.edges.entry(eid).or_default() |= new;
        }
        deferred
    }

    /// Leaves the check of `ends`, whose vertex loses labels, to the end of the
    /// running statement; `false` when no statement answers for them.
    pub(crate) fn defer_end_checks(&mut self, ends: &[EdgeEnd]) -> bool {
        let deferred = self.unchecked.scopes > 0;
        if deferred {
            self.unchecked.ends.extend_from_slice(ends);
        }
        deferred
    }

    /// What is to be checked now that a statement ends; nothing while an
    /// enclosing one runs, which answers for it.
    ///
    /// Two statements that write side by side in one transaction are not told
    /// apart: the one that ends last answers for both.
    pub(crate) fn take_unchecked(&mut self) -> Unchecked {
        if self.unchecked.scopes > 1 {
            return Unchecked::default();
        }
        Unchecked {
            scopes: 0,
            vertices: std::mem::take(&mut self.unchecked.vertices),
            edges: std::mem::take(&mut self.unchecked.edges),
            ends: std::mem::take(&mut self.unchecked.ends),
        }
    }

    /// Whether the running statement has already paid the write throttle.
    /// Always `false` outside a statement scope.
    pub fn write_admitted(&self) -> bool {
        self.statement_depth > 0 && self.statement_write_admitted
    }

    /// Records that the running statement paid the write throttle. No-op
    /// outside a statement scope, so unscoped writes pay it every time.
    pub fn note_write_admitted(&mut self) {
        if self.statement_depth > 0 {
            self.statement_write_admitted = true;
        }
    }

    /// Records the side effect of one property changing from `old` to `new`
    /// on `entity` (`None` = absent), in the openCypher sense: a property is
    /// the triple (entity, key, value), so an addition is `+1` set, a removal
    /// `+1` removed, an overwrite with a different value both, and an equal
    /// value nothing.
    ///
    /// An entity the running statement created had no properties before the
    /// statement, and its create already counted the values it was created
    /// with: a change to it moves only `properties_set` (up for a key gained,
    /// down for a key lost), so the statement reports its net effect.
    pub fn record_property_effect(
        &mut self,
        entity: StatEntity,
        old: Option<&Value>,
        new: Option<&Value>,
    ) {
        let old = old.filter(|v| !v.is_null());
        let new = new.filter(|v| !v.is_null());
        if old == new {
            return;
        }
        let created = match entity {
            StatEntity::Vertex(vid) => self.statement_created_vertices.contains(&vid),
            StatEntity::Edge(eid) => self.statement_created_edges.contains(&eid),
        };
        let stats = &mut self.mutation_stats;
        match (old.is_some(), new.is_some(), created) {
            (_, true, true) if old.is_some() => {}
            (false, true, _) => stats.properties_set += 1,
            (true, false, true) => {
                stats.properties_set = stats.properties_set.saturating_sub(1);
            }
            (true, false, false) => stats.properties_removed += 1,
            (true, true, false) => {
                stats.properties_set += 1;
                stats.properties_removed += 1;
            }
            _ => {}
        }
    }

    /// Records `n` labels newly added to `vid`.
    pub fn record_labels_added(&mut self, _vid: Vid, n: usize) {
        self.mutation_stats.labels_added += n;
    }

    /// Records `n` labels removed from `vid`. On a vertex the running
    /// statement created, the removal cancels the create's count instead.
    pub fn record_labels_removed(&mut self, vid: Vid, n: usize) {
        if self.statement_created_vertices.contains(&vid) {
            self.mutation_stats.labels_added = self.mutation_stats.labels_added.saturating_sub(n);
        } else {
            self.mutation_stats.labels_removed += n;
        }
    }

    /// Whether a flush of this buffer writes anything to storage.
    ///
    /// Every flushed row comes from one of these maps: vertex rows and
    /// tombstones, edge rows and tombstones, and relabeled vertices (which
    /// carry labels but no properties). `mutation_count` is not the test —
    /// a merged relabel, for one, does not bump it.
    #[must_use]
    pub fn holds_flushable_data(&self) -> bool {
        self.mutation_count > 0
            || !self.vertex_properties.is_empty()
            || !self.vertex_tombstones.is_empty()
            || !self.vertex_labels.is_empty()
            || !self.vertex_label_overwrites.is_empty()
            || !self.edge_endpoints.is_empty()
            || !self.tombstones.is_empty()
    }

    /// Whether this buffer deletes a node or relationship, or takes a label
    /// from a node: storage may still hold the row as it was.
    #[must_use]
    pub fn takes_rows_away(&self) -> bool {
        !self.vertex_tombstones.is_empty()
            || !self.tombstones.is_empty()
            || !self.vertex_label_overwrites.is_empty()
    }

    /// Add labels to an existing vertex.
    pub fn add_vertex_labels(&mut self, vid: Vid, labels: &[String]) {
        let existing = self.vertex_labels.entry(vid).or_default();
        Self::append_unique_labels(existing, labels);
        self.index_labels_for_vid(vid, labels);
    }

    /// Remove a label from an existing vertex.
    /// Returns true if the label was found and removed, false otherwise.
    pub fn remove_vertex_label(&mut self, vid: Vid, label: &str) -> bool {
        if let Some(labels) = self.vertex_labels.get_mut(&vid)
            && let Some(pos) = labels.iter().position(|l| l == label)
        {
            labels.remove(pos);
            if let Some(set) = self.label_to_vids.get_mut(label) {
                set.remove(&vid);
            }
            self.current_version += 1;
            self.mutation_count += 1;
            self.mutation_stats.labels_removed += 1;
            // Note: WAL logging for label mutations not yet implemented
            // Currently consistent with add_vertex_labels behavior
            return true;
        }
        false
    }

    /// Set the type for an edge.
    pub fn set_edge_type(&mut self, eid: Eid, edge_type: String) {
        self.edge_types.insert(eid, edge_type);
    }

    /// Returns the edge tombstones the cascade produced, so a caller holding
    /// the `AdjacencyManager` can mirror them (see
    /// `Writer::mirror_cascaded_tombstones`). Callers that only need the L0
    /// effect may discard the value.
    pub fn delete_vertex(&mut self, vid: Vid) -> Result<Vec<TombstoneEntry>> {
        self.delete_vertex_impl(vid, false)
    }

    /// Core vertex deletion. When `skip_wal` is true, skips WAL append
    /// (used during merge where the caller already wrote to WAL).
    fn delete_vertex_impl(&mut self, vid: Vid, skip_wal: bool) -> Result<Vec<TombstoneEntry>> {
        self.current_version += 1;

        if !skip_wal && let Some(wal) = &mut self.wal {
            let labels = self.vertex_labels.get(&vid).cloned().unwrap_or_default();
            wal.append(Mutation::DeleteVertex { vid, labels })?;
        }

        Ok(self.apply_vertex_deletion(vid))
    }

    /// Cascade-delete a vertex: tombstone all connected edges and remove the vertex.
    ///
    /// Shared between `delete_vertex` (live mutations) and `replay_mutations` (WAL recovery).
    ///
    /// Returns the edge tombstones created by the cascade. They are the L0 half
    /// of a two-place write: the adjacency overlay holds the other half, and a
    /// caller with access to the `AdjacencyManager` must mirror these or the
    /// deleted vertex's edges stay live in traversals until the next flush.
    /// Returning them is what keeps that caller from re-deriving the incident
    /// set and drifting from this one.
    fn apply_vertex_deletion(&mut self, vid: Vid) -> Vec<TombstoneEntry> {
        let version = self.current_version;

        // Collect edges to delete using O(degree) neighbors() instead of O(E) scan
        let mut edges_to_remove = HashSet::new();

        // Collect outgoing edges
        for entry in self.graph.neighbors(vid, Direction::Outgoing) {
            edges_to_remove.insert(entry.eid);
        }

        // Collect incoming edges
        for entry in self.graph.neighbors(vid, Direction::Incoming) {
            edges_to_remove.insert(entry.eid); // HashSet handles self-loop deduplication
        }

        let cascaded_edges_count = edges_to_remove.len();
        let mut cascaded = Vec::with_capacity(cascaded_edges_count);

        // Tombstone and remove all collected edges
        for eid in edges_to_remove {
            // Retrieve edge endpoints from the map to create tombstone
            if let Some((src, dst, etype)) = self.edge_endpoints.get(&eid) {
                let entry = TombstoneEntry {
                    eid,
                    src_vid: *src,
                    dst_vid: *dst,
                    edge_type: *etype,
                };
                cascaded.push(entry.clone());
                self.tombstones.insert(eid, entry);
                self.edge_versions.insert(eid, version);
                self.edge_endpoints.remove(&eid);
                self.edge_properties.remove(&eid);
                self.edge_removals.forget(eid);
                self.retire_edge_constraint_keys(eid);
                self.graph.remove_edge(eid);
                self.mutation_count += 1;
                self.mutation_stats.relationships_deleted += 1;
            }
        }

        self.remove_vid_from_label_index(vid);
        // As for edges: deleting a vertex this buffer already tombstoned
        // counts once.
        let newly_deleted = self.vertex_tombstones.insert(vid);
        // Drop the vid's ext_id index entry (O(1) via its current property
        // value, read before the property map entry is removed below).
        if let Some(props) = self.vertex_properties.get(&vid)
            && let Some(ext) = Self::extid_of(props)
        {
            self.extid_index.remove(&ext, vid);
        }
        self.vertex_properties.remove(&vid);
        self.vertex_removals.forget(vid);
        // Deletion supersedes any pending partial-update state.
        self.vertex_versions.insert(vid, version);
        self.graph.remove_vertex(vid);
        self.mutation_count += 1;
        if newly_deleted {
            self.mutation_stats.nodes_deleted += 1;
        }

        // Remove constraint index entries for this vertex
        for slot in self.constraint_keys_by_vid.remove(&vid).unwrap_or_default() {
            if let KeySlot::Held(key) = slot {
                self.constraint_index.remove(&key, vid);
            }
        }
        // Same for the implicit MERGE guard, so a later re-MERGE of a deleted
        // node's key does not false-conflict with the stale entry.
        for key in self.merge_keys_by_vid.remove(&vid).unwrap_or_default() {
            if self.merge_guard_index.get(&key) == Some(&vid) {
                self.merge_guard_index.remove(&key);
            }
        }

        // 64 bytes per edge tombstone + 8 for vertex tombstone
        self.estimated_size += cascaded_edges_count * 72 + 8;

        cascaded
    }

    /// Insert a newly created edge.
    ///
    /// Counts as a create in [`MutationStats`]: one relationship and its
    /// non-null properties. Use [`Self::update_edge`] to rewrite an existing
    /// edge's row.
    pub fn insert_edge(
        &mut self,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        eid: Eid,
        properties: Properties,
        edge_type_name: Option<String>,
    ) -> Result<()> {
        let props_count = properties.values().filter(|v| !v.is_null()).count();
        self.insert_edge_impl(
            src_vid,
            dst_vid,
            edge_type,
            eid,
            properties,
            edge_type_name,
            false,
        )?;
        self.mutation_stats.relationships_created += 1;
        self.mutation_stats.properties_set += props_count;
        if self.created_edges.insert(eid) {
            self.estimated_size += 16;
        }
        if self.statement_depth > 0 && self.statement_tracks_created {
            self.statement_created_edges.insert(eid);
        }
        Ok(())
    }

    /// Rewrite an existing edge's full row (a `SET` / `REMOVE` on it).
    ///
    /// Not a create; the caller records the property side effects
    /// ([`Self::record_property_effect`]).
    pub fn update_edge(
        &mut self,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        eid: Eid,
        properties: Properties,
        edge_type_name: Option<String>,
    ) -> Result<()> {
        self.insert_edge_impl(
            src_vid,
            dst_vid,
            edge_type,
            eid,
            properties,
            edge_type_name,
            false,
        )
    }

    /// Core edge insertion. When `skip_wal` is true, skips WAL append
    /// (used during merge where the caller already wrote to WAL).
    #[allow(clippy::too_many_arguments)]
    fn insert_edge_impl(
        &mut self,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        eid: Eid,
        properties: Properties,
        edge_type_name: Option<String>,
        skip_wal: bool,
    ) -> Result<()> {
        self.current_version += 1;
        let now = now_nanos();

        // Logged only once applied: `apply_edge_insertion` refuses an edge to
        // a deleted endpoint, and a refused edge appended first would reach
        // the next segment and replay, although this call reports failure.
        let wal_record = (!skip_wal && self.wal.is_some()).then(|| Mutation::InsertEdge {
            src_vid,
            dst_vid,
            edge_type,
            eid,
            version: self.current_version,
            properties: properties.clone(),
            edge_type_name: edge_type_name.clone(),
            created_at: Some(now),
            updated_at: Some(now),
        });

        self.apply_edge_insertion(src_vid, dst_vid, edge_type, eid, properties)?;

        if let (Some(record), Some(wal)) = (wal_record, &self.wal) {
            wal.append(record)?;
        }

        // Store edge type name in metadata if provided
        let type_name_size = if let Some(ref name) = edge_type_name {
            let size = name.len() + 24;
            self.edge_types.insert(eid, name.clone());
            size
        } else {
            0
        };

        // Set timestamps - created_at only set if this is a new edge
        self.edge_created_at.entry(eid).or_insert(now);
        self.edge_updated_at.insert(eid, now);

        self.estimated_size += type_name_size;

        Ok(())
    }

    /// Core edge insertion logic: add vertices, add edge, merge properties, update metadata.
    ///
    /// Shared between `insert_edge` (live mutations) and `replay_mutations` (WAL recovery).
    ///
    /// # Errors
    ///
    /// Returns error if either endpoint vertex has been deleted (exists in vertex_tombstones).
    /// This prevents "ghost vertex" resurrection via edge insertion. See issue #77.
    fn apply_edge_insertion(
        &mut self,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        eid: Eid,
        properties: Properties,
    ) -> Result<()> {
        let version = self.current_version;

        // Check if either endpoint has been deleted. Inserting an edge to a deleted
        // vertex would resurrect it as a "ghost vertex" with no properties. See issue #77.
        if self.vertex_tombstones.contains(&src_vid) {
            anyhow::bail!(
                "Cannot insert edge: source vertex {} has been deleted (issue #77)",
                src_vid
            );
        }
        if self.vertex_tombstones.contains(&dst_vid) {
            anyhow::bail!(
                "Cannot insert edge: destination vertex {} has been deleted (issue #77)",
                dst_vid
            );
        }

        // Add vertices to graph topology if they don't exist.
        // IMPORTANT: Only add to graph structure, do NOT call insert_vertex.
        // insert_vertex creates a new version with empty properties, which would
        // cause MVCC to pick the empty version as "latest", losing original properties.
        if !self.graph.contains_vertex(src_vid) {
            self.graph.add_vertex(src_vid);
        }
        if !self.graph.contains_vertex(dst_vid) {
            self.graph.add_vertex(dst_vid);
        }

        self.graph.add_edge(src_vid, dst_vid, eid, edge_type);

        // Store metadata with CRDT merge logic
        let props_size = Self::estimate_properties_size(&properties);
        if !properties.is_empty() {
            self.edge_removals.note(eid, &properties, version);
            let entry = self.edge_properties.entry(eid).or_default();
            Self::merge_crdt_properties(entry, properties, self.plugin_registry.as_ref());
        }

        self.edge_versions.insert(eid, version);
        self.edge_endpoints
            .insert(eid, (src_vid, dst_vid, edge_type));
        self.tombstones.remove(&eid);
        self.mutation_count += 1;

        // 24 edge + props + 16 version + 28 endpoints + 32 timestamps
        self.estimated_size += 24 + props_size + 16 + 28 + 32;

        Ok(())
    }

    pub fn delete_edge(
        &mut self,
        eid: Eid,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
    ) -> Result<()> {
        self.delete_edge_impl(eid, src_vid, dst_vid, edge_type, false)
    }

    /// Core edge deletion. When `skip_wal` is true, skips WAL append
    /// (used during merge where the caller already wrote to WAL).
    fn delete_edge_impl(
        &mut self,
        eid: Eid,
        src_vid: Vid,
        dst_vid: Vid,
        edge_type: u32,
        skip_wal: bool,
    ) -> Result<()> {
        self.current_version += 1;
        let now = now_nanos();

        if !skip_wal && let Some(wal) = &mut self.wal {
            wal.append(Mutation::DeleteEdge {
                eid,
                src_vid,
                dst_vid,
                edge_type,
                version: self.current_version,
                edge_type_name: self.edge_types.get(&eid).cloned(),
            })?;
        }

        self.apply_edge_deletion(eid, src_vid, dst_vid, edge_type);

        // Update timestamp - deletion is an update
        self.edge_updated_at.insert(eid, now);

        Ok(())
    }

    /// Core edge deletion logic: tombstone the edge, update version, remove from graph.
    ///
    /// Shared between `delete_edge` (live mutations) and `replay_mutations` (WAL recovery).
    fn apply_edge_deletion(&mut self, eid: Eid, src_vid: Vid, dst_vid: Vid, edge_type: u32) {
        let version = self.current_version;

        // A second delete of an edge this buffer already tombstoned (named
        // twice in one `DELETE`, or by name and again by `DETACH DELETE`) is
        // a no-op for the side-effect counters.
        let newly_deleted = self
            .tombstones
            .insert(
                eid,
                TombstoneEntry {
                    eid,
                    src_vid,
                    dst_vid,
                    edge_type,
                },
            )
            .is_none();
        self.edge_versions.insert(eid, version);
        // Drop any unique-constraint keys this edge owned so a later edge may
        // reuse the value (mirrors `apply_vertex_deletion`).
        self.retire_edge_constraint_keys(eid);
        self.edge_removals.forget(eid);
        self.graph.remove_edge(eid);
        self.mutation_count += 1;
        if newly_deleted {
            self.mutation_stats.relationships_deleted += 1;
        }

        // 64 bytes tombstone + 16 bytes version
        self.estimated_size += 80;
    }

    /// Whether an edge held here under the type id `held` is of type `asked`.
    ///
    /// An edge keeps the schemaless id it was written with when its type is
    /// declared while the transaction is open; the plans made since then ask
    /// for the declared id.
    pub(crate) fn is_of_type(&self, held: u32, asked: u32) -> bool {
        use uni_common::core::edge_type::is_schemaless_edge_type;
        held == asked
            || (is_schemaless_edge_type(held)
                && !is_schemaless_edge_type(asked)
                && self
                    .catalog
                    .as_ref()
                    .is_some_and(|c| c.schema().current_edge_type_id(held) == asked))
    }

    /// Gives every edge whose type was declared since it was written the
    /// declared id, deleted edges included.
    ///
    /// For a commit: the shared adjacency knows an edge by its id only, and
    /// nothing asks for the schemaless one any more.
    pub(crate) fn adopt_declared_edge_types(&mut self, schema: &uni_common::Schema) {
        for (_, _, edge_type) in self.edge_endpoints.values_mut() {
            *edge_type = schema.current_edge_type_id(*edge_type);
        }
        for tombstone in self.tombstones.values_mut() {
            tombstone.edge_type = schema.current_edge_type_id(tombstone.edge_type);
        }
        let stale: Vec<_> = self
            .graph
            .edges()
            .filter(|e| schema.current_edge_type_id(e.edge_type) != e.edge_type)
            .copied()
            .collect();
        for edge in stale {
            let edge_type = schema.current_edge_type_id(edge.edge_type);
            self.graph.remove_edge(edge.eid);
            self.graph
                .add_edge(edge.src_vid, edge.dst_vid, edge.eid, edge_type);
        }
    }

    /// Returns neighbors in the specified direction.
    /// O(degree) complexity - iterates only edges connected to the vertex.
    pub fn get_neighbors(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
    ) -> Vec<(Vid, Eid, u64)> {
        let edges = self.graph.neighbors(vid, direction);

        edges
            .iter()
            .filter(|e| self.is_of_type(e.edge_type, edge_type) && !self.is_tombstoned(e.eid))
            .map(|e| {
                let neighbor = match direction {
                    Direction::Outgoing => e.dst_vid,
                    Direction::Incoming => e.src_vid,
                };
                let version = self.edge_versions.get(&e.eid).copied().unwrap_or(0);
                (neighbor, e.eid, version)
            })
            .collect()
    }

    pub fn is_tombstoned(&self, eid: Eid) -> bool {
        self.tombstones.contains_key(&eid)
    }

    /// Returns all VIDs in vertex_labels that match the given label name.
    /// O(1) lookup via the reverse label index.
    pub fn vids_for_label(&self, label_name: &str) -> Vec<Vid> {
        self.label_to_vids
            .get(label_name)
            .map(|set| set.iter().copied().collect())
            .unwrap_or_default()
    }

    /// Returns all vertex VIDs in the L0 buffer.
    ///
    /// Used for schemaless scanning (MATCH (n) without label).
    pub fn all_vertex_vids(&self) -> Vec<Vid> {
        self.vertex_properties.keys().copied().collect()
    }

    /// Returns all VIDs in vertex_labels that match any of the given label names.
    /// Uses the reverse label index — O(sum of matching set sizes).
    pub fn vids_for_labels(&self, label_names: &[&str]) -> Vec<Vid> {
        let mut result = HashSet::new();
        for label_name in label_names {
            if let Some(set) = self.label_to_vids.get(*label_name) {
                result.extend(set.iter().copied());
            }
        }
        result.into_iter().collect()
    }

    /// Returns all VIDs that have ALL specified labels.
    /// Uses the reverse label index — intersects the per-label sets.
    pub fn vids_with_all_labels(&self, label_names: &[&str]) -> Vec<Vid> {
        if label_names.is_empty() {
            return Vec::new();
        }
        // Collect the per-label sets; if any label is missing from the index,
        // the intersection is empty.
        let sets: Vec<&HashSet<Vid>> = match label_names
            .iter()
            .map(|ln| self.label_to_vids.get(*ln))
            .collect::<Option<Vec<_>>>()
        {
            Some(s) => s,
            None => return Vec::new(),
        };
        // Start from the smallest set for efficiency.
        let smallest = sets.iter().min_by_key(|s| s.len()).unwrap();
        smallest
            .iter()
            .copied()
            .filter(|vid| sets.iter().all(|s| s.contains(vid)))
            .collect()
    }

    /// Gets the labels for a VID.
    pub fn get_vertex_labels(&self, vid: Vid) -> Option<&[String]> {
        self.vertex_labels.get(&vid).map(|v| v.as_slice())
    }

    /// Gets the edge type for an EID.
    pub fn get_edge_type(&self, eid: Eid) -> Option<&str> {
        self.edge_types.get(&eid).map(|s| s.as_str())
    }

    /// Returns all EIDs in edge_types that match the given type name.
    /// Used for L0 overlay during schemaless edge scanning.
    pub fn eids_for_type(&self, type_name: &str) -> Vec<Eid> {
        self.edge_types
            .iter()
            .filter(|(eid, etype)| *etype == type_name && !self.tombstones.contains_key(eid))
            .map(|(eid, _)| *eid)
            .collect()
    }

    /// Returns all edge EIDs in the L0 buffer (non-tombstoned).
    ///
    /// Used for schemaless scanning (`MATCH ()-[r]->()`) without type.
    pub fn all_edge_eids(&self) -> Vec<Eid> {
        self.edge_endpoints
            .keys()
            .filter(|eid| !self.tombstones.contains_key(eid))
            .copied()
            .collect()
    }

    /// Returns edge endpoint data (src_vid, dst_vid) for an EID.
    pub fn get_edge_endpoints(&self, eid: Eid) -> Option<(Vid, Vid)> {
        self.edge_endpoints
            .get(&eid)
            .map(|(src, dst, _)| (*src, *dst))
    }

    /// Returns full edge endpoint data (src_vid, dst_vid, edge_type_id) for an EID.
    pub fn get_edge_endpoint_full(&self, eid: Eid) -> Option<(Vid, Vid, u32)> {
        self.edge_endpoints.get(&eid).copied()
    }

    /// Insert a constraint key into the index for O(1) duplicate detection.
    ///
    /// A vertex holds one key per constraint, so a previous key of the same
    /// shape (label and property names) is retired first.
    pub fn insert_constraint_key(&mut self, key: Vec<u8>, vid: Vid) {
        self.record_vertex_keys(vid, vec![KeySlot::Held(key)]);
    }

    /// Records what `vid` holds under each constraint `slots` names, taking
    /// back the keys it held under them before.
    pub fn record_vertex_keys(&mut self, vid: Vid, slots: Vec<KeySlot>) {
        if slots.is_empty() {
            return;
        }
        let held = self.constraint_keys_by_vid.entry(vid).or_default();
        for slot in slots {
            set_key_slot(&mut self.constraint_index, held, slot, vid);
        }
    }

    /// The vertex form of what a newer buffer says about `key`'s holder: `true`
    /// when this buffer deleted `vid`, or knows it to hold another key, or
    /// none, under the constraint of `key`.
    pub fn vertex_gave_up_key(&self, key: &[u8], vid: Vid) -> bool {
        self.vertex_tombstones.contains(&vid) || gave_up(self.constraint_keys_by_vid.get(&vid), key)
    }

    /// Edge form of [`Self::vertex_gave_up_key`].
    pub fn edge_gave_up_key(&self, key: &[u8], eid: Eid) -> bool {
        self.tombstones.contains_key(&eid) || gave_up(self.edge_keys_by_eid.get(&eid), key)
    }

    /// Check if a constraint key exists in the index, excluding a specific VID.
    /// Returns true if the key exists and is owned by a different vertex.
    pub fn has_constraint_key(&self, key: &[u8], exclude_vid: Vid) -> bool {
        self.constraint_index.holders(key).any(|v| v != exclude_vid)
    }

    fn retire_edge_constraint_keys(&mut self, eid: Eid) {
        for slot in self.edge_keys_by_eid.remove(&eid).unwrap_or_default() {
            if let KeySlot::Held(key) = slot {
                self.edge_constraint_index.remove(&key, eid);
            }
        }
    }

    /// Insert an edge unique-constraint key into the index (edge analogue of
    /// [`insert_constraint_key`](Self::insert_constraint_key)).
    pub fn insert_edge_constraint_key(&mut self, key: Vec<u8>, eid: Eid) {
        self.record_edge_keys(eid, vec![KeySlot::Held(key)]);
    }

    /// Edge form of [`Self::record_vertex_keys`].
    pub fn record_edge_keys(&mut self, eid: Eid, slots: Vec<KeySlot>) {
        if slots.is_empty() {
            return;
        }
        let held = self.edge_keys_by_eid.entry(eid).or_default();
        for slot in slots {
            set_key_slot(&mut self.edge_constraint_index, held, slot, eid);
        }
    }

    /// Check if an edge unique-constraint key exists, owned by an edge other than
    /// `exclude_eid`. Edge analogue of
    /// [`has_constraint_key`](Self::has_constraint_key).
    pub fn has_edge_constraint_key(&self, key: &[u8], exclude_eid: Eid) -> bool {
        self.edge_constraint_index
            .holders(key)
            .any(|e| e != exclude_eid)
    }

    /// Register a MERGE-create's key into the implicit phantom guard.
    pub fn insert_merge_guard_key(&mut self, key: Vec<u8>, vid: Vid) {
        let keys = self.merge_keys_by_vid.entry(vid).or_default();
        if !keys.contains(&key) {
            keys.push(key.clone());
        }
        self.merge_guard_index.insert(key, vid);
    }

    #[instrument(skip(self, other), level = "trace")]
    /// Validate that merging `other` into `self` will not bail on a tombstoned
    /// edge endpoint (issue #77), **without mutating** either buffer.
    ///
    /// Mirrors the endpoint-liveness guard in `apply_edge_insertion`
    /// against the tombstone state [`Self::merge`] produces: `other`'s vertex
    /// deletions are applied and its vertex inserts clear their own tombstone,
    /// so an inserted edge bails iff an endpoint is tombstoned in `self` or
    /// `other` and is not (re-)inserted by `other`.
    ///
    /// Run this under `flush_lock` *before* the durable WAL flush so an
    /// offending commit is rejected up front. After the flush the transaction
    /// is durable, and a `merge` bail would leave a ghost/partial commit whose
    /// WAL replay re-bails — rendering the database unopenable.
    ///
    /// # Errors
    ///
    /// Returns an error naming the offending edge and endpoint when the merge
    /// would bail.
    pub fn validate_merge_edge_endpoints(&self, other: &L0Buffer) -> Result<()> {
        // An endpoint is effectively deleted after the merge's vertex phase if
        // it is tombstoned in either buffer and `other` does not re-insert it
        // (an insert clears the tombstone).
        let is_deleted = |vid: &Vid| {
            (self.vertex_tombstones.contains(vid) || other.vertex_tombstones.contains(vid))
                && !other.vertex_properties.contains_key(vid)
        };
        for (eid, (src_vid, dst_vid, _etype)) in &other.edge_endpoints {
            if other.tombstones.contains_key(eid) {
                continue; // a deletion, not an insertion — never resurrects a vertex
            }
            if is_deleted(src_vid) {
                anyhow::bail!(
                    "Cannot insert edge {}: source vertex {} has been deleted (issue #77)",
                    eid,
                    src_vid
                );
            }
            if is_deleted(dst_vid) {
                anyhow::bail!(
                    "Cannot insert edge {}: destination vertex {} has been deleted (issue #77)",
                    eid,
                    dst_vid
                );
            }
        }
        Ok(())
    }

    /// Returns the cascaded edge tombstones; see [`L0Buffer::merge_take`].
    pub fn merge(&mut self, other: &L0Buffer) -> Result<Vec<TombstoneEntry>> {
        // Validate-then-apply: reject a merge that would bail on a tombstoned
        // edge endpoint before mutating anything, so a failed merge can never
        // leave a partially-applied (non-atomic) commit.
        self.validate_merge_edge_endpoints(other)?;
        self.merge_validated(
            other,
            other.vertex_properties.clone(),
            other.edge_properties.clone(),
        )
    }

    /// Commit-path variant of [`merge`](Self::merge) that consumes `other`'s
    /// vertex/edge property maps instead of deep-cloning every row.
    ///
    /// Everything else in `other` (endpoints, tombstones, versions, labels)
    /// is left intact — `commit_transaction_l0` still reads those after the
    /// merge. The caller must not rely on `other.vertex_properties` /
    /// `other.edge_properties` afterwards, which is safe on the commit path
    /// because committing consumes the transaction.
    /// Returns the edge tombstones produced by cascading deletes against
    /// `self`. These are edges that live in the main buffer and were never
    /// touched by `other`, so the caller's tx-scoped adjacency mirror cannot
    /// see them — it must mirror these separately.
    pub fn merge_take(&mut self, other: &mut L0Buffer) -> Result<Vec<TombstoneEntry>> {
        // Validate BEFORE draining: the endpoint check consults
        // `other.vertex_properties` (the "re-inserted by other" exemption).
        self.validate_merge_edge_endpoints(other)?;
        let vertex_props = std::mem::take(&mut other.vertex_properties);
        let edge_props = std::mem::take(&mut other.edge_properties);
        self.merge_validated(other, vertex_props, edge_props)
    }

    /// Shared merge body. `vertex_props` / `edge_props` are `other`'s property
    /// maps, passed by value so rows move instead of clone; the caller has
    /// already run `validate_merge_edge_endpoints`.
    fn merge_validated(
        &mut self,
        other: &L0Buffer,
        vertex_props: HashMap<Vid, Properties>,
        mut edge_props: HashMap<Eid, Properties>,
    ) -> Result<Vec<TombstoneEntry>> {
        trace!(
            other_mutation_count = other.mutation_count,
            "Merging L0 buffer"
        );
        // skip_wal=true throughout: the caller (commit_transaction_l0) already
        // wrote every one of these mutations to WAL before invoking merge —
        // re-appending here would double the WAL volume per commit.
        // Merge Vertices
        let mut cascaded = Vec::new();
        for &vid in &other.vertex_tombstones {
            cascaded.extend(self.delete_vertex_impl(vid, true)?);
        }

        for (vid, props) in vertex_props {
            // What `other` removed goes before what it wrote arrives, or the two
            // would merge. The removal is a write of its own, at a version of its
            // own: the flush stores it as one, below the row that refilled the
            // property.
            let refilled = other.vertex_removals.refilled(vid, &props);
            if !refilled.is_empty() {
                self.current_version += 1;
                let nulls = nulls_of(&refilled);
                self.vertex_removals.note(vid, &nulls, self.current_version);
                if let Some(existing) = self.vertex_properties.get_mut(&vid) {
                    drop_crdts(existing, &refilled);
                }
            }
            let labels = other.vertex_labels.get(&vid).cloned().unwrap_or_default();
            self.insert_vertex_with_labels_impl(vid, props, &labels, true, None);
        }

        // Merge vertex labels that might not have properties
        for (vid, labels) in &other.vertex_labels {
            if !self.vertex_labels.contains_key(vid) {
                self.vertex_labels.insert(*vid, labels.clone());
                for label in labels {
                    self.label_to_vids
                        .entry(label.clone())
                        .or_default()
                        .insert(*vid);
                }
            }
        }

        // Label-overwrite pass: a `SET n:Label` / `REMOVE n:Label` resolved the
        // FULL new label set into `other.vertex_labels[vid]` and flagged the vid.
        // REPLACE (not append) so removals actually remove and an existing
        // vertex's label change lands — overriding any append from the property
        // loop above. Skip vids deleted in the same commit. (The append loops
        // stay correct for property-path label unions, which are NOT flagged.)
        for vid in &other.vertex_label_overwrites {
            if other.vertex_tombstones.contains(vid) {
                continue;
            }
            let labels = other.vertex_labels.get(vid).cloned().unwrap_or_default();
            self.remove_vid_from_label_index(*vid);
            self.vertex_labels.insert(*vid, labels.clone());
            self.index_labels_for_vid(*vid, &labels);
            // The relabel is a write at this buffer's next version, as in
            // `set_vertex_labels`; the flush stamps the re-appended row with it.
            self.current_version += 1;
            self.vertex_label_versions
                .insert(*vid, self.current_version);
            // Carry the overwrite flag into the persistent (main) buffer so a
            // pure relabel of a prior-window vid — which is absent from
            // `vertex_properties` — is still re-derived at flush (M8). The
            // flag is cleared when this buffer is rotated out by the flush.
            self.vertex_label_overwrites.insert(*vid);
        }

        // Merge Edges - insert all edges from edge_endpoints, using empty props if none exist
        for (eid, (src, dst, etype)) in &other.edge_endpoints {
            if other.tombstones.contains_key(eid) {
                self.delete_edge_impl(*eid, *src, *dst, *etype, true)?;
            } else {
                let props = edge_props.remove(eid).unwrap_or_default();
                let refilled = other.edge_removals.refilled(*eid, &props);
                if !refilled.is_empty() {
                    self.current_version += 1;
                    let nulls = nulls_of(&refilled);
                    self.edge_removals.note(*eid, &nulls, self.current_version);
                    if let Some(existing) = self.edge_properties.get_mut(eid) {
                        drop_crdts(existing, &refilled);
                    }
                }
                let etype_name = other.edge_types.get(eid).cloned();
                self.insert_edge_impl(*src, *dst, *etype, *eid, props, etype_name, true)?;
            }
        }

        // Merge tombstones for edges that only exist in the target buffer (self),
        // not in the source buffer's edge_endpoints.  Without this, transaction
        // DELETEs of pre-existing edges are silently lost on commit.
        for (eid, tombstone) in &other.tombstones {
            if !other.edge_endpoints.contains_key(eid) {
                self.delete_edge_impl(
                    *eid,
                    tombstone.src_vid,
                    tombstone.dst_vid,
                    tombstone.edge_type,
                    true,
                )?;
            }
        }

        // Edge types are now merged inside insert_edge, so no separate loop needed

        // Merge timestamps. The re-inserts above stamped every merged row with
        // the commit's own clock, which for a row new to `self` made
        // `created_at` the commit time and later than the transaction's
        // `updated_at`. Keep the earliest `created_at` (the row's, or the
        // transaction's write), take the transaction's `updated_at`, and never
        // let `updated_at` fall below `created_at`.
        for (vid, ts) in &other.vertex_created_at {
            let created = self.vertex_created_at.entry(*vid).or_insert(*ts);
            *created = (*created).min(*ts);
        }
        for (vid, ts) in &other.vertex_updated_at {
            let created = self.vertex_created_at.get(vid).copied().unwrap_or(*ts);
            self.vertex_updated_at.insert(*vid, (*ts).max(created));
        }

        for (eid, ts) in &other.edge_created_at {
            let created = self.edge_created_at.entry(*eid).or_insert(*ts);
            *created = (*created).min(*ts);
        }
        for (eid, ts) in &other.edge_updated_at {
            let created = self.edge_created_at.get(eid).copied().unwrap_or(*ts);
            self.edge_updated_at.insert(*eid, (*ts).max(created));
        }

        // Conservatively add other's estimated size (may overcount due to
        // deduplication, but that's safe for a memory limit). Not its identity
        // memo, which is not merged.
        self.estimated_size += other
            .estimated_size
            .saturating_sub(other.edge_identity_memo.charged_bytes);

        // Merge constraint index
        for (vid, slots) in &other.constraint_keys_by_vid {
            self.record_vertex_keys(*vid, slots.clone());
        }

        // Merge the edge unique-constraint index (parallel to `constraint_index`).
        for (eid, slots) in &other.edge_keys_by_eid {
            self.record_edge_keys(*eid, slots.clone());
        }

        // Carry deferred-embedding markers from the tx L0 into the main L0 so the
        // flush-time `drain_pending_embeddings` sees them (the marked vids' properties were
        // just merged above). Without this, `defer_embeddings` auto-embed silently no-ops for
        // any transactional write — a pre-existing gap that also affects single-vector
        // deferral, surfaced while wiring multi-vector auto-embed (issue #104).
        for (vid, labels) in &other.pending_embeddings {
            self.pending_embeddings.insert(*vid, labels.clone());
        }

        Ok(cascaded)
    }

    /// Replay mutations from WAL without re-logging them.
    /// Used during startup recovery to restore L0 state from persisted WAL.
    /// Uses CRDT merge semantics to ensure recovered state matches pre-crash state.
    #[instrument(skip(self, mutations), level = "debug")]
    pub fn replay_mutations(&mut self, mutations: Vec<Mutation>) -> Result<()> {
        trace!(count = mutations.len(), "Replaying mutations");
        for mutation in mutations {
            match mutation {
                Mutation::InsertVertex {
                    vid,
                    properties,
                    labels,
                    created_at,
                    updated_at,
                } => {
                    // Apply without WAL logging, with CRDT merge semantics.
                    //
                    // This is a hand-written twin of `apply_vertex_write`, not
                    // a call to it, and the divergence is deliberate but narrow.
                    // Everything that determines *state* is identical — and is
                    // pinned by `replay_reconstructs_what_the_live_vertex_write_produced`,
                    // because this arm has already drifted once: it dropped the
                    // timestamps, so recovered rows flushed to L1 with a null
                    // `created_at`. What it deliberately omits is accounting
                    // that describes work done *by a caller*:
                    //
                    //   * `mutation_stats.properties_set` / `labels_added` —
                    //     these report what a query did; a replayed mutation
                    //     was performed by a previous process, and counting it
                    //     here would attribute it to whoever opens the store.
                    //   * `estimated_size` — feeds the `l0_buffer_size_bytes`
                    //     gauge and the per-transaction memory cap, neither of
                    //     which applies to a recovered main buffer. (The flush
                    //     trigger reads `mutation_count`, which IS incremented
                    //     below, so recovery still flushes on schedule.)
                    //
                    // Anything beyond those two is drift, not design.
                    self.current_version += 1;
                    let version = self.current_version;

                    self.vertex_tombstones.remove(&vid);
                    let tracks_extid = properties.contains_key("ext_id");
                    self.vertex_removals.note(vid, &properties, version);
                    let entry = self.vertex_properties.entry(vid).or_default();
                    let old_extid = if tracks_extid {
                        Self::extid_of(entry)
                    } else {
                        None
                    };
                    Self::merge_crdt_properties(entry, properties, self.plugin_registry.as_ref());
                    if tracks_extid {
                        let new_extid = Self::extid_of(
                            self.vertex_properties.get(&vid).expect("just inserted"),
                        );
                        self.sync_extid_index(vid, old_extid, new_extid);
                    }
                    self.vertex_versions.insert(vid, version);
                    // Restore the write-time timestamps. `or_insert` on
                    // `created_at` mirrors `apply_vertex_write` exactly, so
                    // replaying a create followed by an update keeps the
                    // creation time. A pre-timestamp WAL segment carries
                    // `None` and leaves both unset, as before.
                    if let Some(ts) = created_at {
                        self.vertex_created_at.entry(vid).or_insert(ts);
                    }
                    if let Some(ts) = updated_at {
                        self.vertex_updated_at.insert(vid, ts);
                    }
                    self.graph.add_vertex(vid);
                    self.mutation_count += 1;

                    // Restore vertex labels from WAL
                    let existing = self.vertex_labels.entry(vid).or_default();
                    Self::append_unique_labels(existing, &labels);
                    for label in &labels {
                        self.label_to_vids
                            .entry(label.clone())
                            .or_default()
                            .insert(vid);
                    }
                }
                Mutation::DeleteVertex { vid, labels } => {
                    self.current_version += 1;
                    // Restore labels BEFORE apply_vertex_deletion
                    if !labels.is_empty() {
                        let existing = self.vertex_labels.entry(vid).or_default();
                        Self::append_unique_labels(existing, &labels);
                        for label in &labels {
                            self.label_to_vids
                                .entry(label.clone())
                                .or_default()
                                .insert(vid);
                        }
                    }
                    self.apply_vertex_deletion(vid);
                }
                Mutation::SetVertexLabels { vid, labels } => {
                    // REPLACE the vid's full label set (a label-only mutation
                    // resolved the complete set). Replace, not append, so a
                    // replayed removal removes; clears the old reverse-index
                    // entries first.
                    self.current_version += 1;
                    self.vertex_label_versions.insert(vid, self.current_version);
                    self.remove_vid_from_label_index(vid);
                    self.vertex_labels.insert(vid, labels.clone());
                    self.index_labels_for_vid(vid, &labels);
                    // Mark this vid as a label overwrite, exactly like the live
                    // `set_vertex_labels` path. Without this marker the M8
                    // flush/merge overwrite pass skips the vid (a label-only
                    // mutation leaves no `vertex_properties` entry), so a
                    // WAL-durable SET/REMOVE label on a prior-window vertex
                    // would be silently lost at the first post-recovery flush.
                    self.vertex_label_overwrites.insert(vid);
                    self.mutation_count += 1;
                }
                Mutation::InsertEdge {
                    src_vid,
                    dst_vid,
                    edge_type,
                    eid,
                    version: _,
                    properties,
                    edge_type_name,
                    created_at,
                    updated_at,
                } => {
                    self.current_version += 1;
                    // Skip-and-warn on the issue-#77 endpoint bail: a pre-fix
                    // durable WAL may hold a ghost edge whose endpoint was
                    // tombstoned. Recovery must still open the database rather
                    // than abort, so drop the offending edge and continue.
                    match self.apply_edge_insertion(src_vid, dst_vid, edge_type, eid, properties) {
                        Ok(()) => {
                            // Restore edge type name metadata if present
                            if let Some(name) = edge_type_name {
                                self.edge_types.insert(eid, name);
                            }
                            // Restore the write-time timestamps, mirroring
                            // `insert_edge_impl`'s `or_insert`/`insert` pair.
                            // Only on the Ok path: an edge skipped for the
                            // issue-#77 endpoint bail must leave no trace.
                            if let Some(ts) = created_at {
                                self.edge_created_at.entry(eid).or_insert(ts);
                            }
                            if let Some(ts) = updated_at {
                                self.edge_updated_at.insert(eid, ts);
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                ?eid,
                                ?src_vid,
                                ?dst_vid,
                                error = %e,
                                "WAL replay: skipping edge insertion to a deleted endpoint (issue #77)"
                            );
                        }
                    }
                }
                Mutation::DeleteEdge {
                    eid,
                    src_vid,
                    dst_vid,
                    edge_type,
                    version: _,
                    edge_type_name: _,
                } => {
                    self.current_version += 1;
                    self.apply_edge_deletion(eid, src_vid, dst_vid, edge_type);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A change of a property reaches the rows of its label and no others,
    /// including one whose labels only older layers know, and the removals.
    #[test]
    fn a_changed_property_moves_in_the_rows_of_its_label() {
        let mut schema = uni_common::Schema::default();
        uni_common::core::schema::SchemaDraft::new(&mut schema)
            .add_label("Doc")
            .unwrap();
        let props = |of: &[(&str, Value)]| -> Properties {
            of.iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect()
        };
        let a = |n: i64| props(&[("a", Value::Int(n))]);
        let (doc, other, older) = (Vid::new(1), Vid::new(2), Vid::new(3));
        let mut l0 = L0Buffer::new(0, None);
        l0.insert_vertex_with_labels(doc, a(1), &["Doc".to_string()]);
        l0.insert_vertex_with_labels(other, a(2), &["Other".to_string()]);
        l0.insert_vertex(older, props(&[("a", Value::Null)]));
        assert_eq!(l0.vids_without_labels(), HashSet::from([older]));
        assert!(l0.vertex_removals.contains(older, "a"));

        let labels = HashMap::from([(older, vec!["Doc".to_string()])]);
        let mut change = PropertyChange {
            entity: "Doc".to_string(),
            property: "a".to_string(),
            renamed_to: Some("c".to_string()),
            only_unused: false,
        };
        let mut found = RowsInTheWay::default();
        l0.look_for_rows_in_the_way(&schema, &change, &labels, &mut found);
        assert!(found.into_blockers(&change).is_empty());
        l0.change_property(&schema, &change, &labels);
        assert_eq!(l0.vertex_properties[&doc], props(&[("c", Value::Int(1))]));
        assert_eq!(l0.vertex_properties[&other], a(2));
        assert!(l0.vertex_removals.contains(older, "c"));
        assert!(!l0.vertex_removals.contains(older, "a"));

        change.property = "c".to_string();
        change.renamed_to = None;
        l0.change_property(&schema, &change, &labels);
        assert!(l0.vertex_properties[&doc].is_empty());
        assert!(!l0.vertex_removals.contains(older, "c"));
    }

    /// The same for relationships, found by the id of their type where the
    /// buffer has no name for it.
    #[test]
    fn a_changed_property_moves_in_the_relationships_of_its_type() {
        let mut schema = uni_common::Schema::default();
        let knows = uni_common::core::schema::SchemaDraft::new(&mut schema)
            .add_edge_type("KNOWS", vec![], vec![])
            .unwrap();
        let a = Properties::from([("a".to_string(), Value::Int(1))]);
        let (named, unnamed, other) = (Eid::new(1), Eid::new(2), Eid::new(3));
        let mut l0 = L0Buffer::new(0, None);
        for (eid, id, name) in [
            (named, knows, Some("KNOWS")),
            (unnamed, knows, None),
            (other, knows + 1, Some("LIKES")),
        ] {
            let name = name.map(str::to_string);
            l0.insert_edge(Vid::new(1), Vid::new(2), id, eid, a.clone(), name)
                .unwrap();
        }
        let change = PropertyChange {
            entity: "KNOWS".to_string(),
            property: "a".to_string(),
            renamed_to: None,
            only_unused: false,
        };
        l0.change_property(&schema, &change, &HashMap::new());
        assert!(l0.edge_properties[&named].is_empty());
        assert!(l0.edge_properties[&unnamed].is_empty());
        assert_eq!(l0.edge_properties[&other], a);
    }

    /// A label and an edge type of one name share their properties, so nodes
    /// and relationships change together; undeclared nodes stay as they are.
    #[test]
    fn a_changed_property_moves_in_nodes_and_relationships_of_one_name() {
        let mut schema = uni_common::Schema::default();
        let mut draft = uni_common::core::schema::SchemaDraft::new(&mut schema);
        let same = draft.add_edge_type("SAME", vec![], vec![]).unwrap();
        let only_edges = schema.clone();
        uni_common::core::schema::SchemaDraft::new(&mut schema)
            .add_label("SAME")
            .unwrap();
        let of = |name: &str| Properties::from([(name.to_string(), Value::Int(1))]);
        let change = PropertyChange {
            entity: "SAME".to_string(),
            property: "a".to_string(),
            renamed_to: Some("c".to_string()),
            only_unused: false,
        };
        for (schema, node_has) in [(schema, "c"), (only_edges, "a")] {
            let (vid, eid) = (Vid::new(1), Eid::new(1));
            let mut l0 = L0Buffer::new(0, None);
            l0.insert_vertex_with_labels(vid, of("a"), &["SAME".to_string()]);
            let name = Some("SAME".to_string());
            l0.insert_edge(vid, vid, same, eid, of("a"), name).unwrap();
            l0.change_property(&schema, &change, &HashMap::new());
            assert_eq!(l0.vertex_properties[&vid], of(node_has));
            assert_eq!(l0.edge_properties[&eid], of("c"));
        }
    }

    /// A transaction buffer's identity memo is neither merged into the main
    /// buffer nor copied by a fork, so neither carries its charge.
    #[test]
    fn merge_and_clone_leave_the_identity_memo_charge_out() {
        let mut tx = L0Buffer::new(0, None);
        for i in 0..100u64 {
            tx.edge_identity_memo
                .identities
                .insert(Eid::new(i), (Vid::new(1), Vid::new(i + 2), 0));
        }
        tx.edge_identity_memo.scanned.insert((Vid::new(1), 0));
        let added = tx.edge_identity_memo.charge(0, 0);
        tx.estimated_size += added;
        assert_eq!(
            added,
            100 * EdgeIdentityMemo::IDENTITY_BYTES + EdgeIdentityMemo::SCANNED_BYTES
        );

        let mut main = L0Buffer::new(0, None);
        main.merge(&tx).unwrap();
        assert_eq!(main.estimated_size, 0, "a merge carries no memo bytes");
        assert_eq!(tx.clone().estimated_size, 0, "a fork carries no memo bytes");
    }

    /// The `InsertVertex` replay arm is a hand-written twin of
    /// `apply_vertex_write` rather than a call to it, so it can drift — and it
    /// had: the timestamps were dropped, so a vertex recovered from the WAL
    /// came back with a null `created_at`/`updated_at` that the next flush
    /// baked into L1. This pins the fields the two paths must agree on, so the
    /// next field added to one and forgotten in the other fails here instead of
    /// silently reaching users.
    #[test]
    fn replay_reconstructs_what_the_live_vertex_write_produced() -> Result<()> {
        let vid = Vid::new(1);
        let mut props = HashMap::new();
        props.insert("name".to_string(), "ada".into());
        let labels = vec!["Person".to_string()];

        let mut live = L0Buffer::new(0, None);
        live.insert_vertex_with_labels(vid, props.clone(), &labels);

        // Fed the record the live path appends, replay must land in the same
        // place. The timestamps come from `live` because that is exactly what
        // the WAL now carries.
        let mut replayed = L0Buffer::new(0, None);
        replayed.replay_mutations(vec![Mutation::InsertVertex {
            vid,
            properties: props,
            labels,
            created_at: live.vertex_created_at.get(&vid).copied(),
            updated_at: live.vertex_updated_at.get(&vid).copied(),
        }])?;

        assert_eq!(
            replayed.vertex_properties.get(&vid),
            live.vertex_properties.get(&vid)
        );
        assert_eq!(
            replayed.vertex_labels.get(&vid),
            live.vertex_labels.get(&vid)
        );
        assert_eq!(
            replayed.vertex_versions.get(&vid),
            live.vertex_versions.get(&vid)
        );
        assert_eq!(
            replayed.vertex_created_at.get(&vid),
            live.vertex_created_at.get(&vid),
            "replay dropped created_at"
        );
        assert_eq!(
            replayed.vertex_updated_at.get(&vid),
            live.vertex_updated_at.get(&vid),
            "replay dropped updated_at"
        );
        assert_eq!(
            replayed.label_to_vids.get("Person"),
            live.label_to_vids.get("Person")
        );
        assert!(replayed.graph.contains_vertex(vid));
        Ok(())
    }

    /// Edge counterpart of the above. The edge replay arm *does* share
    /// `apply_edge_insertion` with the live path, so only what sits outside
    /// that helper can drift — which is precisely where the timestamps live.
    #[test]
    fn replay_reconstructs_what_the_live_edge_write_produced() -> Result<()> {
        let (src, dst, eid) = (Vid::new(1), Vid::new(2), Eid::new(10));

        let mut live = L0Buffer::new(0, None);
        live.insert_vertex(src, HashMap::new());
        live.insert_vertex(dst, HashMap::new());
        live.insert_edge(src, dst, 0, eid, HashMap::new(), Some("KNOWS".to_string()))?;

        let mut replayed = L0Buffer::new(0, None);
        replayed.replay_mutations(vec![
            Mutation::InsertVertex {
                vid: src,
                properties: HashMap::new(),
                labels: vec![],
                created_at: live.vertex_created_at.get(&src).copied(),
                updated_at: live.vertex_updated_at.get(&src).copied(),
            },
            Mutation::InsertVertex {
                vid: dst,
                properties: HashMap::new(),
                labels: vec![],
                created_at: live.vertex_created_at.get(&dst).copied(),
                updated_at: live.vertex_updated_at.get(&dst).copied(),
            },
            Mutation::InsertEdge {
                src_vid: src,
                dst_vid: dst,
                edge_type: 0,
                eid,
                version: live.edge_versions.get(&eid).copied().unwrap_or(0),
                properties: HashMap::new(),
                edge_type_name: Some("KNOWS".to_string()),
                created_at: live.edge_created_at.get(&eid).copied(),
                updated_at: live.edge_updated_at.get(&eid).copied(),
            },
        ])?;

        assert_eq!(
            replayed.edge_endpoints.get(&eid),
            live.edge_endpoints.get(&eid)
        );
        assert_eq!(replayed.edge_types.get(&eid), live.edge_types.get(&eid));
        assert_eq!(
            replayed.edge_created_at.get(&eid),
            live.edge_created_at.get(&eid),
            "replay dropped created_at"
        );
        assert_eq!(
            replayed.edge_updated_at.get(&eid),
            live.edge_updated_at.get(&eid),
            "replay dropped updated_at"
        );
        Ok(())
    }

    #[test]
    fn test_l0_buffer_ops() -> Result<()> {
        let mut l0 = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let eid_ab = Eid::new(101);

        l0.insert_edge(vid_a, vid_b, 1, eid_ab, HashMap::new(), None)?;

        let neighbors = l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].0, vid_b);
        assert_eq!(neighbors[0].1, eid_ab);

        l0.delete_edge(eid_ab, vid_a, vid_b, 1)?;
        assert!(l0.is_tombstoned(eid_ab));

        // Verify neighbors are empty after deletion
        let neighbors_after = l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(neighbors_after.len(), 0);

        Ok(())
    }

    /// Regression for review #5: merging an edge whose endpoint is tombstoned
    /// in the target buffer must be rejected up front (`validate_merge_edge_endpoints`)
    /// and `merge` must be atomic — never partially applied. Before the fix this
    /// bailed only *inside* `merge`, after the durable WAL flush, leaving a ghost
    /// commit that made the database unopenable on replay.
    #[test]
    fn validate_merge_rejects_edge_to_tombstoned_endpoint() {
        let mut main = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        main.insert_vertex(vid_a, HashMap::new());
        main.insert_vertex(vid_b, HashMap::new());
        main.delete_vertex(vid_b).unwrap(); // B is now tombstoned in main

        // A transaction that inserts an edge A -> B (B tombstoned in main).
        let mut tx = L0Buffer::new(0, None);
        let eid = Eid::new(101);
        tx.insert_edge(vid_a, vid_b, 1, eid, HashMap::new(), None)
            .unwrap();

        assert!(
            main.validate_merge_edge_endpoints(&tx).is_err(),
            "edge to a tombstoned endpoint must be rejected before merge"
        );
        // merge validates first, so it errors and leaves main untouched (atomic).
        assert!(
            main.merge(&tx).is_err(),
            "merge must reject, not bail mid-apply"
        );
        assert!(
            !main.edge_endpoints.contains_key(&eid),
            "a rejected merge must not have partially applied the edge"
        );
    }

    /// When the transaction re-inserts the endpoint vertex, the edge is valid
    /// (the insert clears the tombstone) and the merge succeeds.
    #[test]
    fn validate_merge_allows_edge_when_endpoint_reinserted() {
        let mut main = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        main.insert_vertex(vid_a, HashMap::new());
        main.insert_vertex(vid_b, HashMap::new());
        main.delete_vertex(vid_b).unwrap();

        let mut tx = L0Buffer::new(0, None);
        tx.insert_vertex(vid_b, HashMap::new()); // re-insert B
        let eid = Eid::new(101);
        tx.insert_edge(vid_a, vid_b, 1, eid, HashMap::new(), None)
            .unwrap();

        assert!(main.validate_merge_edge_endpoints(&tx).is_ok());
        assert!(main.merge(&tx).is_ok());
        assert!(main.edge_endpoints.contains_key(&eid));
    }

    /// Edges between live endpoints merge as before — no false positives.
    #[test]
    fn validate_merge_allows_edge_to_live_endpoints() {
        let mut main = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        main.insert_vertex(vid_a, HashMap::new());
        main.insert_vertex(vid_b, HashMap::new());

        let mut tx = L0Buffer::new(0, None);
        let eid = Eid::new(101);
        tx.insert_edge(vid_a, vid_b, 1, eid, HashMap::new(), None)
            .unwrap();

        assert!(main.validate_merge_edge_endpoints(&tx).is_ok());
        assert!(main.merge(&tx).is_ok());
        assert!(main.edge_endpoints.contains_key(&eid));
    }

    #[test]
    fn test_l0_buffer_multiple_edges() -> Result<()> {
        let mut l0 = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let vid_c = Vid::new(3);
        let eid_ab = Eid::new(101);
        let eid_ac = Eid::new(102);

        l0.insert_edge(vid_a, vid_b, 1, eid_ab, HashMap::new(), None)?;
        l0.insert_edge(vid_a, vid_c, 1, eid_ac, HashMap::new(), None)?;

        let neighbors = l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(neighbors.len(), 2);

        // Delete one edge
        l0.delete_edge(eid_ab, vid_a, vid_b, 1)?;

        // Should still have one neighbor
        let neighbors_after = l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(neighbors_after.len(), 1);
        assert_eq!(neighbors_after[0].0, vid_c);

        Ok(())
    }

    #[test]
    fn test_l0_buffer_edge_type_filter() -> Result<()> {
        let mut l0 = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let vid_c = Vid::new(3);
        let eid_ab = Eid::new(101);
        let eid_ac = Eid::new(201); // Different edge type

        l0.insert_edge(vid_a, vid_b, 1, eid_ab, HashMap::new(), None)?;
        l0.insert_edge(vid_a, vid_c, 2, eid_ac, HashMap::new(), None)?;

        // Filter by edge type 1
        let type1_neighbors = l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(type1_neighbors.len(), 1);
        assert_eq!(type1_neighbors[0].0, vid_b);

        // Filter by edge type 2
        let type2_neighbors = l0.get_neighbors(vid_a, 2, Direction::Outgoing);
        assert_eq!(type2_neighbors.len(), 1);
        assert_eq!(type2_neighbors[0].0, vid_c);

        Ok(())
    }

    #[test]
    fn test_l0_buffer_incoming_edges() -> Result<()> {
        let mut l0 = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let vid_c = Vid::new(3);
        let eid_ab = Eid::new(101);
        let eid_cb = Eid::new(102);

        // a -> b and c -> b
        l0.insert_edge(vid_a, vid_b, 1, eid_ab, HashMap::new(), None)?;
        l0.insert_edge(vid_c, vid_b, 1, eid_cb, HashMap::new(), None)?;

        // Check incoming edges to b
        let incoming = l0.get_neighbors(vid_b, 1, Direction::Incoming);
        assert_eq!(incoming.len(), 2);

        Ok(())
    }

    /// Regression test: merge should preserve edges without properties
    #[test]
    fn test_merge_empty_props_edge() -> Result<()> {
        let mut main_l0 = L0Buffer::new(0, None);
        let mut tx_l0 = L0Buffer::new(0, None);

        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let eid_ab = Eid::new(101);

        // Insert edge with empty properties in transaction L0
        tx_l0.insert_edge(vid_a, vid_b, 1, eid_ab, HashMap::new(), None)?;

        // Verify edge exists in tx_l0
        assert!(tx_l0.edge_endpoints.contains_key(&eid_ab));
        assert!(!tx_l0.edge_properties.contains_key(&eid_ab)); // No properties entry

        // Merge into main L0
        main_l0.merge(&tx_l0)?;

        // Edge should exist in main L0 after merge
        assert!(main_l0.edge_endpoints.contains_key(&eid_ab));
        let neighbors = main_l0.get_neighbors(vid_a, 1, Direction::Outgoing);
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0].0, vid_b);

        Ok(())
    }

    /// Regression test: WAL replay should use CRDT merge semantics
    #[test]
    fn test_replay_crdt_merge() -> Result<()> {
        use crate::runtime::wal::Mutation;
        use serde_json::json;
        use uni_common::Value;

        let mut l0 = L0Buffer::new(0, None);
        let vid = Vid::new(1);

        // Create GCounter CRDT values using correct serde format:
        // {"t": "gc", "d": {"counts": {...}}}
        let counter1: Value = json!({
            "t": "gc",
            "d": {"counts": {"node1": 5}}
        })
        .into();
        let counter2: Value = json!({
            "t": "gc",
            "d": {"counts": {"node2": 3}}
        })
        .into();

        // First mutation: insert vertex with counter1
        let mut props1 = HashMap::new();
        props1.insert("counter".to_string(), counter1.clone());
        l0.replay_mutations(vec![Mutation::InsertVertex {
            vid,
            properties: props1,
            labels: vec![],
            created_at: None,
            updated_at: None,
        }])?;

        // Second mutation: insert same vertex with counter2 (should merge)
        let mut props2 = HashMap::new();
        props2.insert("counter".to_string(), counter2.clone());
        l0.replay_mutations(vec![Mutation::InsertVertex {
            vid,
            properties: props2,
            labels: vec![],
            created_at: None,
            updated_at: None,
        }])?;

        // Verify CRDT was merged (both node1 and node2 counts present)
        let stored_props = l0.vertex_properties.get(&vid).unwrap();
        let stored_counter = stored_props.get("counter").unwrap();

        // Convert back to serde_json::Value for nested access
        let stored_json: serde_json::Value = stored_counter.clone().into();
        // The merged counter should have both node1: 5 and node2: 3
        let data = stored_json.get("d").unwrap();
        let counts = data.get("counts").unwrap();
        assert_eq!(counts.get("node1"), Some(&json!(5)));
        assert_eq!(counts.get("node2"), Some(&json!(3)));

        Ok(())
    }

    #[test]
    fn test_merge_preserves_vertex_timestamps() -> Result<()> {
        let mut l0_main = L0Buffer::new(0, None);
        let mut l0_tx = L0Buffer::new(0, None);
        let vid = Vid::new(1);

        // Main buffer: insert vertex with timestamp T1
        let ts_main_created = 1000;
        let ts_main_updated = 1100;
        l0_main.insert_vertex(vid, HashMap::new());
        l0_main.vertex_created_at.insert(vid, ts_main_created);
        l0_main.vertex_updated_at.insert(vid, ts_main_updated);

        // Transaction buffer: update same vertex with timestamp T2 (later)
        let ts_tx_created = 2000; // should be ignored (main has older created_at)
        let ts_tx_updated = 2100; // should win (tx has newer updated_at)
        l0_tx.insert_vertex(vid, HashMap::new());
        l0_tx.vertex_created_at.insert(vid, ts_tx_created);
        l0_tx.vertex_updated_at.insert(vid, ts_tx_updated);

        // Merge transaction into main
        l0_main.merge(&l0_tx)?;

        // Verify created_at is oldest (from main)
        assert_eq!(
            *l0_main.vertex_created_at.get(&vid).unwrap(),
            ts_main_created,
            "created_at should preserve oldest timestamp"
        );

        // Verify updated_at is latest (from tx)
        assert_eq!(
            *l0_main.vertex_updated_at.get(&vid).unwrap(),
            ts_tx_updated,
            "updated_at should use latest timestamp"
        );

        Ok(())
    }

    #[test]
    fn test_merge_preserves_edge_timestamps() -> Result<()> {
        let mut l0_main = L0Buffer::new(0, None);
        let mut l0_tx = L0Buffer::new(0, None);
        let vid_a = Vid::new(1);
        let vid_b = Vid::new(2);
        let eid = Eid::new(100);

        // Main buffer: insert edge with timestamp T1
        let ts_main_created = 1000;
        let ts_main_updated = 1100;
        l0_main.insert_edge(vid_a, vid_b, 1, eid, HashMap::new(), None)?;
        l0_main.edge_created_at.insert(eid, ts_main_created);
        l0_main.edge_updated_at.insert(eid, ts_main_updated);

        // Transaction buffer: update same edge with timestamp T2 (later)
        let ts_tx_created = 2000; // should be ignored
        let ts_tx_updated = 2100; // should win
        l0_tx.insert_edge(vid_a, vid_b, 1, eid, HashMap::new(), None)?;
        l0_tx.edge_created_at.insert(eid, ts_tx_created);
        l0_tx.edge_updated_at.insert(eid, ts_tx_updated);

        // Merge transaction into main
        l0_main.merge(&l0_tx)?;

        // Verify created_at is oldest (from main)
        assert_eq!(
            *l0_main.edge_created_at.get(&eid).unwrap(),
            ts_main_created,
            "edge created_at should preserve oldest timestamp"
        );

        // Verify updated_at is latest (from tx)
        assert_eq!(
            *l0_main.edge_updated_at.get(&eid).unwrap(),
            ts_tx_updated,
            "edge updated_at should use latest timestamp"
        );

        Ok(())
    }

    #[test]
    fn test_merge_created_at_not_overwritten_for_existing_vertex() -> Result<()> {
        use uni_common::Value;

        let mut l0_main = L0Buffer::new(0, None);
        let mut l0_tx = L0Buffer::new(0, None);
        let vid = Vid::new(1);

        // Main buffer: vertex created at T1
        let ts_original = 1000;
        l0_main.insert_vertex(vid, HashMap::new());
        l0_main.vertex_created_at.insert(vid, ts_original);
        l0_main.vertex_updated_at.insert(vid, ts_original);

        // Transaction buffer: update vertex (created_at would be T2 if set)
        let ts_tx = 2000;
        let mut props = HashMap::new();
        props.insert("updated".to_string(), Value::String("yes".to_string()));
        l0_tx.insert_vertex(vid, props);
        l0_tx.vertex_created_at.insert(vid, ts_tx);
        l0_tx.vertex_updated_at.insert(vid, ts_tx);

        // Merge transaction into main
        l0_main.merge(&l0_tx)?;

        // Verify created_at was NOT overwritten (still T1, not T2)
        assert_eq!(
            *l0_main.vertex_created_at.get(&vid).unwrap(),
            ts_original,
            "created_at must not be overwritten for existing vertex"
        );

        // Verify updated_at WAS updated (now T2)
        assert_eq!(
            *l0_main.vertex_updated_at.get(&vid).unwrap(),
            ts_tx,
            "updated_at should reflect transaction timestamp"
        );

        // Verify properties were merged
        assert!(
            l0_main
                .vertex_properties
                .get(&vid)
                .unwrap()
                .contains_key("updated")
        );

        Ok(())
    }

    /// Test for Issue #23: Vertex labels preserved through replay_mutations
    #[test]
    fn test_replay_mutations_preserves_vertex_labels() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);
        let vid = Vid::new(42);

        // Create InsertVertex mutation with labels
        let mutations = vec![Mutation::InsertVertex {
            vid,
            properties: {
                let mut props = HashMap::new();
                props.insert(
                    "name".to_string(),
                    uni_common::Value::String("Alice".to_string()),
                );
                props
            },
            labels: vec!["Person".to_string(), "User".to_string()],
            created_at: None,
            updated_at: None,
        }];

        // Replay mutations
        l0.replay_mutations(mutations)?;

        // Verify vertex exists in L0
        assert!(l0.vertex_properties.contains_key(&vid));

        // Verify labels are preserved
        let labels = l0.get_vertex_labels(vid).expect("Labels should exist");
        assert_eq!(labels.len(), 2);
        assert!(labels.contains(&"Person".to_string()));
        assert!(labels.contains(&"User".to_string()));

        // Verify vertex is findable by label
        let person_vids = l0.vids_for_label("Person");
        assert_eq!(person_vids.len(), 1);
        assert_eq!(person_vids[0], vid);

        let user_vids = l0.vids_for_label("User");
        assert_eq!(user_vids.len(), 1);
        assert_eq!(user_vids[0], vid);

        Ok(())
    }

    /// Test for Issue #23: DeleteVertex labels preserved for tombstone flushing
    #[test]
    fn test_replay_mutations_preserves_delete_vertex_labels() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);
        let vid = Vid::new(99);

        // First insert vertex with labels
        l0.insert_vertex_with_labels(
            vid,
            HashMap::new(),
            &["Person".to_string(), "Admin".to_string()],
        );

        // Verify vertex and labels exist
        assert!(l0.vertex_properties.contains_key(&vid));
        let labels = l0.get_vertex_labels(vid).expect("Labels should exist");
        assert_eq!(labels.len(), 2);

        // Create DeleteVertex mutation with labels
        let mutations = vec![Mutation::DeleteVertex {
            vid,
            labels: vec!["Person".to_string(), "Admin".to_string()],
        }];

        // Replay deletion
        l0.replay_mutations(mutations)?;

        // Verify vertex is tombstoned
        assert!(l0.vertex_tombstones.contains(&vid));

        // Verify labels are preserved in L0 (needed for Issue #76 tombstone flushing)
        // The labels should still be accessible for the flush logic to know which tables to update
        let labels = l0.get_vertex_labels(vid);
        assert!(
            labels.is_some(),
            "Labels should be preserved even after deletion for tombstone flushing"
        );

        Ok(())
    }

    /// Test for Issue #28: Edge type name preserved through replay_mutations
    #[test]
    fn test_replay_mutations_preserves_edge_type_name() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);
        let src = Vid::new(1);
        let dst = Vid::new(2);
        let eid = Eid::new(500);
        let edge_type = 100;

        // Create InsertEdge mutation with edge_type_name
        let mutations = vec![Mutation::InsertEdge {
            src_vid: src,
            dst_vid: dst,
            edge_type,
            eid,
            version: 1,
            properties: {
                let mut props = HashMap::new();
                props.insert("since".to_string(), uni_common::Value::Int(2020));
                props
            },
            edge_type_name: Some("KNOWS".to_string()),
            created_at: None,
            updated_at: None,
        }];

        // Replay mutations
        l0.replay_mutations(mutations)?;

        // Verify edge exists in L0
        assert!(l0.edge_endpoints.contains_key(&eid));

        // Verify edge type name is preserved
        let type_name = l0.get_edge_type(eid).expect("Edge type name should exist");
        assert_eq!(type_name, "KNOWS");

        // Verify edge is findable by type name
        let knows_eids = l0.eids_for_type("KNOWS");
        assert_eq!(knows_eids.len(), 1);
        assert_eq!(knows_eids[0], eid);

        Ok(())
    }

    /// Test for Issue #28: Edge type mapping survives multiple replay cycles
    #[test]
    fn test_edge_type_mapping_survives_multiple_replays() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);

        // Replay multiple edge insertions with different types
        let mutations = vec![
            Mutation::InsertEdge {
                src_vid: Vid::new(1),
                dst_vid: Vid::new(2),
                edge_type: 100,
                eid: Eid::new(1000),
                version: 1,
                properties: HashMap::new(),
                edge_type_name: Some("KNOWS".to_string()),
                created_at: None,
                updated_at: None,
            },
            Mutation::InsertEdge {
                src_vid: Vid::new(2),
                dst_vid: Vid::new(3),
                edge_type: 101,
                eid: Eid::new(1001),
                version: 2,
                properties: HashMap::new(),
                edge_type_name: Some("LIKES".to_string()),
                created_at: None,
                updated_at: None,
            },
            Mutation::InsertEdge {
                src_vid: Vid::new(3),
                dst_vid: Vid::new(1),
                edge_type: 100,
                eid: Eid::new(1002),
                version: 3,
                properties: HashMap::new(),
                edge_type_name: Some("KNOWS".to_string()),
                created_at: None,
                updated_at: None,
            },
        ];

        l0.replay_mutations(mutations)?;

        // Verify all edge type mappings are preserved
        assert_eq!(l0.get_edge_type(Eid::new(1000)), Some("KNOWS"));
        assert_eq!(l0.get_edge_type(Eid::new(1001)), Some("LIKES"));
        assert_eq!(l0.get_edge_type(Eid::new(1002)), Some("KNOWS"));

        // Verify edges can be queried by type
        let knows_edges = l0.eids_for_type("KNOWS");
        assert_eq!(knows_edges.len(), 2);
        assert!(knows_edges.contains(&Eid::new(1000)));
        assert!(knows_edges.contains(&Eid::new(1002)));

        let likes_edges = l0.eids_for_type("LIKES");
        assert_eq!(likes_edges.len(), 1);
        assert_eq!(likes_edges[0], Eid::new(1001));

        Ok(())
    }

    /// Test for Issue #23 + #28: Combined vertex labels and edge types in replay
    #[test]
    fn test_replay_mutations_combined_labels_and_edge_types() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);
        let alice = Vid::new(1);
        let bob = Vid::new(2);
        let eid = Eid::new(100);

        // Simulate crash recovery scenario: replay full transaction log
        let mutations = vec![
            // Insert Alice with Person label
            Mutation::InsertVertex {
                vid: alice,
                properties: {
                    let mut props = HashMap::new();
                    props.insert(
                        "name".to_string(),
                        uni_common::Value::String("Alice".to_string()),
                    );
                    props
                },
                labels: vec!["Person".to_string()],
                created_at: None,
                updated_at: None,
            },
            // Insert Bob with Person label
            Mutation::InsertVertex {
                vid: bob,
                properties: {
                    let mut props = HashMap::new();
                    props.insert(
                        "name".to_string(),
                        uni_common::Value::String("Bob".to_string()),
                    );
                    props
                },
                labels: vec!["Person".to_string()],
                created_at: None,
                updated_at: None,
            },
            // Create KNOWS edge between them
            Mutation::InsertEdge {
                src_vid: alice,
                dst_vid: bob,
                edge_type: 1,
                eid,
                version: 3,
                properties: HashMap::new(),
                edge_type_name: Some("KNOWS".to_string()),
                created_at: None,
                updated_at: None,
            },
        ];

        // Replay all mutations
        l0.replay_mutations(mutations)?;

        // Verify vertex labels preserved
        assert_eq!(l0.get_vertex_labels(alice).unwrap().len(), 1);
        assert_eq!(l0.get_vertex_labels(bob).unwrap().len(), 1);
        assert_eq!(l0.vids_for_label("Person").len(), 2);

        // Verify edge type name preserved
        assert_eq!(l0.get_edge_type(eid).unwrap(), "KNOWS");
        assert_eq!(l0.eids_for_type("KNOWS").len(), 1);

        // Verify graph structure
        let alice_neighbors = l0.get_neighbors(alice, 1, Direction::Outgoing);
        assert_eq!(alice_neighbors.len(), 1);
        assert_eq!(alice_neighbors[0].0, bob);

        Ok(())
    }

    /// Test for Issue #23: Empty labels should deserialize correctly (backward compat)
    #[test]
    fn test_replay_mutations_backward_compat_empty_labels() -> Result<()> {
        use crate::runtime::wal::Mutation;

        let mut l0 = L0Buffer::new(0, None);
        let vid = Vid::new(1);

        // Simulate old WAL format: InsertVertex with empty labels
        // (This tests #[serde(default)] behavior)
        let mutations = vec![Mutation::InsertVertex {
            vid,
            properties: HashMap::new(),
            labels: vec![], // Empty labels (old format compatibility)
            created_at: None,
            updated_at: None,
        }];

        l0.replay_mutations(mutations)?;

        // Vertex should exist
        assert!(l0.vertex_properties.contains_key(&vid));

        // Labels should be empty but entry should exist in vertex_labels
        let labels = l0.get_vertex_labels(vid);
        assert!(labels.is_some(), "Labels entry should exist even if empty");
        assert_eq!(labels.unwrap().len(), 0);

        Ok(())
    }

    #[test]
    fn test_now_nanos_returns_nanosecond_range() {
        // Test that now_nanos() returns a value in nanosecond range
        // As of 2025, Unix timestamp in nanoseconds should be > 1.7e18
        // (2025-01-01 is approximately 1,735,689,600 seconds = 1.735e18 nanoseconds)
        let now = now_nanos();

        // Verify it's in nanosecond range (not microseconds which would be 1000x smaller)
        assert!(
            now > 1_700_000_000_000_000_000,
            "now_nanos() returned {}, expected > 1.7e18 for nanoseconds",
            now
        );

        // Sanity check: should also be less than year 2100 in nanoseconds (4.1e18)
        assert!(
            now < 4_100_000_000_000_000_000,
            "now_nanos() returned {}, expected < 4.1e18",
            now
        );
    }
}

#[cfg(test)]
mod wal_append_regressions {
    use super::*;
    use object_store::memory::InMemory;
    use object_store::path::Path;

    /// An edge insert refused for a deleted endpoint reports failure, so it
    /// must not be logged: a plain append is requeued on a failed flush and
    /// replayed on recovery as though it had been applied.
    #[tokio::test]
    async fn refused_edge_insert_is_not_logged() -> anyhow::Result<()> {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let wal = Arc::new(WriteAheadLog::new(store, Path::from("wal")));
        let mut l0 = L0Buffer::new(0, Some(Arc::clone(&wal)));
        let (a, b) = (Vid::new(1), Vid::new(2));
        l0.insert_vertex(a, Default::default());
        l0.insert_vertex(b, Default::default());
        l0.delete_vertex(b)?;
        let refused = l0.insert_edge(a, b, 1, Eid::new(3), Default::default(), None);
        assert!(refused.is_err(), "an edge to a deleted endpoint is refused");
        wal.flush().await?;
        let logged_edges = wal
            .replay()
            .await?
            .iter()
            .filter(|m| matches!(m, Mutation::InsertEdge { .. }))
            .count();
        assert_eq!(
            logged_edges, 0,
            "a refused edge insert must not reach the WAL"
        );
        Ok(())
    }
}

#[cfg(test)]
mod key_retirement_regressions {
    use super::*;

    #[test]
    fn reverse_keys_preserve_reassigned_owners_and_cascade_retirement() {
        let mut l0 = L0Buffer::new(0, None);
        let a = Vid::new(1);
        let b = Vid::new(2);
        l0.insert_vertex(a, Default::default());
        l0.insert_vertex(b, Default::default());
        let key = serialize_constraint_key("Item", &[("key".into(), Value::Int(1))]);
        l0.insert_constraint_key(key.clone(), a);
        l0.insert_constraint_key(key.clone(), b);
        l0.insert_merge_guard_key(key.clone(), a);
        l0.insert_merge_guard_key(key.clone(), b);
        let edge = Eid::new(3);
        l0.insert_edge(a, b, 1, edge, Default::default(), None)
            .unwrap();
        l0.insert_edge_constraint_key(key.clone(), edge);
        let mut l0 = l0.clone();
        l0.delete_vertex(a).unwrap();
        assert_eq!(l0.constraint_index.get(&key), Some(&b));
        assert_eq!(l0.merge_guard_index.get(&key), Some(&b));
        assert!(l0.edge_constraint_index.is_empty());
        l0.delete_vertex(b).unwrap();
        assert!(l0.constraint_index.is_empty());
        assert!(l0.merge_guard_index.is_empty());
    }
}
