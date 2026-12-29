// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Unified adjacency manager orchestrating Main CSR, L0-csr overlay, and Shadow CSR.
//!
//! Implements a dual-CSR architecture where:
//! - **Main CSR**: packed adjacency for all alive edges (one per edge_type + direction)
//! - **L0-csr overlay**: concurrent insert/delete buffer that survives data flush
//! - **Shadow CSR**: tracks deleted edges with version ranges for time-travel queries
//!
//! Regular queries read Main CSR + overlay with zero version filtering.
//! Snapshot queries additionally filter by version and resurrect shadow entries.
//!
//! # Read-path cost model
//!
//! Every read consults three layers in order:
//! 1. **Main CSR** — single `DashMap` lookup keyed by `(edge_type, direction)` →
//!    O(out-degree) entry scan.
//! 2. **Frozen segments** — a `Vec<Arc<FrozenCsrSegment>>`. Each frozen segment is a
//!    plain `HashMap` (lock-free read). The read iterates this vec; each segment is
//!    short-circuited when it contributed no edges of the queried
//!    `(edge_type, direction)` (the lookup of its inserts misses, and the same
//!    lookup serves the read when it hits), AND its tombstones map is empty.
//!    Both checks are O(1).
//! 3. **Active overlay** — single `RwLock<L0CsrSegment>` taken once per read; same
//!    short-circuits applied as for frozen segments.
//!
//! Frozen segments are pure RAM. The on-disk Lance L1 delta is a write-through redo
//! log, not consulted on the read hot path. Frozen segments are merged back into the
//! Main CSR by [`AdjacencyManager::compact`], spawned from the writer's flush path
//! once the segment count exceeds a small threshold.
//!
//! When extending the read path, preserve the invariant that any segment carrying a
//! tombstone — even for an unrelated edge type — must run the `retain` pass against
//! `result`, because tombstones can shadow edges materialized from layers below.

use crate::storage::adjacency_budget::{
    AdjacencyBudget, CsrKey, CsrLease, CsrLeaseHolder, SlotTable,
};
use crate::storage::adjacency_overlay::{FrozenCsrSegment, L0CsrSegment, OverlayTombstone};
use crate::storage::csr::MainCsr;
use crate::storage::direction::Direction;
use crate::storage::manager::StorageManager;
use crate::storage::shadow_csr::{ShadowCsr, ShadowEdge};
use dashmap::DashMap;
use parking_lot::{RwLock, RwLockReadGuard};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uni_common::core::id::{Eid, Vid};

/// Versions currently pinned by in-flight readers, and how far semantic
/// compaction has merged history.
///
/// Two users:
///
/// * Shadow-CSR GC reclaims no entry a live reader still resolves. The
///   readers of the live shadow are the `StorageManager::pinned_at_version`
///   views every read-write transaction takes, and the safe floor is the
///   minimum version among them.
/// * Semantic compaction merges no vertex row above the oldest pin, and folds
///   no edge delta above the oldest edge-tier pin ([`Self::begin_merge`]), so
///   every registered reader still finds its rows. Folded adjacency (L2) rows
///   carry no version, so an edge-tier pin must sit below every version its
///   reader cannot see: a transaction registers its edge tier below the bulk
///   loads it excludes ([`Self::pin_transaction`]), and a session pinned to a
///   snapshot that reads the live tables registers both tiers at its ceiling
///   ([`Self::pin_checked`]).
///
/// A merge also raises the *horizon*: the version below which merged history
/// is gone. A reader pinned below it, registered afterwards, would read a
/// merged row in place of the rows it should see, so [`Self::pin_checked`]
/// says whether a new pin is still readable. Registration and the floor read
/// share one lock, so a pin either constrains a merge or sees its bound.
///
/// Refcounted rather than a set: several transactions routinely pin the same
/// version, and the floor must not rise until the last of them is gone.
#[derive(Debug, Default)]
pub struct PinnedVersions {
    state: parking_lot::Mutex<PinState>,
}

#[derive(Debug, Default)]
struct PinState {
    counts: std::collections::BTreeMap<u64, usize>,
    /// The subset of `counts` whose edge tier is versioned too.
    edge_counts: std::collections::BTreeMap<u64, usize>,
    /// Merged history ends below this version.
    horizon: u64,
    /// Bounds of the merges in flight, by token: each merges nothing above its
    /// bound (`u64::MAX` when nothing was pinned when it started).
    in_flight: HashMap<u64, u64>,
    next_token: u64,
}

/// One merge registered by [`PinnedVersions::begin_merge`].
#[derive(Debug)]
#[must_use = "end the merge with `PinnedVersions::end_merge`"]
pub struct MergeToken(u64);

impl PinnedVersions {
    /// Register `version` as pinned until the returned guard drops, for a
    /// reader whose edge tier is live.
    pub fn pin(self: &Arc<Self>, version: u64) -> PinGuard {
        let mut state = self.state.lock();
        *state.counts.entry(version).or_insert(0) += 1;
        PinGuard {
            versions: Arc::clone(self),
            version,
            edge_version: None,
        }
    }

    /// Register a transaction's pins until the returned guard drops: its
    /// vertex tier at `version`, its edge tier at `edge_version`.
    ///
    /// `edge_version` is at most `version`, lower when the transaction excludes
    /// a bulk load at or below its ceiling: compaction folds deltas at or
    /// below the edge pin into unversioned L2 rows, where an excluded load's
    /// edges could no longer be told apart.
    ///
    /// Unlike [`Self::pin_checked`] nothing is reported back. A transaction
    /// pins the newest version, and a merge only ever folds rows that were
    /// flushed before it started, all of which are at or below that.
    pub fn pin_transaction(self: &Arc<Self>, version: u64, edge_version: u64) -> PinGuard {
        debug_assert!(edge_version <= version);
        let mut state = self.state.lock();
        *state.counts.entry(version).or_insert(0) += 1;
        *state.edge_counts.entry(edge_version).or_insert(0) += 1;
        PinGuard {
            versions: Arc::clone(self),
            version,
            edge_version: Some(edge_version),
        }
    }

    /// Register `version` as pinned for a reader whose vertex and edge tiers
    /// are both read at it, and say whether history at `version` is still
    /// whole: no finished or running merge reaches above it.
    pub fn pin_checked(self: &Arc<Self>, version: u64) -> (PinGuard, bool) {
        let mut state = self.state.lock();
        *state.counts.entry(version).or_insert(0) += 1;
        *state.edge_counts.entry(version).or_insert(0) += 1;
        let readable =
            version >= state.horizon && state.in_flight.values().all(|bound| version >= *bound);
        (
            PinGuard {
                versions: Arc::clone(self),
                version,
                edge_version: Some(version),
            },
            readable,
        )
    }

    /// The lowest version any in-flight reader is pinned at.
    pub fn min_pinned(&self) -> Option<u64> {
        self.state.lock().counts.keys().next().copied()
    }

    /// The versions in-flight readers are pinned at, in ascending order.
    #[must_use]
    pub fn pinned(&self) -> Vec<u64> {
        self.state.lock().counts.keys().copied().collect()
    }

    /// Whether an in-flight reader is pinned at one of `versions`, and so reads
    /// a row that was the newest of its node or relationship in just those.
    #[must_use]
    pub fn is_pinned_within(&self, versions: std::ops::Range<u64>) -> bool {
        !versions.is_empty() && self.state.lock().counts.range(versions).next().is_some()
    }

    /// Number of distinct pinned versions; for tests and diagnostics.
    pub fn distinct_pinned(&self) -> usize {
        self.state.lock().counts.len()
    }

    /// Starts a merge: returns the oldest pinned version, above which the
    /// merge must keep every row as it is, and registers the merge so a pin
    /// registered meanwhile below its bound is reported unreadable. An
    /// `edge_tier` merge (edge deltas) considers only the pins of readers
    /// whose edge tier is versioned.
    pub fn begin_merge(&self, edge_tier: bool) -> (Option<u64>, MergeToken) {
        let mut state = self.state.lock();
        let pins = if edge_tier {
            &state.edge_counts
        } else {
            &state.counts
        };
        let floor = pins.keys().next().copied();
        let token = state.next_token;
        state.next_token += 1;
        state.in_flight.insert(token, floor.unwrap_or(u64::MAX));
        (floor, MergeToken(token))
    }

    /// Ends a merge that lost the history below `merged_through` (0 when it
    /// lost none), raising the horizon to it.
    pub fn end_merge(&self, token: MergeToken, merged_through: u64) {
        let mut state = self.state.lock();
        state.in_flight.remove(&token.0);
        state.horizon = state.horizon.max(merged_through);
    }

    /// Raises the horizon to at least `version` (one recorded by an earlier
    /// process).
    pub fn raise_horizon(&self, version: u64) {
        let mut state = self.state.lock();
        state.horizon = state.horizon.max(version);
    }

    /// The version below which merged history is gone.
    pub fn horizon(&self) -> u64 {
        self.state.lock().horizon
    }
}

/// Releases its version from [`PinnedVersions`] on drop.
#[derive(Debug)]
pub struct PinGuard {
    versions: Arc<PinnedVersions>,
    version: u64,
    /// The edge-tier pin, when this reader's edge tier is versioned.
    edge_version: Option<u64>,
}

impl Drop for PinGuard {
    fn drop(&mut self) {
        fn release(counts: &mut std::collections::BTreeMap<u64, usize>, version: u64) {
            if let Some(n) = counts.get_mut(&version) {
                *n -= 1;
                if *n == 0 {
                    counts.remove(&version);
                }
            }
        }
        let mut state = self.versions.state.lock();
        release(&mut state.counts, self.version);
        if let Some(edge_version) = self.edge_version {
            release(&mut state.edge_counts, edge_version);
        }
    }
}

/// Deduplicate `(offset, neighbor, eid, version)` entries by `Eid`, keeping the
/// entry with the lowest version for each. Multiple versions of the same edge
/// can coexist in L2+L1, across L1 runs, and across frozen overlay segments:
/// a property update re-records the edge at the update's version.
///
/// The version kept is the CSR entry's `created_version`, which pinned readers
/// test (`RowVisibility::admits`) to decide whether the edge exists for them.
/// An edge exists from its creation, so the lowest version is the one to keep.
/// Keeping the highest made an edge updated after a reader's pin invisible to
/// that reader as soon as a warm or a compaction merged the two versions: a
/// transaction that began before another transaction's `SET r.w` stopped
/// traversing `r` at all.
fn dedup_entries_by_eid(entries: &mut Vec<(u64, Vid, Eid, u64)>) {
    use std::collections::hash_map::Entry;

    // Warms and compactions run this over every entry of a CSR, so it hashes
    // each entry once, with a hasher suited to integer ids (eids are
    // allocated by this database, not supplied by a client), and skips the
    // removal pass when no eid repeats, the usual case.
    let mut best: rustc_hash::FxHashMap<Eid, usize> =
        rustc_hash::FxHashMap::with_capacity_and_hasher(entries.len(), Default::default());
    for (idx, &(_, _, eid, ver)) in entries.iter().enumerate() {
        match best.entry(eid) {
            Entry::Vacant(e) => {
                e.insert(idx);
            }
            Entry::Occupied(mut e) => {
                if ver < entries[*e.get()].3 {
                    e.insert(idx);
                }
            }
        }
    }
    if best.len() == entries.len() {
        return;
    }
    let mut keep = vec![false; entries.len()];
    for idx in best.into_values() {
        keep[idx] = true;
    }
    let mut keep = keep.into_iter();
    entries.retain(|_| keep.next().unwrap_or(false));
}

/// What storage publishes at the read cut a compaction runs after: every
/// overlay entry at or below `version`, except the versions in `excluded`
/// (bulk loads not yet published).
///
/// Lets [`AdjacencyManager::compact`] drop overlay entries of an
/// `(edge_type, direction)` with no Main CSR, which the next warm reads from
/// storage anyway.
#[derive(Clone, Debug, Default)]
pub struct PublishedThrough {
    /// The published manifest's version high-water mark.
    pub version: u64,
    /// Versions at or below `version` that readers still do not see.
    pub excluded: HashSet<u64>,
}

impl PublishedThrough {
    /// Storage publishes every overlay entry: compaction folds all of them
    /// into the Main CSRs that exist and drops the rest. For callers that know
    /// everything is flushed (and for tests of the merge itself).
    #[must_use]
    pub fn everything() -> Self {
        Self {
            version: u64::MAX,
            excluded: HashSet::new(),
        }
    }

    /// Storage publishes no overlay entry yet: compaction keeps every insert
    /// and tombstone in the overlay and only moves tombstones to the shadow.
    #[must_use]
    pub fn nothing() -> Self {
        Self {
            version: 0,
            excluded: HashSet::from([0]),
        }
    }

    /// Whether an overlay entry written at `version` is in storage at the cut.
    #[must_use]
    pub fn covers(&self, version: u64) -> bool {
        version <= self.version && !self.excluded.contains(&version)
    }
}

/// One overlay segment's inserts for a key: `vid -> [(neighbor, eid, version)]`.
type OverlayNeighbors = HashMap<Vid, Vec<(Vid, Eid, u64)>>;

/// Registration of one warm in [`AdjacencyManager`]'s in-flight set, removed
/// on drop (the warm may fail or be cancelled at any await).
struct WarmInFlight<'a> {
    map: &'a DashMap<CsrKey, usize>,
    key: CsrKey,
}

impl<'a> WarmInFlight<'a> {
    fn register(map: &'a DashMap<CsrKey, usize>, key: CsrKey) -> Self {
        *map.entry(key).or_insert(0) += 1;
        Self { map, key }
    }
}

impl Drop for WarmInFlight<'_> {
    fn drop(&mut self) {
        self.map.remove_if_mut(&self.key, |_, count| {
            *count -= 1;
            *count == 0
        });
    }
}

/// Unified adjacency manager for the dual-CSR architecture.
///
/// Orchestrates Main CSR (packed alive edges), L0-csr overlay
/// (in-memory mutations), and Shadow CSR (deleted edges for time-travel).
/// Data flush never invalidates or rebuilds the CSR.
pub struct AdjacencyManager {
    /// Main CSR per `(edge_type, direction)` — all alive edges — with its
    /// byte accounting and leases. Edge type is u32 with bit 31 = 0 for
    /// schema'd, 1 for schemaless. See [`crate::storage::adjacency_budget`].
    slots: Arc<SlotTable>,

    /// Whether every neighbor read must be covered by a [`CsrLease`]
    /// (checked in debug builds). On for every manager a `StorageManager`
    /// builds; off for [`Self::new`], whose unit tests read the overlay
    /// directly.
    strict_leases: bool,

    /// Warms reading storage right now, per key.
    ///
    /// A warm that started reading before a flush published may install a CSR
    /// without that flush's edges, so compaction leaves every overlay entry of
    /// a key with a warm in flight where it is: neither folded into a CSR the
    /// warm will replace nor dropped as published. A warm that registers after
    /// compaction looked here started after the flush published (compaction
    /// runs after the publish), so its read already holds what compaction
    /// takes out of the overlay.
    warms_in_flight: DashMap<CsrKey, usize>,

    /// Freshness stamp for each cached Main CSR: the summed Lance versions of
    /// the L2 adjacency and L1 delta tables it was built from.
    ///
    /// The CSR is complete-by-construction only for the handle that owns the
    /// writer, whose own commits land in `active_overlay` and so never need a
    /// re-read. A second, independent handle — a read-only reader alongside a
    /// writer — receives no `insert_edge` calls, so a presence-only cache gate
    /// pinned it to whatever the edge set was on first traversal, forever.
    /// Node reads never had this problem because every scan reopens the Lance
    /// dataset and picks up the newest manifest; the CSR is the one place that
    /// materialises a *derived* structure and so has to re-implement the
    /// invalidation it would otherwise inherit. Issue #168.
    csr_source_stamp: DashMap<(u32, Direction), u64>,

    /// Active L0-csr segment (current writes go here).
    active_overlay: Arc<RwLock<L0CsrSegment>>,

    /// Frozen segments awaiting compaction (oldest first).
    frozen_segments: RwLock<Vec<Arc<FrozenCsrSegment>>>,

    /// Shadow CSR for time-travel deleted edge tracking.
    shadow: ShadowCsr,
    /// Versions pinned by in-flight `pinned_at_version` readers; the floor for
    /// shadow GC. See [`PinnedVersions`].
    pinned_versions: Arc<PinnedVersions>,

    /// Coalescing locks for warm() operations — prevents cache stampede.
    /// Key: (edge_type_id, Direction), Value: Mutex guard for that warm operation.
    warm_guards: DashMap<(u32, Direction), Arc<tokio::sync::Mutex<()>>>,

    /// Serializes `compact()` so two compactions can't interleave their
    /// freeze→snapshot→clear sequences and lose a frozen segment. (review H12)
    compact_lock: parking_lot::Mutex<()>,
}

/// Both overlay layers, held still for one read. See
/// [`AdjacencyManager::overlay`].
struct Overlay<'a> {
    /// Edges written since the last freeze.
    active: RwLockReadGuard<'a, L0CsrSegment>,
    /// Frozen segments, oldest first.
    frozen: RwLockReadGuard<'a, Vec<Arc<FrozenCsrSegment>>>,
}

/// How a neighbor read covers the Main CSR it reads.
#[derive(Clone, Copy)]
enum Cover<'a> {
    /// The reader's own leases; a strict manager asserts (debug builds) that
    /// one is on the slot read.
    Leased(&'a dyn CsrLeaseHolder),
    /// Whatever is cached; no lease required (`*_best_effort` reads).
    BestEffort,
}

/// Puts a neighbor list in the order the read paths promise: ascending by
/// `(neighbor vid, eid)`, each edge once.
///
/// Layers repeat an edge legitimately — the overlay dual-writes an edge the
/// Main CSR may already hold, a self-loop read in both directions is listed
/// once per direction, and the shadow CSR resurrects edges a lower layer may
/// still list. An edge's endpoints never change, so every repeat of an eid
/// carries the same neighbor, and exact-duplicate removal after the sort is
/// the whole of the merge the old per-eid map performed.
fn into_canonical_order(neighbors: &mut Vec<(Vid, Eid)>) {
    if neighbors.len() > 1 {
        neighbors.sort_unstable();
        neighbors.dedup();
    }
    #[cfg(debug_assertions)]
    {
        let mut eids: Vec<Eid> = neighbors.iter().map(|&(_, eid)| eid).collect();
        eids.sort_unstable();
        let before = eids.len();
        eids.dedup();
        debug_assert_eq!(
            before,
            eids.len(),
            "one eid reached two different neighbors: {neighbors:?}"
        );
    }
}

/// Whether `table` is stored; a lookup that fails is an error, never `false`.
async fn table_stored(
    backend: &dyn crate::backend::traits::StorageBackend,
    table: &str,
) -> anyhow::Result<bool> {
    use anyhow::Context as _;
    backend
        .table_exists(table)
        .await
        .with_context(|| format!("adjacency warm: checking for `{table}` failed"))
}

impl AdjacencyManager {
    /// Creates a standalone adjacency manager with its own budget of
    /// `max_bytes`, whose reads need no lease.
    ///
    /// For tests of the manager itself. A `StorageManager` builds its managers
    /// with [`Self::with_budget`].
    pub fn new(max_bytes: usize) -> Self {
        Self::build(AdjacencyBudget::new(max_bytes), false)
    }

    /// Creates an adjacency manager drawing on a shared `budget`.
    ///
    /// Every read of a Main CSR must be covered by a [`CsrLease`] the reader
    /// took through a warm ([`Self::warm`], [`Self::warm_coalesced`]) or
    /// [`Self::lease`]; debug builds assert it.
    pub fn with_budget(budget: Arc<AdjacencyBudget>) -> Self {
        Self::build(budget, true)
    }

    fn build(budget: Arc<AdjacencyBudget>, strict_leases: bool) -> Self {
        Self {
            slots: SlotTable::new(budget),
            strict_leases,
            warms_in_flight: DashMap::new(),
            csr_source_stamp: DashMap::new(),
            active_overlay: Arc::new(RwLock::new(L0CsrSegment::new())),
            frozen_segments: RwLock::new(Vec::new()),
            shadow: ShadowCsr::new(),
            pinned_versions: Arc::new(PinnedVersions::default()),
            warm_guards: DashMap::new(),
            compact_lock: parking_lot::Mutex::new(()),
        }
    }

    /// Takes both overlay layers for one read. **Take it before reading a Main
    /// CSR, and hold it until the last layer is read.**
    ///
    /// Edges move from the active overlay into a frozen segment
    /// ([`Self::freeze_active`]) and from there into a Main CSR
    /// ([`Self::compact`], which installs the CSR before it drains the
    /// segments). A read that took the layers one after another could look at
    /// each just before or after an edge moved, and miss it in both. With this
    /// view held nothing moves; an edge drained before it was taken is in the
    /// CSR read after it.
    ///
    /// The active overlay is locked first, as [`Self::freeze_active`] and
    /// [`Self::compact`] do; the other order could deadlock with them.
    fn overlay(&self) -> Overlay<'_> {
        let active = self.active_overlay.read();
        let frozen = self.frozen_segments.read();
        Overlay { active, frozen }
    }

    /// The Main CSR a read of `key` merges, if one is installed.
    ///
    /// In a manager with strict leases, debug builds assert that the
    /// reader's own leases include one on `key`'s slot: a slot it does not
    /// lease may be evicted between its warm and this read (another query's
    /// lease ends when that query does), and a missing slot means it never
    /// warmed, so either way the read would return only the overlay's edges.
    /// Release builds do not evaluate the check.
    fn csr_for_read(&self, key: CsrKey, cover: Cover<'_>) -> Option<Arc<MainCsr>> {
        // One map lookup serves both the read and the lease check: this runs
        // once per neighbor read, so a second lookup (a SipHash of the key)
        // was a measurable share of a debug build's traversal cost.
        let slot = self.slots.map.get(&key);
        debug_assert!(
            match cover {
                Cover::BestEffort => true,
                Cover::Leased(reader) =>
                    !self.strict_leases || slot.as_ref().is_some_and(|s| reader.holds(s.slot_id())),
            },
            "adjacency read of (edge_type {}, {:?}) without a CSR lease of the reader's \
             own: warm the type through a lease-returning call, hold the lease while \
             reading, and pass it with the read",
            key.0,
            key.1
        );
        slot.map(|slot| Arc::clone(&slot.csr))
    }

    /// Returns neighbors for the current state (hot path, no version filtering).
    ///
    /// Reads Main CSR + frozen segments + active overlay, minus tombstones.
    /// Tombstones from any layer remove edges from all lower layers.
    ///
    /// The result is ordered by `(neighbor vid, eid)`, with each edge once.
    /// That order is a contract, not a by-product: a breadth-first search
    /// picks among equal-length paths by expansion order, so `shortestPath`
    /// returns the same path every time — and the same path whether an edge is
    /// flushed or still buffered — only because this order does not depend on
    /// hash seeds or on which layer holds an edge. It used to come out of a
    /// fresh `HashMap` per call, and 30 runs of one query returned 2 paths.
    ///
    /// The caller must hold a [`CsrLease`] on each `(edge_type, direction)`
    /// it reads (from a warm), and pass its leases as `reader`, or the result
    /// may lack the edges in storage; debug builds assert it.
    pub fn get_neighbors(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        reader: &dyn CsrLeaseHolder,
    ) -> Vec<(Vid, Eid)> {
        self.neighbors_impl(vid, edge_type, direction, Cover::Leased(reader))
    }

    /// [`Self::get_neighbors`] for a caller that tolerates an incomplete
    /// answer: whatever Main CSR happens to be cached plus the overlay, with
    /// no lease required. A key that is not cached (never warmed, or evicted)
    /// yields only its overlay edges. For probes whose "not found" means
    /// "inconclusive", never for answers.
    pub fn get_neighbors_best_effort(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
    ) -> Vec<(Vid, Eid)> {
        self.neighbors_impl(vid, edge_type, direction, Cover::BestEffort)
    }

    fn neighbors_impl(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        cover: Cover<'_>,
    ) -> Vec<(Vid, Eid)> {
        // Layers are appended in age order and tombstones applied in place, so
        // the vector goes through exactly the states the old per-eid map did,
        // minus the hashing; `into_canonical_order` then removes the repeats a
        // map would have merged.
        let mut result: Vec<(Vid, Eid)> = Vec::new();
        let Overlay { active, frozen } = self.overlay();

        for &dir in direction.expand() {
            // 1. Main CSR
            if let Some(csr) = self.csr_for_read((edge_type, dir), cover) {
                result.extend(
                    csr.get_entries(vid)
                        .iter()
                        .map(|entry| (entry.neighbor_vid, entry.eid)),
                );
            }

            // 2. Frozen segments (oldest first) — add inserts, then remove tombstones.
            // Skip whole segment when it has no inserts for this (edge_type, dir)
            // AND no tombstones at all — both is_empty checks are O(1) on plain HashMaps,
            // so this is a strict speedup that scales away with frozen-segment count
            // when most segments don't touch the queried edge type. See issue #55.
            for segment in frozen.iter() {
                // One lookup decides the skip and serves the read.
                let inserts = segment.inserts.get(&(edge_type, dir));
                let has_tombstones = !segment.tombstones.is_empty();
                if inserts.is_none() && !has_tombstones {
                    continue;
                }
                if let Some(neighbors) = inserts.and_then(|adj| adj.get(&vid)) {
                    result.extend(neighbors.iter().map(|&(neighbor, eid, _)| (neighbor, eid)));
                }
                // Apply tombstones against ALL prior results (Main CSR + older segments).
                // Skip the retain pass entirely when there are no tombstones — it would
                // be a no-op but still O(result_size) due to the closure call.
                if has_tombstones {
                    result.retain(|(_, eid)| !segment.tombstones.contains_key(eid));
                }
            }

            // 3. Active overlay — add inserts, then remove tombstones.
            // Same short-circuits as the frozen branch.
            let active_has_tombstones = !active.tombstones.is_empty();
            if let Some(adj) = active.inserts.get(&(edge_type, dir))
                && let Some(neighbors) = adj.get(&vid)
            {
                result.extend(neighbors.iter().map(|&(neighbor, eid, _)| (neighbor, eid)));
            }
            if active_has_tombstones {
                result.retain(|(_, eid)| !active.tombstones.contains_key(eid));
            }
        }

        into_canonical_order(&mut result);
        result
    }

    /// Returns neighbors visible at a specific snapshot version.
    ///
    /// [`Self::get_neighbors_visible`] with ceiling `version` and nothing
    /// excluded.
    pub fn get_neighbors_at_version(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        version: u64,
        reader: &dyn CsrLeaseHolder,
    ) -> Vec<(Vid, Eid)> {
        let visibility = crate::storage::bulk_gate::RowVisibility::at_most(Some(version));
        self.get_neighbors_visible(vid, edge_type, direction, &visibility, reader)
    }

    /// Returns the neighbors a reader with `visibility` sees.
    ///
    /// An edge is visible when `visibility` admits the version that created
    /// it and not the version that deleted it. Filters Main CSR entries by
    /// `created_version`, applies the frozen and active overlays with the
    /// same test, and resurrects Shadow CSR entries deleted after the
    /// reader's ceiling.
    ///
    /// `reader` is the caller's leases, as for [`Self::get_neighbors`].
    pub fn get_neighbors_visible(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        visibility: &crate::storage::bulk_gate::RowVisibility,
        reader: &dyn CsrLeaseHolder,
    ) -> Vec<(Vid, Eid)> {
        self.neighbors_visible_impl(vid, edge_type, direction, visibility, Cover::Leased(reader))
    }

    /// [`Self::get_neighbors_visible`] with the best-effort contract of
    /// [`Self::get_neighbors_best_effort`].
    pub fn get_neighbors_visible_best_effort(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        visibility: &crate::storage::bulk_gate::RowVisibility,
    ) -> Vec<(Vid, Eid)> {
        self.neighbors_visible_impl(vid, edge_type, direction, visibility, Cover::BestEffort)
    }

    fn neighbors_visible_impl(
        &self,
        vid: Vid,
        edge_type: u32,
        direction: Direction,
        visibility: &crate::storage::bulk_gate::RowVisibility,
        cover: Cover<'_>,
    ) -> Vec<(Vid, Eid)> {
        // Same accumulation and ordering contract as `get_neighbors`.
        let mut result: Vec<(Vid, Eid)> = Vec::new();
        let Overlay { active, frozen } = self.overlay();

        for &dir in direction.expand() {
            // 1. Main CSR — filter by created_version
            if let Some(csr) = self.csr_for_read((edge_type, dir), cover) {
                result.extend(
                    csr.get_entries(vid)
                        .iter()
                        .filter(|entry| visibility.admits(entry.created_version))
                        .map(|entry| (entry.neighbor_vid, entry.eid)),
                );
            }

            // 2. Frozen segments — filter inserts by version, apply tombstones.
            // Same skip-irrelevant-segment short-circuit as get_neighbors. See issue #55.
            for segment in frozen.iter() {
                // One lookup decides the skip and serves the read.
                let inserts = segment.inserts.get(&(edge_type, dir));
                let has_tombstones = !segment.tombstones.is_empty();
                if inserts.is_none() && !has_tombstones {
                    continue;
                }
                if let Some(neighbors) = inserts.and_then(|adj| adj.get(&vid)) {
                    result.extend(
                        neighbors
                            .iter()
                            .filter(|&&(_, _, ver)| visibility.admits(ver))
                            .map(|&(neighbor, eid, _)| (neighbor, eid)),
                    );
                }
                if has_tombstones {
                    result.retain(|(_, eid)| {
                        segment
                            .tombstones
                            .get(eid)
                            .is_none_or(|ts| !visibility.admits(ts.version))
                    });
                }
            }

            // 3. Active overlay — add version-filtered inserts, then apply tombstones
            let active_has_tombstones = !active.tombstones.is_empty();
            if let Some(adj) = active.inserts.get(&(edge_type, dir))
                && let Some(neighbors) = adj.get(&vid)
            {
                for &(neighbor, eid, ver) in neighbors {
                    let not_tombstoned = active
                        .tombstones
                        .get(&eid)
                        .is_none_or(|ts| !visibility.admits(ts.version));
                    if visibility.admits(ver) && not_tombstoned {
                        result.push((neighbor, eid));
                    }
                }
            }
            if active_has_tombstones {
                result.retain(|(_, eid)| {
                    active
                        .tombstones
                        .get(eid)
                        .is_none_or(|ts| !visibility.admits(ts.version))
                });
            }

            // 4. Shadow CSR — resurrect edges alive at version
            result.extend(
                self.shadow
                    .get_entries_visible(vid, edge_type, dir, visibility),
            );
        }

        into_canonical_order(&mut result);
        result
    }

    /// Adds to `out` every vertex that [`Self::get_neighbors`] (or, with
    /// `include_shadow`, [`Self::get_neighbors_at_version`]) can return a
    /// neighbor for, for `edge_type` along `direction`.
    ///
    /// A superset, not the exact set: a vertex whose every edge is tombstoned
    /// is still reported. That is what makes it safe to drive a scan with —
    /// a caller that keeps only these vertices as traversal sources loses no
    /// row the traversal could produce, because the traversal itself drops a
    /// source with no live neighbor. Reads the same layers the two neighbor
    /// reads do (Main CSR, frozen and active overlays, and the shadow CSR for
    /// versioned reads), so a layer cannot be read by one and missed here.
    ///
    /// `reader` is the caller's leases, as for [`Self::get_neighbors`].
    pub fn collect_source_vids(
        &self,
        edge_type: u32,
        direction: Direction,
        include_shadow: bool,
        out: &mut HashSet<Vid>,
        reader: &dyn CsrLeaseHolder,
    ) {
        let Overlay { active, frozen } = self.overlay();
        for &dir in direction.expand() {
            if let Some(csr) = self.csr_for_read((edge_type, dir), Cover::Leased(reader)) {
                out.extend(csr.vids_with_entries());
            }
            for segment in frozen.iter() {
                if let Some(adj) = segment.inserts.get(&(edge_type, dir)) {
                    out.extend(adj.keys().copied());
                }
            }
            if let Some(adj) = active.inserts.get(&(edge_type, dir)) {
                out.extend(adj.keys().copied());
            }
            if include_shadow {
                self.shadow.collect_vids(edge_type, dir, out);
            }
        }
    }

    /// Records an edge insertion into the L0-csr overlay (both directions).
    pub fn insert_edge(&self, src: Vid, dst: Vid, eid: Eid, edge_type: u32, version: u64) {
        let active = self.active_overlay.read();
        active.insert_edge(src, dst, eid, edge_type, version, Direction::Outgoing);
        active.insert_edge(dst, src, eid, edge_type, version, Direction::Incoming);
    }

    /// Records a tombstone for a deleted edge in the L0-csr overlay.
    pub fn add_tombstone(&self, eid: Eid, src: Vid, dst: Vid, edge_type: u32, version: u64) {
        let active = self.active_overlay.read();
        active.add_tombstone(eid, src, dst, edge_type, version);
    }

    /// Installs `csr` as the Main CSR for a specific edge type and direction,
    /// replacing any there, and returns a lease on it.
    ///
    /// The byte budget is charged the difference between the new CSR and the
    /// one it replaces. The returned lease keeps the slot from being evicted;
    /// drop it at once when nothing reads the CSR yet.
    pub fn set_main_csr(&self, edge_type: u32, direction: Direction, csr: MainCsr) -> CsrLease {
        self.slots.install((edge_type, direction), Arc::new(csr))
    }

    /// Checks whether a current Main CSR is cached for the given edge type and
    /// direction: installed, and not invalidated since.
    pub fn has_csr(&self, edge_type: u32, direction: Direction) -> bool {
        self.slots
            .map
            .get(&(edge_type, direction))
            .is_some_and(|slot| !slot.stale)
    }

    /// Takes a lease on the cached Main CSR for `edge_type` and `direction`,
    /// if a current one is installed.
    ///
    /// While the lease is held the CSR is not evicted. `None` means the caller
    /// must warm (see [`Self::warm_coalesced`]).
    pub fn lease(&self, edge_type: u32, direction: Direction) -> Option<CsrLease> {
        self.slots.lease((edge_type, direction))
    }

    /// Checks whether the cached Main CSR is still current.
    ///
    /// `true` when there is no CSR (nothing to be stale) or when its stamp
    /// still matches the source tables. See `csr_source_stamp` for why a
    /// presence-only check was not enough (issue #168).
    pub async fn csr_is_fresh(
        &self,
        storage: &StorageManager,
        edge_type: u32,
        direction: Direction,
    ) -> bool {
        let key = (edge_type, direction);
        if !self.has_csr(edge_type, direction) {
            return true;
        }
        let Some(stamped) = self.csr_source_stamp.get(&key).map(|v| *v) else {
            // Warmed before stamping existed, or the stamp could not be taken.
            // Treat as stale rather than trusting it: a needless re-warm costs
            // a scan, a missed one silently drops edges from every later read.
            return false;
        };
        match Self::source_version(storage, edge_type, direction).await {
            Some(current) => current == stamped,
            // The source version is unavailable (a transient manifest read
            // failure). Fail towards a re-warm for the same reason as above.
            None => false,
        }
    }

    /// Drops every cached Main CSR, so the next warm of any edge type re-reads
    /// from storage.
    ///
    /// For the case where something rewrote adjacency but cannot say what: a
    /// semantic compaction that fails part way has already changed an unknown
    /// subset of the tables and reports none of them, so re-warming only the
    /// tables it names would leave the rest stale (#233).
    ///
    /// A CSR a reader holds a lease on stays readable by that reader until the
    /// next warm replaces it; it no longer counts as cached.
    pub fn invalidate_all_csr(&self) {
        self.slots.invalidate_all();
        self.csr_source_stamp.clear();
    }

    /// Forgets every edge this manager holds: Main CSRs, the overlay and its
    /// frozen segments, and the shadow CSR.
    ///
    /// For a snapshot restore, which rewinds the tables underneath. Flushed
    /// edges stay in the overlay until a compaction folds them into a Main CSR,
    /// so dropping the Main CSRs alone would keep serving edges the restore
    /// removed. The caller must hold off writers and must have no reader
    /// pinned to a version, since the shadow CSR is what such a reader needs.
    pub fn reset(&self) {
        let _compact_guard = self.compact_lock.lock();
        *self.active_overlay.write() = L0CsrSegment::new();
        self.frozen_segments.write().clear();
        self.slots.clear();
        self.csr_source_stamp.clear();
        self.warm_guards.clear();
        self.shadow.clear();
    }

    /// Drops the cached Main CSR so the next warm re-reads from storage.
    ///
    /// When a reader holds a lease on it, the CSR stays readable by that
    /// reader until the next warm replaces it, but no longer counts as cached.
    pub fn invalidate_csr(&self, edge_type: u32, direction: Direction) {
        let key = (edge_type, direction);
        self.slots.invalidate(key);
        self.csr_source_stamp.remove(&key);
        self.warm_guards.remove(&key);
    }

    /// Sums the Lance versions of every table a warm for this
    /// `(edge_type, direction)` reads: the L2 adjacency dataset per
    /// participating label, plus the L1 delta dataset.
    ///
    /// Summed rather than maxed so that an advance in *any* contributing table
    /// changes the stamp — a max would miss a bump in one table masked by a
    /// higher version in another. Returns `None` if the edge type is unknown, a
    /// dataset handle cannot be opened, or a version read fails — callers treat
    /// that as "assume stale" and re-warm.
    async fn source_version(
        storage: &StorageManager,
        edge_type: u32,
        direction: Direction,
    ) -> Option<u64> {
        let schema = storage.schema_manager().schema();
        let edge_type_name = schema.edge_type_name_by_id_unified(edge_type)?;
        let labels: Vec<String> = {
            let meta = schema.resolve_edge_type(&edge_type_name);
            match (direction, meta) {
                (Direction::Outgoing, Some(m)) => m.src_labels.clone(),
                (Direction::Incoming, Some(m)) => m.dst_labels.clone(),
                (Direction::Both, Some(m)) => {
                    let mut l = m.src_labels.clone();
                    l.extend(m.dst_labels.iter().cloned());
                    l.sort();
                    l.dedup();
                    l
                }
                _ => Vec::new(),
            }
        };

        // A failed read makes the stamp unknown, so this returns `None` and the
        // caller re-warms. Contributing 0 instead — which is what an `if let Ok`
        // that swallows the error does — produces a stamp that compares *equal*
        // to a previous one taken when the same read also failed, so a stale
        // adjacency CSR is served as fresh and a traversal silently misses edges.
        //
        // `Ok(None)` is not a failure: a table with no version yet has nothing to
        // contribute, and the stamp moves as soon as it gains one.
        let backend = storage.backend();
        let mut total: u64 = 0;
        for &read_dir in direction.expand() {
            let dir_str = read_dir.as_str();
            for label in &labels {
                let ds = storage
                    .adjacency_dataset(&edge_type_name, label, dir_str)
                    .ok()?;
                if let Some(v) = backend.get_table_version(&ds.table_name()).await.ok()? {
                    total = total.wrapping_add(v);
                }
            }
            let ds = storage.delta_dataset(&edge_type_name, dir_str).ok()?;
            if let Some(v) = backend.get_table_version(&ds.table_name()).await.ok()? {
                total = total.wrapping_add(v);
            }
        }
        Some(total)
    }

    /// Checks whether this manager has been activated for the given edge type.
    ///
    /// Returns `true` if a Main CSR exists or the overlay has entries for
    /// this edge type and direction.
    pub fn is_active_for(&self, edge_type: u32, direction: Direction) -> bool {
        let active = self.active_overlay.read();
        direction.expand().iter().any(|&d| {
            self.slots.map.contains_key(&(edge_type, d)) || active.has_entries_for(edge_type, d)
        })
    }

    /// Returns the distinct edge type ids known to this manager.
    ///
    /// Spans the Main CSR plus the active and frozen overlay segments, so it
    /// covers both warmed (L1/L2-loaded) edge types and live overlay-resident
    /// types (e.g. recently committed edges that a flush moved out of L0 but kept
    /// in the dual-write overlay). Used when an endpoint resolver knows an edge
    /// id but not its type: this is the small set of types this query has touched,
    /// so it bounds an eid-orientation probe to a short candidate list rather than
    /// the whole schema.
    ///
    /// # Examples
    ///
    /// ```ignore
    /// for etype in adjacency_manager.known_edge_type_ids() {
    ///     // probe etype for the edge of interest
    /// }
    /// ```
    #[must_use]
    pub fn known_edge_type_ids(&self) -> Vec<u32> {
        let Overlay { active, frozen } = self.overlay();
        let mut ids: Vec<u32> = self.slots.map.iter().map(|entry| entry.key().0).collect();
        for entry in active.inserts.iter() {
            ids.push(entry.key().0);
        }
        for segment in frozen.iter() {
            ids.extend(segment.inserts.keys().map(|&(etype, _dir)| etype));
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Approximate number of edges of `edge_type` the adjacency holds.
    ///
    /// The Main CSR's outgoing entries plus the overlay segments' outgoing
    /// inserts, without subtracting tombstones or merging an edge both layers
    /// hold, so it may over-count recent churn. Meant for cost decisions — how
    /// a bounded read compares with reading the whole type — not for answers.
    #[must_use]
    pub fn approx_edge_count(&self, edge_type: u32) -> usize {
        let key = (edge_type, Direction::Outgoing);
        let Overlay { active, frozen } = self.overlay();
        let main = self
            .slots
            .map
            .get(&key)
            .map_or(0, |slot| slot.csr.num_edges());
        let frozen: usize = frozen
            .iter()
            .filter_map(|seg| seg.inserts.get(&key))
            .map(|adj| adj.values().map(Vec::len).sum::<usize>())
            .sum();
        let active = active
            .inserts
            .get(&key)
            .map_or(0, |adj| adj.values().map(Vec::len).sum());
        main + frozen + active
    }

    /// Returns the number of frozen segments awaiting compaction.
    pub fn frozen_segment_count(&self) -> usize {
        self.frozen_segments.read().len()
    }

    /// Returns whether compaction should be triggered based on segment count.
    pub fn should_compact(&self, threshold: usize) -> bool {
        self.frozen_segment_count() >= threshold
    }

    /// Freezes the active overlay into a new frozen segment, when it holds
    /// anything.
    ///
    /// Called after every successful flush, so that
    /// `compaction.frozen_segments_compact_threshold` counts flushes: frozen
    /// segments are created nowhere else in production, and without this the
    /// count never reached the threshold, so the overlay and the shadow CSR
    /// (whose GC runs after compaction) grew for the life of the process.
    ///
    /// Does not wait for a running compaction: the push happens under the
    /// active overlay's write lock, as compaction's own freeze does, so frozen
    /// segments stay in write order, which the read path's tombstone pass
    /// depends on.
    pub fn freeze_active(&self) {
        let mut active = self.active_overlay.write();
        if active.inserts.is_empty() && active.tombstones.is_empty() {
            return;
        }
        let frozen = Arc::new(std::mem::take(&mut *active).freeze());
        self.frozen_segments.write().push(frozen);
    }

    /// Compacts frozen overlay segments into the Main CSRs.
    ///
    /// Freezes the active overlay, records every overlay tombstone in the
    /// Shadow CSR, and folds the inserts `published` says storage holds into
    /// the Main CSR of each `(edge_type, direction)` that has one.
    ///
    /// Invariant: **a Main CSR never holds the only copy of an edge.** A CSR is
    /// rebuilt from storage whenever it is evicted, invalidated or re-warmed,
    /// so an unpublished edge folded into it would be lost then. Inserts that
    /// storage does not publish yet stay in a residual frozen segment.
    ///
    /// An `(edge_type, direction)` with overlay entries but no Main CSR (never
    /// warmed, or evicted) gets no CSR: one built from the overlay alone would
    /// hide every edge already in storage, because a reader warms only keys
    /// without one. Its published entries are dropped (the next warm reads them
    /// from storage) and the rest stay in the residual.
    ///
    /// CRITICAL: Frozen segments remain readable until the new CSRs and the
    /// residual are installed, so there is no window where edges are invisible.
    pub fn compact(&self, published: &PublishedThrough) {
        // Serialize compaction: two concurrent compacts would each freeze, take
        // their own snapshot, then clear — the second clear wiping segments the
        // first had not yet merged. (review H12)
        let _compact_guard = self.compact_lock.lock();

        // Step 1: Freeze active overlay and push to frozen list, under the
        // active write lock so segments stay in write order (see
        // `freeze_active`).
        {
            let mut active = self.active_overlay.write();
            let frozen = Arc::new(std::mem::take(&mut *active).freeze());
            self.frozen_segments.write().push(frozen);
        }

        // Step 2: CLONE frozen segments for building (DON'T drain yet)
        // This ensures they remain readable during CSR construction
        let segments = self.frozen_segments.read().clone();

        // Step 3: every tombstone in the snapshot. Each goes to the Shadow CSR
        // under both directions (pinned readers resolve deleted edges there,
        // and the rebuilt Main CSRs below no longer list them); the shadow
        // ignores an eid it already holds, so a tombstone carried over in the
        // residual and seen again by a later compaction is not duplicated.
        let mut tombstones: HashMap<Eid, OverlayTombstone> = HashMap::new();
        for segment in &segments {
            for (eid, ts) in &segment.tombstones {
                tombstones.insert(*eid, ts.clone());
            }
        }
        // Before the segments are drained: they and the CSRs still say when each
        // deleted edge was created, which a reader pinned in between needs.
        let created = self.creation_versions(&segments, &tombstones);
        for (eid, ts) in &tombstones {
            for direction in [Direction::Outgoing, Direction::Incoming] {
                // ShadowCsr is keyed by the queried vid for the direction,
                // exactly like the CSRs themselves: by src for Outgoing, by dst
                // for Incoming — otherwise a time-travel read looks up the
                // wrong vid and the deleted edge is not resurrected.
                let (key_vid, neighbor_vid) = if direction == Direction::Incoming {
                    (ts.dst_vid, ts.src_vid)
                } else {
                    (ts.src_vid, ts.dst_vid)
                };
                self.shadow.add_deleted_edge(
                    key_vid,
                    ShadowEdge {
                        neighbor_vid,
                        eid: *eid,
                        edge_type: ts.edge_type,
                        created_version: created.get(eid).copied(),
                        deleted_version: ts.version,
                    },
                    direction,
                );
            }
        }
        let tombstone_types: HashSet<u32> = tombstones.values().map(|ts| ts.edge_type).collect();
        let covered = |version: u64| published.covers(version);

        // Step 4: the keys the snapshot touches, split by whether a Main CSR
        // is installed. A CSR whose type only lost edges is rebuilt too.
        let mut touched: HashSet<CsrKey> = HashSet::new();
        for segment in &segments {
            touched.extend(segment.inserts.keys().copied());
        }
        // Keys with a warm reading storage keep every overlay entry; see
        // `warms_in_flight`.
        let mut keep_all: HashSet<CsrKey> = self
            .warms_in_flight
            .iter()
            .filter(|e| *e.value() > 0)
            .map(|e| *e.key())
            .collect();
        let warm: Vec<(CsrKey, Arc<MainCsr>)> = self
            .slots
            .map
            .iter()
            .filter(|e| touched.contains(e.key()) || tombstone_types.contains(&e.key().0))
            .filter(|e| !keep_all.contains(e.key()))
            .map(|e| (*e.key(), Arc::clone(&e.value().csr)))
            .collect();

        // Step 5: merge each warm key. Only inserts storage publishes go into
        // the Main CSR: a CSR is rebuilt from storage whenever it is evicted,
        // invalidated or re-warmed, so an edge whose only copy it held would
        // be lost then. Every other insert stays in the residual below.
        for (key, old_csr) in warm {
            let (edge_type, direction) = key;
            let mut entries: Vec<(u64, Vid, Eid, u64)> = Vec::new();
            for vid in old_csr.vids_with_entries() {
                for entry in old_csr.get_entries(vid) {
                    if !tombstones.contains_key(&entry.eid) {
                        entries.push((
                            vid.as_u64(),
                            entry.neighbor_vid,
                            entry.eid,
                            entry.created_version,
                        ));
                    }
                }
            }
            for segment in &segments {
                if let Some(adj) = segment.inserts.get(&(edge_type, direction)) {
                    for (vid, neighbors) in adj {
                        for &(neighbor, eid, version) in neighbors {
                            if !tombstones.contains_key(&eid) && covered(version) {
                                entries.push((vid.as_u64(), neighbor, eid, version));
                            }
                        }
                    }
                }
            }
            dedup_entries_by_eid(&mut entries);
            let new_csr = Arc::new(MainCsr::from_edge_entries(entries));

            // Install only over the CSR this merge started from. If a warm (or
            // an eviction) changed the slot meanwhile, the merge is not built
            // on what readers now see, so the key's overlay entries stay in the
            // residual instead, all of them.
            if !self.slots.replace_if(key, new_csr, &old_csr) {
                keep_all.insert(key);
            }
        }

        // Step 6: the residual segment. It keeps every insert storage does
        // not publish yet (and, for a key whose CSR changed under this
        // compaction, every insert), and every tombstone storage does not
        // publish yet. A published insert leaves the overlay: folded into its
        // key's Main CSR above, or, for a key without one, left to the next
        // warm, which reads it from storage.
        let mut residual_inserts: HashMap<CsrKey, OverlayNeighbors> = HashMap::new();
        for segment in &segments {
            for (key, adj) in &segment.inserts {
                let keep_everything = keep_all.contains(key);
                for (vid, neighbors) in adj {
                    for &(neighbor, eid, version) in neighbors {
                        if tombstones.contains_key(&eid) {
                            // Deleted: kept for pinned readers by the shadow.
                            continue;
                        }
                        if !keep_everything && covered(version) {
                            continue;
                        }
                        residual_inserts
                            .entry(*key)
                            .or_default()
                            .entry(*vid)
                            .or_default()
                            .push((neighbor, eid, version));
                    }
                }
            }
        }
        // A type whose inserts were all kept keeps its tombstones too: the warm
        // that made it so may have read storage before the deletes in it, and
        // its CSR would list the deleted edges with nothing left to hide them.
        let keep_types: HashSet<u32> = keep_all.iter().map(|&(edge_type, _)| edge_type).collect();
        let residual_tombstones: HashMap<Eid, OverlayTombstone> = tombstones
            .into_iter()
            .filter(|(_, ts)| !covered(ts.version) || keep_types.contains(&ts.edge_type))
            .collect();
        let residual =
            (!residual_inserts.is_empty() || !residual_tombstones.is_empty()).then(|| {
                Arc::new(FrozenCsrSegment {
                    inserts: residual_inserts,
                    tombstones: residual_tombstones,
                })
            });

        // Step 7: drain EXACTLY the segments we snapshotted in Step 2 — not a
        // blanket clear(). A concurrent `freeze()` may have pushed a new frozen
        // segment after the snapshot; that segment was NOT merged into the new
        // CSR, so clearing it would silently lose its topology. Retain anything
        // not in the snapshot (compared by Arc identity). (review H12) The
        // residual goes in under the same lock, oldest first, so no reader sees
        // the drain without it.
        let snapshot_ptrs: HashSet<*const FrozenCsrSegment> =
            segments.iter().map(Arc::as_ptr).collect();
        let mut frozen = self.frozen_segments.write();
        frozen.retain(|s| !snapshot_ptrs.contains(&Arc::as_ptr(s)));
        if let Some(residual) = residual {
            frozen.insert(0, residual);
        }
    }

    /// The lowest version at which `segments` and the Main CSRs list each edge
    /// in `tombstones`; an edge none of them lists is absent.
    ///
    /// Reads each deleted edge's endpoint once however many of its edges were
    /// deleted, so deleting a hub's edges stays linear in its degree.
    fn creation_versions(
        &self,
        segments: &[Arc<FrozenCsrSegment>],
        tombstones: &HashMap<Eid, OverlayTombstone>,
    ) -> HashMap<Eid, u64> {
        let mut created: HashMap<Eid, u64> = HashMap::new();
        let mut note = |eid: Eid, version: u64| {
            if tombstones.contains_key(&eid) {
                created
                    .entry(eid)
                    .and_modify(|known| *known = version.min(*known))
                    .or_insert(version);
            }
        };
        let mut ends: HashMap<CsrKey, HashSet<Vid>> = HashMap::new();
        for ts in tombstones.values() {
            for (direction, vid) in [
                (Direction::Outgoing, ts.src_vid),
                (Direction::Incoming, ts.dst_vid),
            ] {
                ends.entry((ts.edge_type, direction))
                    .or_default()
                    .insert(vid);
            }
        }
        for (key, vids) in &ends {
            let csr = self.slots.map.get(key).map(|slot| Arc::clone(&slot.csr));
            for &vid in vids {
                if let Some(csr) = &csr {
                    for entry in csr.get_entries(vid) {
                        note(entry.eid, entry.created_version);
                    }
                }
                for segment in segments {
                    if let Some(neighbors) = segment.inserts.get(key).and_then(|adj| adj.get(&vid))
                    {
                        for &(_, eid, version) in neighbors {
                            note(eid, version);
                        }
                    }
                }
            }
        }
        created
    }

    /// Warms the Main CSR from storage (L2 adjacency + L1 delta) for a specific edge type and direction.
    ///
    /// Reads L2 adjacency datasets and L1 delta entries from Lance,
    /// builds a [`MainCsr`] with version metadata, and populates the
    /// [`ShadowCsr`] with L1 tombstones. Called once at startup or
    /// lazily on first access per edge type.
    ///
    /// Reads under the storage manager's bulk visibility gate, and installs
    /// the result only if the gate did not change while it was read: a CSR
    /// read while a bulk load was hidden must not outlive the load's release,
    /// and one read while it was half published must not be installed after
    /// it was hidden. On a change the read is repeated under the new state.
    ///
    /// While it reads, the key is registered in flight, so a concurrent
    /// compaction leaves its overlay entries in place (see `warms_in_flight`).
    ///
    /// Returns a lease on the installed CSR, taken before anything could
    /// evict it; hold it while reading.
    pub async fn warm(
        &self,
        storage: &StorageManager,
        edge_type_id: u32,
        direction: Direction,
        version: Option<u64>,
    ) -> anyhow::Result<CsrLease> {
        loop {
            let (epoch, hidden) = storage.bulk_gate().snapshot();
            let visibility = crate::storage::bulk_gate::RowVisibility::new(
                version,
                storage.with_excluded_versions(hidden),
            );
            if let Some(lease) = self
                .warm_once(storage, edge_type_id, direction, &visibility, epoch)
                .await?
            {
                return Ok(lease);
            }
        }
    }

    /// One read of the CSR under `visibility`; returns a lease on it when it
    /// was installed (the gate was still at `epoch`).
    async fn warm_once(
        &self,
        storage: &StorageManager,
        edge_type_id: u32,
        direction: Direction,
        visibility: &crate::storage::bulk_gate::RowVisibility,
        epoch: u64,
    ) -> anyhow::Result<Option<CsrLease>> {
        let _in_flight = WarmInFlight::register(&self.warms_in_flight, (edge_type_id, direction));
        // Stamp *before* reading. A write landing mid-warm then leaves the CSR
        // looking stale and it is re-read on the next query; stamping after the
        // read would record the post-write version against a pre-write CSR and
        // the new edges would be missed for good. Issue #168.
        let source_stamp = Self::source_version(storage, edge_type_id, direction).await;

        let schema = storage.schema_manager().schema();

        // Use unified lookup to support both schema'd and schemaless edge types
        let edge_type_name = schema
            .edge_type_name_by_id_unified(edge_type_id)
            .ok_or_else(|| anyhow::anyhow!("Edge type {} not found", edge_type_id))?;

        // Determine which labels to load adjacency for based on edge type metadata
        let labels_to_load: Vec<String> = {
            let edge_meta = schema.resolve_edge_type(&edge_type_name);
            match (direction, edge_meta) {
                (Direction::Outgoing, Some(meta)) => meta.src_labels.clone(),
                (Direction::Incoming, Some(meta)) => meta.dst_labels.clone(),
                (Direction::Both, Some(meta)) => {
                    let mut labels = meta.src_labels.clone();
                    labels.extend(meta.dst_labels.iter().cloned());
                    labels.sort();
                    labels.dedup();
                    labels
                }
                _ => Vec::new(),
            }
        };

        use arrow_array::{ListArray, UInt8Array, UInt64Array};

        let mut entries: Vec<(u64, Vid, Eid, u64)> = Vec::new();
        // Each deletion with the vertex it is listed under, held back until
        // every insert is read: the shadow records when the edge was created.
        let mut deleted: Vec<(Vid, Direction, ShadowEdge)> = Vec::new();

        for &read_dir in direction.expand() {
            let dir_str = read_dir.as_str();
            for label_name in &labels_to_load {
                // 1. Read L2 (Adjacency Dataset)
                let adj_ds = storage.adjacency_dataset(&edge_type_name, label_name, dir_str)?;
                let backend = storage.backend();
                let adj_table_name = adj_ds.table_name();

                // Fail closed, as for the scans below: a failed lookup
                // read as "no table" cached a CSR without its edges and
                // stamped it current.
                if table_stored(backend, &adj_table_name).await? {
                    // Unfiltered: L2 rows carry no `_version`, and a
                    // version filter on them is a schema error. Semantic
                    // compaction folds no delta above the oldest pinned
                    // version (`StorageManager::begin_compaction_merge`) and
                    // never runs while a bulk load is hidden, so every
                    // edge in L2 is visible to every reader of it.
                    let request = crate::backend::types::ScanRequest::all(&adj_table_name);

                    // Fail closed: a transient scan error must abort the warm,
                    // not `unwrap_or_default()` into an empty L2 read that then
                    // gets cached as the adjacency CSR — that silently drops
                    // every base edge for this type until restart (review #3b).
                    let batches: Vec<arrow_array::RecordBatch> = backend.scan(request).await?;

                    for batch in batches {
                        let src_col = batch
                            .column_by_name("src_vid")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap();
                        let neighbors_list = batch
                            .column_by_name("neighbors")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<ListArray>()
                            .unwrap();
                        let eids_list = batch
                            .column_by_name("edge_ids")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<ListArray>()
                            .unwrap();

                        for i in 0..batch.num_rows() {
                            let src_offset = src_col.value(i);
                            let neighbors_array_ref = neighbors_list.value(i);
                            let neighbors = neighbors_array_ref
                                .as_any()
                                .downcast_ref::<UInt64Array>()
                                .unwrap();
                            let eids_array_ref = eids_list.value(i);
                            let eids = eids_array_ref
                                .as_any()
                                .downcast_ref::<UInt64Array>()
                                .unwrap();

                            for j in 0..neighbors.len() {
                                // L2 adjacency rows don't carry per-edge _version.
                                // Version 0 means "from base storage": visible at
                                // every version, which holds because compaction
                                // folds nothing above the oldest pin (see the scan
                                // above).
                                entries.push((
                                    src_offset,
                                    Vid::from(neighbors.value(j)),
                                    Eid::from(eids.value(j)),
                                    0,
                                ));
                            }
                        }
                    }
                }
            }

            // 2. Read L1 (Delta)
            let delta_ds = storage.delta_dataset(&edge_type_name, dir_str)?;
            let backend = storage.backend();
            let delta_table_name = delta_ds.table_name();

            if table_stored(backend, &delta_table_name).await? {
                let mut request = crate::backend::types::ScanRequest::all(&delta_table_name);
                if let Some(filter) = visibility.filter() {
                    request = request.with_filter(filter);
                }

                // Fail closed: propagate a delta scan error rather than silently
                // skipping it, which would drop unflushed edges from the cached
                // adjacency CSR until restart (review #3b).
                let batches = backend.scan(request).await?;
                {
                    for batch in batches {
                        let src_col = batch
                            .column_by_name("src_vid")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap();
                        let dst_col = batch
                            .column_by_name("dst_vid")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap();
                        let eid_col = batch
                            .column_by_name("eid")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .unwrap();
                        let op_col = batch
                            .column_by_name("op")
                            .unwrap()
                            .as_any()
                            .downcast_ref::<UInt8Array>()
                            .unwrap();

                        // Optionally read _version column
                        let version_col = batch
                            .column_by_name("_version")
                            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>().cloned());

                        for i in 0..batch.num_rows() {
                            let src_vid = Vid::from(src_col.value(i));
                            let dst_vid = Vid::from(dst_col.value(i));
                            let eid = Eid::from(eid_col.value(i));
                            let op = op_col.value(i); // 0=Insert, 1=Delete
                            let row_version = version_col.as_ref().map_or(0, |vc| vc.value(i));

                            // For incoming edges, the CSR key is dst (the vertex
                            // receiving the edge) and the neighbor is src.
                            let is_incoming = read_dir == Direction::Incoming;
                            let (key_vid, neighbor_vid) = if is_incoming {
                                (dst_vid, src_vid)
                            } else {
                                (src_vid, dst_vid)
                            };

                            if op == 0 {
                                entries.push((key_vid.as_u64(), neighbor_vid, eid, row_version));
                            } else {
                                deleted.push((
                                    key_vid,
                                    read_dir,
                                    ShadowEdge {
                                        neighbor_vid,
                                        eid,
                                        edge_type: edge_type_id,
                                        created_version: None,
                                        deleted_version: row_version,
                                    },
                                ));
                            }
                        }
                    }
                }
            }
        }

        // Filter out deleted edges
        if !deleted.is_empty() {
            // The lowest version storage lists each deleted edge at; an edge
            // that reached storage only as a deletion has none.
            let mut created: HashMap<Eid, Option<u64>> = deleted
                .iter()
                .map(|(_, _, edge)| (edge.eid, None))
                .collect();
            entries.retain(|&(_, _, eid, version)| match created.get_mut(&eid) {
                Some(lowest) => {
                    *lowest = Some(lowest.map_or(version, |known| known.min(version)));
                    false
                }
                None => true,
            });
            for (vid, dir, edge) in deleted {
                let created_version = created[&edge.eid];
                self.shadow.add_deleted_edge(
                    vid,
                    ShadowEdge {
                        created_version,
                        ..edge
                    },
                    dir,
                );
            }
        }

        dedup_entries_by_eid(&mut entries);

        // Build MainCsr
        let csr = Arc::new(MainCsr::from_edge_entries(entries));
        let installed = storage.bulk_gate().install_if_current(epoch, || {
            let lease = self.slots.install((edge_type_id, direction), csr);
            self.slots.budget().record_warm();
            match source_stamp {
                Some(v) => {
                    self.csr_source_stamp.insert((edge_type_id, direction), v);
                }
                // No stamp means no freshness claim: leave the entry absent so
                // `csr_is_fresh` reports stale and the next query re-warms.
                None => {
                    self.csr_source_stamp.remove(&(edge_type_id, direction));
                }
            }
            lease
        });

        Ok(installed)
    }

    /// Coalesced warm() operation to prevent cache stampede (Issue #13).
    ///
    /// Uses double-checked locking: fast-path checks if CSR already loaded,
    /// then acquires per-(edge_type, direction) lock to ensure only one concurrent
    /// warm() per adjacency key. Other readers wait for the first warm() to complete.
    ///
    /// Returns a lease on the CSR, cached or freshly built; hold it while
    /// reading.
    pub async fn warm_coalesced(
        &self,
        storage: &StorageManager,
        edge_type_id: u32,
        direction: Direction,
        version: Option<u64>,
    ) -> anyhow::Result<CsrLease> {
        // Fast path: already loaded
        if let Some(lease) = self.lease(edge_type_id, direction) {
            return Ok(lease);
        }

        // Coalesce: only one concurrent warm per (type, dir)
        let guard = self
            .warm_guards
            .entry((edge_type_id, direction))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .value()
            .clone();
        let _lock = guard.lock().await;

        // Double-check after acquiring lock
        if let Some(lease) = self.lease(edge_type_id, direction) {
            return Ok(lease);
        }

        self.warm(storage, edge_type_id, direction, version).await
    }

    /// Bytes this manager holds: its cached Main CSRs plus the shadow CSR's
    /// estimate.
    ///
    /// Only the Main CSRs are charged to the cache budget; the shadow is
    /// reported here and in [`Self::shadow_bytes`] so its retention stays
    /// visible.
    pub fn memory_usage(&self) -> usize {
        self.slots.bytes() + self.shadow.approx_bytes()
    }

    /// Bytes of this manager's cached Main CSRs.
    pub fn csr_bytes(&self) -> usize {
        self.slots.bytes()
    }

    /// Estimated bytes of the shadow CSR (deleted edges kept for pinned
    /// readers). Not charged to the cache budget.
    pub fn shadow_bytes(&self) -> usize {
        self.shadow.approx_bytes()
    }

    /// Estimated bytes of the active and frozen overlay segments: edges no
    /// compaction has folded into a Main CSR yet. Not charged to the cache
    /// budget, since they are the only in-memory copy of those edges.
    pub fn overlay_bytes(&self) -> usize {
        const ENTRY: usize = std::mem::size_of::<(Vid, Eid, u64)>();
        const TOMBSTONE: usize =
            std::mem::size_of::<OverlayTombstone>() + std::mem::size_of::<Eid>();
        let mut total = 0;
        {
            let active = self.active_overlay.read();
            for bucket in active.inserts.iter() {
                total += bucket.value().values().map(Vec::len).sum::<usize>() * ENTRY;
                total += bucket.value().len() * std::mem::size_of::<Vid>();
            }
            total += active.tombstones.len() * TOMBSTONE;
        }
        for segment in self.frozen_segments.read().iter() {
            for adj in segment.inserts.values() {
                total += adj.values().map(Vec::len).sum::<usize>() * ENTRY;
                total += adj.len() * std::mem::size_of::<Vid>();
            }
            total += segment.tombstones.len() * TOMBSTONE;
        }
        total
    }

    /// The budget this manager's cached Main CSRs draw on.
    pub fn budget(&self) -> Arc<AdjacencyBudget> {
        Arc::clone(self.slots.budget())
    }

    /// The pinned-version registry backing shadow GC.
    pub fn pinned_versions(&self) -> &Arc<PinnedVersions> {
        &self.pinned_versions
    }

    /// Reclaim shadow entries no in-flight reader can reach.
    ///
    /// The floor is the minimum pinned version, or `current_version` when
    /// nothing is pinned — a reader starting now pins at the current version,
    /// so entries deleted at or below it are unreachable. `current_version` is
    /// passed in because the manager does not track it; the writer does.
    ///
    /// Called after compaction. Safe to call at any time: it only ever removes
    /// entries whose `deleted_version` is at or below the floor, which is
    /// exactly the set `get_entries_at_version` can no longer return.
    pub fn gc_shadow(&self, current_version: u64) {
        let floor = self
            .pinned_versions
            .min_pinned()
            .map_or(current_version, |pinned| pinned.min(current_version));
        self.shadow.gc(floor);
    }

    /// Shadow-CSR entries currently retained.
    ///
    /// Exposed for retention tests and diagnostics; see
    /// [`ShadowCsr::add_deleted_edge`] for why this can grow.
    pub fn shadow_entry_count(&self) -> usize {
        self.shadow.entry_count()
    }

    /// Returns the cache budget in bytes (shared with every manager drawing
    /// on the same [`AdjacencyBudget`]).
    pub fn max_bytes(&self) -> usize {
        self.slots.budget().max_bytes()
    }

    /// The installed Main CSR for `key`, for tests.
    #[cfg(test)]
    fn main_csr_for_test(&self, key: (u32, Direction)) -> Option<Arc<MainCsr>> {
        self.slots.map.get(&key).map(|slot| Arc::clone(&slot.csr))
    }

    /// Provides access to the shadow CSR for time-travel queries.
    pub fn shadow(&self) -> &ShadowCsr {
        &self.shadow
    }
}

impl std::fmt::Debug for AdjacencyManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdjacencyManager")
            .field("main_csr_count", &self.slots.map.len())
            .field("frozen_segments", &self.frozen_segments.read().len())
            .field("csr_bytes", &self.slots.bytes())
            .field("budget", self.slots.budget())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::adjacency_budget::{CsrLeaseSet, NoCsrLease};

    /// Each eid keeps its lowest version; among equal versions the first seen
    /// wins; the survivors keep their input order.
    #[test]
    fn dedup_keeps_lowest_version_first_seen_in_input_order() {
        let e = |offset: u64, neighbor: u64, eid: u64, ver: u64| {
            (offset, Vid::new(neighbor), Eid::new(eid), ver)
        };
        let mut entries = vec![
            e(3, 30, 7, 5),
            e(1, 10, 9, 2),
            e(3, 31, 7, 4),
            e(2, 20, 8, 6),
            e(1, 11, 9, 2),
            e(3, 32, 7, 9),
        ];
        dedup_entries_by_eid(&mut entries);
        assert_eq!(
            entries,
            vec![e(1, 10, 9, 2), e(3, 31, 7, 4), e(2, 20, 8, 6)]
        );

        // No eid repeats: every entry stays, in order.
        let unique = vec![e(2, 20, 4, 1), e(0, 10, 1, 3), e(1, 11, 2, 2)];
        let mut copy = unique.clone();
        dedup_entries_by_eid(&mut copy);
        assert_eq!(copy, unique);
    }

    #[test]
    fn test_insert_and_get_neighbors() {
        let am = AdjacencyManager::new(1024 * 1024);
        let src = Vid::new(1);
        let dst = Vid::new(2);
        let eid = Eid::new(100);

        am.insert_edge(src, dst, eid, 1, 1);

        let neighbors = am.get_neighbors(src, 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(neighbors.len(), 1);
        assert_eq!(neighbors[0], (dst, eid));

        // Incoming direction
        let incoming = am.get_neighbors(dst, 1, Direction::Incoming, &NoCsrLease);
        assert_eq!(incoming.len(), 1);
        assert_eq!(incoming[0], (src, eid));
    }

    #[test]
    fn test_main_csr_lookup() {
        let am = AdjacencyManager::new(1024 * 1024);

        let csr = MainCsr::from_edge_entries(vec![
            (0, Vid::new(10), Eid::new(100), 1),
            (1, Vid::new(20), Eid::new(101), 2),
        ]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0], (Vid::new(10), Eid::new(100)));
    }

    #[test]
    fn test_overlay_on_top_of_main_csr() {
        let am = AdjacencyManager::new(1024 * 1024);

        // Main CSR has one edge
        let csr = MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(100), 1)]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        // Overlay adds another
        am.insert_edge(Vid::new(0), Vid::new(20), Eid::new(101), 1, 2);

        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 2);

        let eids: HashSet<Eid> = n.iter().map(|(_, e)| *e).collect();
        assert!(eids.contains(&Eid::new(100)));
        assert!(eids.contains(&Eid::new(101)));
    }

    #[test]
    fn test_tombstone_removes_edge() {
        let am = AdjacencyManager::new(1024 * 1024);

        am.insert_edge(Vid::new(0), Vid::new(10), Eid::new(100), 1, 1);
        am.add_tombstone(Eid::new(100), Vid::new(0), Vid::new(10), 1, 2);

        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert!(n.is_empty());
    }

    #[test]
    fn test_version_filtered_query() {
        let am = AdjacencyManager::new(1024 * 1024);

        // Main CSR with two edges at different versions
        let csr = MainCsr::from_edge_entries(vec![
            (0, Vid::new(10), Eid::new(100), 1),
            (0, Vid::new(20), Eid::new(101), 5),
        ]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        // At version 3: only first edge visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 3, &NoCsrLease);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0], (Vid::new(10), Eid::new(100)));

        // At version 5: both visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 5, &NoCsrLease);
        assert_eq!(n.len(), 2);
    }

    #[test]
    fn test_shadow_csr_resurrects_deleted_edges() {
        let am = AdjacencyManager::new(1024 * 1024);

        // Add a deleted edge to shadow: created at v1, deleted at v5
        am.shadow().add_deleted_edge(
            Vid::new(0),
            ShadowEdge {
                neighbor_vid: Vid::new(10),
                eid: Eid::new(100),
                edge_type: 1,
                created_version: Some(1),
                deleted_version: 5,
            },
            Direction::Outgoing,
        );

        // At version 3: shadow edge should be visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 3, &NoCsrLease);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0], (Vid::new(10), Eid::new(100)));

        // At version 5: deleted, not visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 5, &NoCsrLease);
        assert!(n.is_empty());
    }

    /// An edge created at 5 and deleted at 8 does not exist at 3, also once
    /// compaction moved it to the shadow.
    #[test]
    fn a_deleted_edge_is_absent_before_its_creation() {
        let am = AdjacencyManager::new(1 << 20);
        let (src, dst, eid) = (Vid::new(1), Vid::new(2), Eid::new(100));
        am.insert_edge(src, dst, eid, 1, 5);
        am.add_tombstone(eid, src, dst, 1, 8);
        let at = |v: u64| am.get_neighbors_at_version(src, 1, Direction::Outgoing, v, &NoCsrLease);
        let views = || [3, 5, 7, 8].map(|v| at(v).len());
        assert_eq!(views(), [0, 1, 1, 0], "before compaction, at 3, 5, 7, 8");
        am.compact(&PublishedThrough::everything());
        assert_eq!(views(), [0, 1, 1, 0], "after compaction, at 3, 5, 7, 8");
    }

    /// A compaction beside a warm of the type keeps the type's deletions: the
    /// warm may have read storage before them.
    #[test]
    fn a_deletion_outlives_a_warm_in_flight() {
        let am = AdjacencyManager::new(1 << 20);
        let (src, dst, eid) = (Vid::new(1), Vid::new(2), Eid::new(100));
        am.add_tombstone(eid, src, dst, 1, 8);
        {
            let _reading = WarmInFlight::register(&am.warms_in_flight, (1, Direction::Outgoing));
            am.compact(&PublishedThrough::everything());
            // What the warm read before the delete was published.
            let csr = MainCsr::from_edge_entries(vec![(src.as_u64(), dst, eid, 5)]);
            let _lease = am.set_main_csr(1, Direction::Outgoing, csr);
        }
        let read = || am.get_neighbors(src, 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(read(), [], "with the warm's CSR installed");
        am.compact(&PublishedThrough::everything());
        assert_eq!(read(), [], "after the next compaction");
    }

    /// H12: concurrent compaction must never drop an edge. `compact()` is the
    /// only writer of `frozen_segments`, now serialized under `compact_lock`,
    /// and Step 5 drains exactly the snapshotted segments rather than clearing
    /// all — so a segment frozen by an interleaving compact survives. Asserts
    /// edge conservation under many concurrent compacts racing inserts.
    #[test]
    fn test_concurrent_compaction_conserves_edges() {
        let am = std::sync::Arc::new(AdjacencyManager::new(64 * 1024 * 1024));
        let n: u64 = 150;

        let inserter = {
            let am = am.clone();
            std::thread::spawn(move || {
                for i in 1..=n {
                    am.insert_edge(Vid::new(0), Vid::new(i), Eid::new(i), 1, i);
                    if i % 8 == 0 {
                        am.compact(&PublishedThrough::nothing());
                    }
                }
            })
        };
        let compactor = {
            let am = am.clone();
            std::thread::spawn(move || {
                for _ in 0..40 {
                    am.compact(&PublishedThrough::nothing());
                    std::thread::yield_now();
                }
            })
        };
        inserter.join().unwrap();
        compactor.join().unwrap();
        am.compact(&PublishedThrough::nothing());

        let neighbors = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        let got: HashSet<u64> = neighbors.iter().map(|(v, _)| v.as_u64()).collect();
        for i in 1..=n {
            assert!(
                got.contains(&i),
                "edge to {i} was lost under concurrent compaction"
            );
        }
        assert_eq!(got.len(), n as usize, "no spurious or duplicate neighbors");
    }

    /// An edge is in every read that starts after its insert returned, while
    /// flushes freeze the overlay and compactions fold it into the Main CSR.
    #[test]
    fn a_read_during_freeze_and_compaction_misses_no_edge() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        const EDGES: u64 = 4_000;
        const HUB: u64 = 0;
        let am = AdjacencyManager::new(usize::MAX);
        let _ = am.set_main_csr(
            1,
            Direction::Outgoing,
            MainCsr::from_edge_entries(Vec::new()),
        );
        let _ = am.set_main_csr(
            1,
            Direction::Incoming,
            MainCsr::from_edge_entries(Vec::new()),
        );
        // Edges `1..=inserted` run from `HUB` to a vertex of their own.
        let inserted = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let missed: [AtomicU64; 3] = std::array::from_fn(|_| AtomicU64::new(0));

        std::thread::scope(|threads| {
            threads.spawn(|| {
                for n in 1..=EDGES {
                    am.insert_edge(Vid::new(HUB), Vid::new(n), Eid::new(n), 1, n);
                    inserted.store(n, Ordering::Release);
                    if n % 8 == 0 {
                        am.freeze_active();
                    }
                    if n % 64 == 0 {
                        am.compact(&PublishedThrough::everything());
                    }
                }
                done.store(true, Ordering::Release);
            });
            for _ in 0..4 {
                threads.spawn(|| {
                    let everything =
                        crate::storage::bulk_gate::RowVisibility::at_most(Some(u64::MAX));
                    while !done.load(Ordering::Acquire) {
                        let least = inserted.load(Ordering::Acquire) as usize;
                        let hub = Vid::new(HUB);
                        let current = am
                            .get_neighbors(hub, 1, Direction::Outgoing, &NoCsrLease)
                            .len();
                        let least_visible = inserted.load(Ordering::Acquire) as usize;
                        let visible = am
                            .get_neighbors_visible(
                                hub,
                                1,
                                Direction::Outgoing,
                                &everything,
                                &NoCsrLease,
                            )
                            .len();
                        let least_sources = inserted.load(Ordering::Acquire) as usize;
                        let mut sources = HashSet::new();
                        am.collect_source_vids(
                            1,
                            Direction::Incoming,
                            false,
                            &mut sources,
                            &NoCsrLease,
                        );
                        for (count, seen, least) in [
                            (&missed[0], current, least),
                            (&missed[1], visible, least_visible),
                            (&missed[2], sources.len(), least_sources),
                        ] {
                            count.fetch_add(u64::from(seen < least), Ordering::Relaxed);
                        }
                    }
                });
            }
        });

        let missed = missed.map(AtomicU64::into_inner);
        assert_eq!(
            missed, [0; 3],
            "reads that missed an edge (get_neighbors, get_neighbors_visible, collect_source_vids)"
        );
    }

    #[test]
    fn test_compact_merges_into_main_csr() {
        let am = AdjacencyManager::new(1024 * 1024);
        // A warmed key: compaction folds overlay edges into its Main CSR.
        // (A key with no Main CSR keeps them in the overlay instead; see
        // `compact_cold_key_keeps_edges_in_overlay`.)
        let _ = am.set_main_csr(
            1,
            Direction::Outgoing,
            MainCsr::from_edge_entries(Vec::new()),
        );

        // Insert edges into overlay
        am.insert_edge(Vid::new(0), Vid::new(10), Eid::new(100), 1, 1);
        am.insert_edge(Vid::new(0), Vid::new(20), Eid::new(101), 1, 2);

        // Compact: overlay → Main CSR
        am.compact(&PublishedThrough::everything());

        // Everything is published, so nothing stays in the overlay: the
        // Outgoing edges are in the Main CSR now, and the Incoming ones, whose
        // direction has no Main CSR, are left to the next warm, which reads
        // them from storage.
        assert_eq!(am.frozen_segment_count(), 0);

        // Edges should still be accessible via Main CSR
        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 2);
        assert_eq!(
            am.main_csr_for_test((1, Direction::Outgoing))
                .unwrap()
                .num_edges(),
            2
        );

        assert!(am.has_csr(1, Direction::Outgoing));
    }

    #[test]
    fn test_compact_removes_tombstoned_edges() {
        let am = AdjacencyManager::new(1024 * 1024);

        // Set up Main CSR with one edge
        let csr = MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(100), 1)]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        // Add new edge + tombstone for old edge in overlay
        am.insert_edge(Vid::new(0), Vid::new(20), Eid::new(101), 1, 2);
        am.add_tombstone(Eid::new(100), Vid::new(0), Vid::new(10), 1, 3);

        am.compact(&PublishedThrough::everything());

        // Only the new edge should remain
        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0], (Vid::new(20), Eid::new(101)));
    }

    #[test]
    fn test_should_compact() {
        let am = AdjacencyManager::new(1024 * 1024);
        assert!(!am.should_compact(4));

        // Manually freeze the active overlay multiple times
        for _ in 0..4 {
            let frozen = {
                let mut active = am.active_overlay.write();
                let old = std::mem::take(&mut *active);
                Arc::new(old.freeze())
            };
            am.frozen_segments.write().push(frozen);
        }

        assert!(am.should_compact(4));
    }

    #[test]
    fn test_empty_manager() {
        let am = AdjacencyManager::new(1024 * 1024);
        assert!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                .is_empty()
        );
        assert!(!am.has_csr(1, Direction::Outgoing));
    }

    #[test]
    fn test_overlay_tombstone_removes_main_csr_edge() {
        // Simulates: insert edge → flush/compact into Main CSR → delete edge (tombstone in overlay)
        let am = AdjacencyManager::new(1024 * 1024);

        // Edge already compacted into Main CSR
        let csr = MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(100), 1)]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        // Verify edge is visible before deletion
        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 1);

        // Delete via overlay tombstone (simulates Writer::delete_edge dual-write)
        am.add_tombstone(Eid::new(100), Vid::new(0), Vid::new(10), 1, 2);

        // Tombstone in overlay must remove edge from Main CSR results
        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert!(
            n.is_empty(),
            "Edge should be removed by overlay tombstone, got {:?}",
            n
        );
    }

    #[test]
    fn test_overlay_tombstone_removes_main_csr_edge_versioned() {
        // Same scenario but via get_neighbors_at_version
        let am = AdjacencyManager::new(1024 * 1024);

        let csr = MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(100), 1)]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        am.add_tombstone(Eid::new(100), Vid::new(0), Vid::new(10), 1, 5);

        // At version 3: edge created at v1, tombstone at v5 → visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 3, &NoCsrLease);
        assert_eq!(n.len(), 1);

        // At version 5: tombstone applies → not visible
        let n = am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 5, &NoCsrLease);
        assert!(
            n.is_empty(),
            "Edge should be removed by overlay tombstone at version 5"
        );
    }

    #[test]
    fn test_frozen_tombstone_removes_main_csr_edge() {
        // Edge in Main CSR, tombstone in a frozen segment
        let am = AdjacencyManager::new(1024 * 1024);

        let csr = MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(100), 1)]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);

        // Add tombstone to active overlay, then compact to freeze it
        am.add_tombstone(Eid::new(100), Vid::new(0), Vid::new(10), 1, 2);

        // Freeze the overlay manually
        {
            let mut active = am.active_overlay.write();
            let old = std::mem::take(&mut *active);
            let frozen = std::sync::Arc::new(old.freeze());
            am.frozen_segments.write().push(frozen);
        }

        // The frozen segment's tombstone should remove the Main CSR edge
        let n = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert!(n.is_empty(), "Frozen tombstone should remove Main CSR edge");
    }

    #[test]
    fn test_per_edge_version_filtering() {
        // Test that edges inserted at different versions are correctly filtered
        // by get_neighbors_at_version()
        let am = AdjacencyManager::new(1024 * 1024);

        let src = Vid::new(0);
        let dst_a = Vid::new(10);
        let dst_b = Vid::new(20);
        let eid_a = Eid::new(100);
        let eid_b = Eid::new(200);
        let etype = 1;

        // Insert edge A at version 3
        am.insert_edge(src, dst_a, eid_a, etype, 3);

        // Insert edge B at version 7
        am.insert_edge(src, dst_b, eid_b, etype, 7);

        // Query at version 2 → neither edge visible
        let neighbors_v2 =
            am.get_neighbors_at_version(src, etype, Direction::Outgoing, 2, &NoCsrLease);
        assert!(
            neighbors_v2.is_empty(),
            "No edges should be visible at version 2"
        );

        // Query at version 5 → only edge A visible
        let neighbors_v5 =
            am.get_neighbors_at_version(src, etype, Direction::Outgoing, 5, &NoCsrLease);
        assert_eq!(
            neighbors_v5.len(),
            1,
            "Only edge A should be visible at version 5"
        );
        assert_eq!(neighbors_v5[0].0, dst_a, "Edge A destination should match");
        assert_eq!(neighbors_v5[0].1, eid_a, "Edge A ID should match");

        // Query at version 7 → both edges visible
        let neighbors_v7 =
            am.get_neighbors_at_version(src, etype, Direction::Outgoing, 7, &NoCsrLease);
        assert_eq!(
            neighbors_v7.len(),
            2,
            "Both edges should be visible at version 7"
        );

        // Query at version 10 → both edges visible
        let neighbors_v10 =
            am.get_neighbors_at_version(src, etype, Direction::Outgoing, 10, &NoCsrLease);
        assert_eq!(
            neighbors_v10.len(),
            2,
            "Both edges should be visible at version 10"
        );
    }

    #[test]
    fn test_duplicate_edges_deduplicated_by_eid() {
        // Test Issue #41: Same Eid in MainCsr (v1) and overlay (v3) → only 1 result from get_neighbors
        let am = AdjacencyManager::new(1024 * 1024);

        let src = Vid::new(0);
        let dst = Vid::new(10);
        let eid = Eid::new(100);
        let etype = 1;

        // Set up Main CSR with edge at version 1
        let csr = MainCsr::from_edge_entries(vec![(0, dst, eid, 1)]);
        let _ = am.set_main_csr(etype, Direction::Outgoing, csr);

        // Insert same Eid into overlay at version 3 (update scenario)
        am.insert_edge(src, dst, eid, etype, 3);

        // get_neighbors should return only 1 edge (repeats of an eid are merged)
        let neighbors = am.get_neighbors(src, etype, Direction::Outgoing, &NoCsrLease);
        assert_eq!(
            neighbors.len(),
            1,
            "Duplicate Eid should result in single entry"
        );
        assert_eq!(neighbors[0], (dst, eid));
    }

    /// The same eid in the Main CSR at version 1 and in the overlay at version
    /// 5 (a property update re-records the edge): after compaction it is one
    /// entry that exists from its creation, so a reader pinned between the
    /// two versions still traverses it.
    ///
    /// This test used to assert the opposite (the merged entry took version 5
    /// and readers pinned at 1 to 4 lost the edge). That made a transaction
    /// that began before another transaction's `SET r.w` stop seeing `r` once
    /// a compaction or a re-warm merged the versions.
    #[test]
    fn test_compact_deduplicates_edges_keeps_creation_version() {
        let am = AdjacencyManager::new(1024 * 1024);

        let src = Vid::new(0);
        let dst = Vid::new(10);
        let eid = Eid::new(100);
        let etype = 1;

        // Set up Main CSR with edge at version 1
        let csr = MainCsr::from_edge_entries(vec![(0, dst, eid, 1)]);
        let _ = am.set_main_csr(etype, Direction::Outgoing, csr);

        // The same Eid re-recorded in the overlay at version 5.
        am.insert_edge(src, dst, eid, etype, 5);

        am.compact(&PublishedThrough::everything());

        assert_eq!(
            am.main_csr_for_test((etype, Direction::Outgoing))
                .unwrap()
                .num_edges(),
            1,
            "one entry per eid after compaction"
        );
        for version in [1, 4, 5, 6] {
            let neighbors =
                am.get_neighbors_at_version(src, etype, Direction::Outgoing, version, &NoCsrLease);
            assert_eq!(
                neighbors,
                vec![(dst, eid)],
                "the edge exists from version 1, so a reader at {version} sees it"
            );
        }
        let before_creation =
            am.get_neighbors_at_version(src, etype, Direction::Outgoing, 0, &NoCsrLease);
        assert!(before_creation.is_empty(), "{before_creation:?}");
    }

    /// Test that tombstone filtering is O(result_size), not O(tombstone_count).
    /// This verifies fix for issue #140 (inverted tombstone scan).
    #[test]
    fn test_tombstone_scan_performance() {
        let am = AdjacencyManager::new(1024 * 1024);
        let vertex_a = Vid::new(1);
        let vertex_b = Vid::new(2);
        let etype = 1;

        // Create 5 edges from vertex_a
        let mut a_edges = Vec::new();
        for i in 0..5 {
            let dst = Vid::new(100 + i);
            let eid = Eid::new(1000 + i);
            am.insert_edge(vertex_a, dst, eid, etype, 1);
            a_edges.push((dst, eid));
        }

        // Create 100 deleted edges from vertex_b (creates 100 tombstones)
        for i in 0..100 {
            let dst = Vid::new(200 + i);
            let eid = Eid::new(2000 + i);
            am.insert_edge(vertex_b, dst, eid, etype, 1);
            am.add_tombstone(eid, vertex_b, dst, etype, 2);
        }

        // Query neighbors of vertex_a
        // With O(T) scan, this would iterate 100 tombstones
        // With O(result) scan, this only checks 5 edges against tombstone map
        let neighbors = am.get_neighbors(vertex_a, etype, Direction::Outgoing, &NoCsrLease);

        // Verify all 5 edges are returned correctly
        assert_eq!(
            neighbors.len(),
            5,
            "Should return all 5 edges from vertex_a"
        );
        for (dst, eid) in &a_edges {
            assert!(
                neighbors.contains(&(*dst, *eid)),
                "Edge {:?} should be in results",
                (dst, eid)
            );
        }

        // Verify vertex_b has no neighbors (all tombstoned)
        let b_neighbors = am.get_neighbors(vertex_b, etype, Direction::Outgoing, &NoCsrLease);
        assert_eq!(
            b_neighbors.len(),
            0,
            "Vertex B should have no neighbors (all deleted)"
        );
    }

    /// Verify that the irrelevant-segment short-circuit (issue #55) doesn't
    /// change observable behavior: with many frozen segments where only one
    /// holds the queried edge, `get_neighbors` returns exactly that edge.
    ///
    /// Also covers `get_neighbors_at_version` with the same short-circuit.
    #[test]
    fn test_get_neighbors_skips_irrelevant_segments() {
        let am = AdjacencyManager::new(1024 * 1024);
        let participant = Vid::new(1);
        let session = Vid::new(2);
        let link_eid = Eid::new(100);
        let link_etype: u32 = 1;
        let unrelated_etype: u32 = 2;

        // Build up 50 frozen segments. Only segment #17 carries the LINK
        // edge from `participant`. The others are populated with unrelated
        // edges that share neither edge_type nor vid with the query.
        for i in 0..50 {
            if i == 17 {
                am.insert_edge(participant, session, link_eid, link_etype, i as u64 + 1);
            } else {
                // Unrelated traffic: different edge_type, different vids.
                let src = Vid::new(1000 + i as u64);
                let dst = Vid::new(2000 + i as u64);
                let eid = Eid::new(10_000 + i as u64);
                am.insert_edge(src, dst, eid, unrelated_etype, i as u64 + 1);
            }
            // Freeze the active overlay into a new frozen segment.
            let frozen = {
                let mut active = am.active_overlay.write();
                let old = std::mem::take(&mut *active);
                Arc::new(old.freeze())
            };
            am.frozen_segments.write().push(frozen);
        }

        // Sanity: 50 frozen segments accumulated, none compacted yet.
        assert_eq!(am.frozen_segment_count(), 50);

        // Hot path: returns exactly the one LINK edge.
        let n = am.get_neighbors(participant, link_etype, Direction::Outgoing, &NoCsrLease);
        assert_eq!(n.len(), 1);
        assert_eq!(n[0], (session, link_eid));

        // Snapshot path: same answer at a version that includes segment #17.
        let n_at = am.get_neighbors_at_version(
            participant,
            link_etype,
            Direction::Outgoing,
            100,
            &NoCsrLease,
        );
        assert_eq!(n_at.len(), 1);
        assert_eq!(n_at[0], (session, link_eid));

        // Snapshot path: at a version BEFORE segment #17 was created (#17's
        // version is 18), the edge must not be visible.
        let n_before = am.get_neighbors_at_version(
            participant,
            link_etype,
            Direction::Outgoing,
            17,
            &NoCsrLease,
        );
        assert!(n_before.is_empty());

        // The unrelated `unrelated_etype` edges must still be reachable —
        // short-circuiting must not have hidden them from their own queries.
        // i=18 was an unrelated insert (i=17 was the LINK), so Vid(1018) is
        // a valid source for an unrelated edge.
        let unrelated = am.get_neighbors(
            Vid::new(1018),
            unrelated_etype,
            Direction::Outgoing,
            &NoCsrLease,
        );
        assert_eq!(unrelated.len(), 1);
    }

    /// Verify that the tombstone short-circuit (issue #55) doesn't drop
    /// transitively-shadowed edges: a frozen segment that has a tombstone
    /// for an edge present in Main CSR must still apply that tombstone,
    /// even if the segment has no inserts of its own for the queried type.
    #[test]
    fn test_tombstone_in_unrelated_segment_still_applied() {
        let am = AdjacencyManager::new(1024 * 1024);
        let src = Vid::new(0);
        let dst = Vid::new(10);
        let eid = Eid::new(100);
        let etype: u32 = 1;

        // Edge exists in Main CSR.
        let csr = MainCsr::from_edge_entries(vec![(0, dst, eid, 1)]);
        let _ = am.set_main_csr(etype, Direction::Outgoing, csr);

        // Add a tombstone in the active overlay deleting the Main CSR edge.
        am.add_tombstone(eid, src, dst, etype, 2);

        // Freeze the active overlay so the tombstone now lives in a frozen
        // segment whose `inserts` is empty for `etype`. The short-circuit
        // for "no inserts AND no tombstones" must NOT skip this segment —
        // it has a tombstone we still need to honour.
        let frozen = {
            let mut active = am.active_overlay.write();
            let old = std::mem::take(&mut *active);
            Arc::new(old.freeze())
        };
        am.frozen_segments.write().push(frozen);

        let n = am.get_neighbors(src, etype, Direction::Outgoing, &NoCsrLease);
        assert!(
            n.is_empty(),
            "tombstone in frozen segment must still hide Main CSR edge"
        );
    }

    /// Builds a manager whose vertex 0 has `degree` outgoing edges of type 1
    /// spread over Main CSR, a frozen segment and the active overlay, inserted
    /// in an order that is neither VID nor EID order, plus parallel edges.
    fn layered_fixture(degree: u64) -> (AdjacencyManager, Vec<(Vid, Eid)>) {
        let am = AdjacencyManager::new(64 * 1024 * 1024);
        // A fixed permutation: multiply by a unit modulo a prime > degree.
        let p = 1_000_003u64;
        let perm = |i: u64| (i * 7919) % p;
        let mut expected = Vec::new();
        let mut csr_entries = Vec::new();
        let third = degree / 3;
        for i in 0..degree {
            let k = perm(i);
            // Neighbors collide modulo `degree / 2 + 1`, giving parallel edges.
            let nbr = Vid::new(1 + (k % (degree / 2 + 1)));
            let eid = Eid::new(10_000 + perm(degree - i));
            expected.push((nbr, eid));
            if i < third {
                csr_entries.push((0u64, nbr, eid, 1u64));
            } else if i < 2 * third {
                am.insert_edge(Vid::new(0), nbr, eid, 1, 2);
            } else {
                // Placed after the freeze below.
                continue;
            }
        }
        let _ = am.set_main_csr(
            1,
            Direction::Outgoing,
            MainCsr::from_edge_entries(csr_entries),
        );
        let frozen = {
            let mut active = am.active_overlay.write();
            Arc::new(std::mem::take(&mut *active).freeze())
        };
        am.frozen_segments.write().push(frozen);
        for &(nbr, eid) in expected.iter().skip(2 * third as usize) {
            am.insert_edge(Vid::new(0), nbr, eid, 1, 3);
        }
        expected.sort_unstable();
        (am, expected)
    }

    /// Neighbor order is part of the contract: shortest-path tie-breaking and
    /// the edge reported for a parallel pair follow it, so it must not depend
    /// on per-call hash seeds or on which layer holds an edge.
    #[test]
    fn get_neighbors_is_sorted_by_vid_then_eid_on_every_call() {
        let (am, expected) = layered_fixture(60);
        for _ in 0..30 {
            assert_eq!(
                am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease),
                expected
            );
            assert_eq!(
                am.get_neighbors_at_version(
                    Vid::new(0),
                    1,
                    Direction::Outgoing,
                    u64::MAX,
                    &NoCsrLease
                ),
                expected
            );
        }
    }

    /// Sorting must not resurrect a tombstoned edge or duplicate an edge that
    /// two layers both hold, and a self-loop read in both directions is still
    /// one neighbor.
    #[test]
    fn get_neighbors_sorted_output_keeps_dedup_and_tombstones() {
        let am = AdjacencyManager::new(1024 * 1024);
        let csr = MainCsr::from_edge_entries(vec![
            (0, Vid::new(9), Eid::new(5), 1),
            (0, Vid::new(3), Eid::new(7), 1),
        ]);
        let _ = am.set_main_csr(1, Direction::Outgoing, csr);
        // Same edge again in the overlay (dual-write), a new one, a deleted one.
        am.insert_edge(Vid::new(0), Vid::new(9), Eid::new(5), 1, 2);
        am.insert_edge(Vid::new(0), Vid::new(3), Eid::new(2), 1, 2);
        am.add_tombstone(Eid::new(7), Vid::new(0), Vid::new(3), 1, 3);
        // Self-loop, seen once outgoing and once incoming.
        am.insert_edge(Vid::new(0), Vid::new(0), Eid::new(11), 1, 2);

        let out = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
        assert_eq!(
            out,
            vec![
                (Vid::new(0), Eid::new(11)),
                (Vid::new(3), Eid::new(2)),
                (Vid::new(9), Eid::new(5)),
            ]
        );
        let both = am.get_neighbors(Vid::new(0), 1, Direction::Both, &NoCsrLease);
        assert_eq!(both, out);
        let at_v2 =
            am.get_neighbors_at_version(Vid::new(0), 1, Direction::Outgoing, 2, &NoCsrLease);
        assert_eq!(
            at_v2,
            vec![
                (Vid::new(0), Eid::new(11)),
                (Vid::new(3), Eid::new(2)),
                (Vid::new(3), Eid::new(7)),
                (Vid::new(9), Eid::new(5)),
            ]
        );
    }

    fn one_edge_csr(eid: u64) -> MainCsr {
        MainCsr::from_edge_entries(vec![(0, Vid::new(10), Eid::new(eid), 1)])
    }

    /// C1: installing a CSR over another must charge the difference, not the
    /// sum, or every re-warm inflates the byte counter.
    #[test]
    fn replacing_csr_does_not_double_count() {
        let am = AdjacencyManager::new(1 << 30);
        let size = one_edge_csr(1).memory_usage();
        let _ = am.set_main_csr(1, Direction::Outgoing, one_edge_csr(1));
        let _ = am.set_main_csr(1, Direction::Outgoing, one_edge_csr(2));
        assert_eq!(am.memory_usage(), size);
    }

    /// C2: dropping cached CSRs must give their bytes back.
    #[test]
    fn invalidate_releases_bytes() {
        let am = AdjacencyManager::new(1 << 30);
        let _ = am.set_main_csr(1, Direction::Outgoing, one_edge_csr(1));
        let _ = am.set_main_csr(2, Direction::Outgoing, one_edge_csr(2));
        am.invalidate_csr(1, Direction::Outgoing);
        assert_eq!(am.memory_usage(), one_edge_csr(2).memory_usage());
        am.invalidate_all_csr();
        assert_eq!(am.memory_usage(), 0);
    }

    /// C3: a compaction and an install racing on one key must leave the byte
    /// counter equal to the size of the CSR that ended up installed.
    #[test]
    fn concurrent_install_and_compact_keep_the_counter_exact() {
        let am = Arc::new(AdjacencyManager::new(1 << 30));
        let _ = am.set_main_csr(1, Direction::Outgoing, one_edge_csr(1));
        std::thread::scope(|scope| {
            let installer = Arc::clone(&am);
            scope.spawn(move || {
                for i in 0..2_000u64 {
                    // Alternate sizes so a lost update shows in the counter.
                    let entries: Vec<_> = (0..(i % 7 + 1))
                        .map(|j| (0u64, Vid::new(10 + j), Eid::new(1_000_000 + i * 8 + j), 1))
                        .collect();
                    let _ = installer.set_main_csr(
                        1,
                        Direction::Outgoing,
                        MainCsr::from_edge_entries(entries),
                    );
                }
            });
            let compactor = Arc::clone(&am);
            scope.spawn(move || {
                for i in 0..2_000u64 {
                    compactor.insert_edge(Vid::new(0), Vid::new(3), Eid::new(i + 1), 1, 1);
                    compactor.compact(&PublishedThrough::everything());
                }
            });
        });
        let installed: usize = am
            .known_edge_type_ids()
            .iter()
            .flat_map(|&t| [(t, Direction::Outgoing), (t, Direction::Incoming)])
            .filter_map(|key| am.main_csr_for_test(key))
            .map(|csr| csr.memory_usage())
            .sum();
        assert_eq!(am.memory_usage(), installed);
    }

    /// H1: compacting overlay edges of an `(edge_type, direction)` with no
    /// Main CSR (never warmed, or evicted) must not install a CSR built from
    /// the overlay alone. With a CSR present, readers skip the warm from
    /// storage, so every edge already in storage would vanish from reads.
    #[test]
    fn compact_cold_key_keeps_edges_in_overlay() {
        let am = AdjacencyManager::new(1 << 30);
        am.insert_edge(Vid::new(0), Vid::new(10), Eid::new(100), 1, 1);
        am.compact(&PublishedThrough::nothing());
        assert!(
            !am.has_csr(1, Direction::Outgoing),
            "a compaction installed a Main CSR for a never-warmed key"
        );
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease),
            vec![(Vid::new(10), Eid::new(100))],
            "the overlay edge must still be read until a warm folds storage in"
        );
    }

    /// A Main CSR never holds the only copy of an edge: compaction folds only
    /// published inserts into it, so replacing it with a fresh read of storage
    /// (an eviction and re-warm, an invalidation, a semantic-compaction
    /// re-warm) loses nothing. It used to fold every overlay insert, and the
    /// unflushed ones vanished at the next re-warm.
    #[test]
    fn compaction_keeps_unpublished_edges_out_of_the_main_csr() {
        let am = AdjacencyManager::new(1 << 30);
        let lease = am.set_main_csr(
            1,
            Direction::Outgoing,
            MainCsr::from_edge_entries(Vec::new()),
        );
        // Version 2 is flushed and published; version 10 is not.
        am.insert_edge(Vid::new(0), Vid::new(1), Eid::new(1), 1, 2);
        am.insert_edge(Vid::new(0), Vid::new(2), Eid::new(2), 1, 10);
        am.compact(&PublishedThrough {
            version: 5,
            excluded: HashSet::new(),
        });
        let csr = am.main_csr_for_test((1, Direction::Outgoing)).unwrap();
        assert_eq!(csr.num_edges(), 1, "only the published edge is folded");
        // A re-warm replaces the CSR with what storage holds: the published edge.
        drop(am.set_main_csr(
            1,
            Direction::Outgoing,
            MainCsr::from_edge_entries(vec![(0, Vid::new(1), Eid::new(1), 2)]),
        ));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease),
            vec![(Vid::new(1), Eid::new(1)), (Vid::new(2), Eid::new(2))],
            "the unflushed edge survives the CSR's replacement"
        );
        drop(lease);
    }

    /// H1, second half: overlay entries of a key with no Main CSR that the
    /// published read cut covers are dropped (the next warm reads them from
    /// storage); newer entries and unpublished tombstones stay.
    #[test]
    fn compact_cold_key_drops_only_published_entries() {
        let am = AdjacencyManager::new(1 << 30);
        am.insert_edge(Vid::new(0), Vid::new(10), Eid::new(100), 1, 2);
        am.insert_edge(Vid::new(0), Vid::new(11), Eid::new(101), 1, 5);
        am.insert_edge(Vid::new(0), Vid::new(12), Eid::new(102), 1, 3);
        am.add_tombstone(Eid::new(103), Vid::new(0), Vid::new(13), 1, 6);
        let published = PublishedThrough {
            version: 3,
            // Version 3 is a bulk load readers do not see yet.
            excluded: HashSet::from([3]),
        };
        am.compact(&published);
        assert!(!am.has_csr(1, Direction::Outgoing));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease),
            vec![(Vid::new(11), Eid::new(101)), (Vid::new(12), Eid::new(102))],
        );
        let frozen = am.frozen_segments.read();
        assert_eq!(frozen.len(), 1);
        assert!(frozen[0].tombstones.contains_key(&Eid::new(103)));
    }

    /// The post-flush freeze is what makes the compaction threshold count
    /// flushes; an empty overlay adds no segment.
    #[test]
    fn freeze_active_adds_a_segment_only_when_the_overlay_holds_something() {
        let am = AdjacencyManager::new(1 << 30);
        am.freeze_active();
        assert_eq!(am.frozen_segment_count(), 0);
        am.insert_edge(Vid::new(0), Vid::new(1), Eid::new(1), 1, 1);
        am.freeze_active();
        am.insert_edge(Vid::new(0), Vid::new(2), Eid::new(2), 1, 2);
        am.freeze_active();
        assert!(am.should_compact(2));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                .len(),
            2
        );
    }

    fn csr_of(edges: u64, first_eid: u64) -> MainCsr {
        MainCsr::from_edge_entries(
            (0..edges)
                .map(|j| (0u64, Vid::new(10 + j), Eid::new(first_eid + j), 1))
                .collect(),
        )
    }

    /// Unleased CSRs are evicted, least recently leased first, until the total
    /// fits the budget.
    #[test]
    fn install_over_budget_evicts_lru_unleased() {
        let size = csr_of(100, 0).memory_usage();
        let am = AdjacencyManager::new(size * 2);
        drop(am.set_main_csr(1, Direction::Outgoing, csr_of(100, 0)));
        drop(am.set_main_csr(2, Direction::Outgoing, csr_of(100, 1_000)));
        // Touch 1, so 2 is now the least recently used.
        drop(am.lease(1, Direction::Outgoing).unwrap());
        drop(am.set_main_csr(3, Direction::Outgoing, csr_of(100, 2_000)));
        assert!(am.has_csr(1, Direction::Outgoing));
        assert!(!am.has_csr(2, Direction::Outgoing));
        assert!(am.has_csr(3, Direction::Outgoing));
        assert!(am.csr_bytes() <= size * 2);
        assert_eq!(am.budget().evictions(), 1);
        assert_eq!(am.budget().used_bytes(), am.csr_bytes());
    }

    /// A CSR a reader holds a lease on is never evicted, whatever its age.
    #[test]
    fn leased_csr_is_never_evicted() {
        let size = csr_of(100, 0).memory_usage();
        let am = AdjacencyManager::new(size * 2);
        let held = am.set_main_csr(1, Direction::Outgoing, csr_of(100, 0));
        drop(am.set_main_csr(2, Direction::Outgoing, csr_of(100, 1_000)));
        drop(am.set_main_csr(3, Direction::Outgoing, csr_of(100, 2_000)));
        drop(am.set_main_csr(4, Direction::Outgoing, csr_of(100, 3_000)));
        assert!(
            am.has_csr(1, Direction::Outgoing),
            "a leased CSR was evicted"
        );
        assert!(am.csr_bytes() <= size * 2);
        drop(held);
    }

    /// A CSR larger than the whole budget is admitted for the reader that
    /// needs it, counted, and evicted when its last lease drops.
    #[test]
    fn oversize_csr_admitted_then_evicted_on_release() {
        let am = AdjacencyManager::new(64);
        let lease = am.set_main_csr(1, Direction::Outgoing, csr_of(100, 0));
        assert!(am.has_csr(1, Direction::Outgoing));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                .len(),
            100
        );
        assert_eq!(am.budget().oversize_admissions(), 1);
        drop(lease);
        assert!(!am.has_csr(1, Direction::Outgoing));
        assert_eq!(am.csr_bytes(), 0);
        assert_eq!(am.budget().used_bytes(), 0);
    }

    /// Invalidating a leased CSR keeps it readable by the lease holder but
    /// stops counting it as cached; the next install replaces it in place.
    #[test]
    fn invalidating_a_leased_csr_keeps_it_for_its_reader() {
        let am = AdjacencyManager::new(1 << 30);
        let lease = am.set_main_csr(1, Direction::Outgoing, csr_of(3, 0));
        am.invalidate_csr(1, Direction::Outgoing);
        assert!(!am.has_csr(1, Direction::Outgoing));
        assert!(am.lease(1, Direction::Outgoing).is_none());
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                .len(),
            3
        );
        drop(am.set_main_csr(1, Direction::Outgoing, csr_of(4, 100)));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                .len(),
            4
        );
        assert_eq!(am.csr_bytes(), csr_of(4, 100).memory_usage());
        drop(lease);
    }

    /// Managers built on one budget share it: a pinned view or fork's CSRs
    /// count against the primary's budget and can evict its unleased ones.
    #[test]
    fn managers_sharing_a_budget_evict_across_each_other() {
        let size = csr_of(100, 0).memory_usage();
        let budget = AdjacencyBudget::new(size * 2);
        let primary = AdjacencyManager::with_budget(Arc::clone(&budget));
        let view = AdjacencyManager::with_budget(Arc::clone(&budget));
        drop(primary.set_main_csr(1, Direction::Outgoing, csr_of(100, 0)));
        drop(view.set_main_csr(1, Direction::Outgoing, csr_of(100, 1_000)));
        drop(view.set_main_csr(2, Direction::Outgoing, csr_of(100, 2_000)));
        assert!(!primary.has_csr(1, Direction::Outgoing));
        assert!(budget.used_bytes() <= size * 2);
        assert_eq!(budget.used_bytes(), primary.csr_bytes() + view.csr_bytes());
        drop(view);
        assert_eq!(budget.used_bytes(), primary.csr_bytes());
    }

    /// A strict manager refuses (in debug builds) a neighbor read that holds
    /// no lease: that read could race an eviction and miss stored edges.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "without a CSR lease")]
    fn strict_manager_asserts_a_lease_on_read() {
        let am = AdjacencyManager::with_budget(AdjacencyBudget::new(1 << 30));
        drop(am.set_main_csr(1, Direction::Outgoing, csr_of(3, 0)));
        let _ = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease);
    }

    /// The lease checked is the reader's own: a lease another reader holds on
    /// the key does not cover a reader that never warmed it, since it ends
    /// when that reader is done and the CSR may then be evicted under this
    /// one.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "without a CSR lease of the reader's own")]
    fn strict_manager_asserts_the_readers_own_lease() {
        let am = AdjacencyManager::with_budget(AdjacencyBudget::new(1 << 30));
        let _another_readers = am.set_main_csr(1, Direction::Outgoing, csr_of(3, 0));
        let mine = am.set_main_csr(2, Direction::Outgoing, csr_of(3, 0));
        let _ = am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &mine);
    }

    /// A reader that leases the key it reads passes the check, whether the
    /// lease came from the install or from a later `lease` call, and through a
    /// replacement of the CSR.
    #[test]
    fn strict_manager_accepts_the_readers_own_lease() {
        let am = AdjacencyManager::with_budget(AdjacencyBudget::new(1 << 30));
        let installed = am.set_main_csr(1, Direction::Outgoing, csr_of(3, 0));
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &installed)
                .len(),
            3
        );
        let leased = am.lease(1, Direction::Outgoing).expect("cached");
        drop(installed);
        drop(am.set_main_csr(1, Direction::Outgoing, csr_of(4, 0)));
        let mut set = CsrLeaseSet::new();
        set.push(leased);
        assert_eq!(
            am.get_neighbors(Vid::new(0), 1, Direction::Outgoing, &set)
                .len(),
            4
        );
    }

    /// Readers holding leases never see fewer neighbors than the oracle while
    /// another thread churns installs far over the budget.
    #[test]
    fn eviction_lease_race_stress() {
        let size = csr_of(50, 0).memory_usage();
        let am = Arc::new(AdjacencyManager::with_budget(AdjacencyBudget::new(
            size * 3,
        )));
        for t in 0..8u32 {
            drop(am.set_main_csr(t, Direction::Outgoing, csr_of(50, u64::from(t) * 1_000)));
        }
        std::thread::scope(|scope| {
            for reader in 0..4u32 {
                let am = Arc::clone(&am);
                scope.spawn(move || {
                    for i in 0..2_000u32 {
                        let t = (i + reader) % 8;
                        // Re-install when evicted, as a warm would.
                        let lease = am.lease(t, Direction::Outgoing).unwrap_or_else(|| {
                            am.set_main_csr(
                                t,
                                Direction::Outgoing,
                                csr_of(50, u64::from(t) * 1_000),
                            )
                        });
                        let n = am.get_neighbors(Vid::new(0), t, Direction::Outgoing, &lease);
                        assert_eq!(n.len(), 50, "a leased CSR lost edges");
                        drop(lease);
                    }
                });
            }
            let churn = Arc::clone(&am);
            scope.spawn(move || {
                for i in 0..2_000u32 {
                    let t = 100 + i % 16;
                    drop(churn.set_main_csr(t, Direction::Outgoing, csr_of(50, 1_000_000)));
                }
            });
        });
        assert!(
            am.csr_bytes() <= size * 3,
            "{} > {}",
            am.csr_bytes(),
            size * 3
        );
        assert_eq!(am.budget().used_bytes(), am.csr_bytes());
    }

    /// Micro-benchmark for the neighbor read path; run in release with
    /// `--run-ignored only -E 'test(get_neighbors_cost)'`.
    #[test]
    #[ignore = "timing benchmark, run manually in release"]
    fn get_neighbors_cost() {
        for degree in [4u64, 16, 64, 512] {
            let (am, expected) = layered_fixture(degree);
            // Main-CSR-only variant: the common flushed-and-compacted case.
            let csr_only = AdjacencyManager::new(64 * 1024 * 1024);
            let _ = csr_only.set_main_csr(
                1,
                Direction::Outgoing,
                MainCsr::from_edge_entries(
                    expected.iter().map(|&(v, e)| (0u64, v, e, 1u64)).collect(),
                ),
            );
            let iters = 2_000_000 / degree as usize;
            for (name, m) in [("layered", &am), ("csr_only", &csr_only)] {
                let start = std::time::Instant::now();
                let mut sink = 0usize;
                for _ in 0..iters {
                    sink += m
                        .get_neighbors(Vid::new(0), 1, Direction::Outgoing, &NoCsrLease)
                        .len();
                }
                let ns = start.elapsed().as_nanos() as f64 / iters as f64;
                eprintln!("degree={degree:4} {name:9} {ns:9.1} ns/call (sink {sink})");
            }
        }
    }
}
