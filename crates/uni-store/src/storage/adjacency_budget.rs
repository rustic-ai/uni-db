// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The byte budget for cached Main CSRs (`UniConfig::cache_size`), the slots
//! that hold them, and the leases that keep a slot in place while it is read.
//!
//! # What the budget bounds
//!
//! The budget bounds the Main CSRs the cache *retains*: every slot no reader
//! holds a lease on. A slot under a lease is never evicted, because a reader
//! that warmed a `(edge_type, direction)` and then finds no CSR would silently
//! return only the overlay's edges. So the budget can be exceeded by the
//! working set of the queries running right now, and only by that: when the
//! last lease on a slot drops, slots are evicted, least recently leased first,
//! until the total is back under the budget. A CSR larger than the whole budget
//! is still built for the query that needs it (refusing it would turn a cache
//! size into query failures), counted in
//! [`AdjacencyBudget::oversize_admissions`], and evicted when its last lease
//! drops.
//!
//! The overlay (`L0CsrSegment` / `FrozenCsrSegment`) and the shadow CSR are not
//! charged: the overlay holds the only in-memory copy of edges a compaction has
//! not folded yet, and the shadow is what pinned readers resolve deleted edges
//! with, so neither can be evicted. Both are reported separately.
//!
//! One budget is shared by a database's primary handle, its forks and its
//! pinned views: each `AdjacencyManager` registers its slot table with the
//! budget, and eviction walks every live table.
//!
//! # Measurement
//!
//! A slot is charged [`MainCsr::memory_usage`], which counts the capacity of the
//! CSR's own `Vec`s. Arrow's size functions are never used here: they report a
//! buffer shared across slices once per slice, and the Lance batches a warm
//! reads are dropped before the CSR is installed anyway.

use crate::storage::csr::MainCsr;
use crate::storage::direction::Direction;
use dashmap::DashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

/// A cached Main CSR is keyed by `(edge_type_id, direction)`.
pub(crate) type CsrKey = (u32, Direction);

/// Database-wide byte budget for cached Main CSRs, with its counters.
///
/// Created once per database from `UniConfig::cache_size` and shared by every
/// adjacency manager of that database (primary, forks, pinned views).
pub struct AdjacencyBudget {
    /// Bytes of unleased Main CSRs the cache may retain.
    max_bytes: usize,
    /// Bytes of every installed slot, leased or not, across all tables.
    used: AtomicUsize,
    /// LRU clock, advanced on every lease and install.
    tick: AtomicU64,
    /// Every live slot table drawing on this budget.
    tables: parking_lot::Mutex<Vec<Weak<SlotTable>>>,
    /// Serializes eviction passes.
    evict_lock: parking_lot::Mutex<()>,
    /// Slots removed to get back under the budget.
    evictions: AtomicU64,
    /// Main CSRs built from storage (cache misses).
    warms: AtomicU64,
    /// Main CSRs installed although larger than the whole budget.
    oversize_admissions: AtomicU64,
}

impl AdjacencyBudget {
    /// Creates a budget of `max_bytes` for unleased cached Main CSRs.
    #[must_use]
    pub fn new(max_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            max_bytes,
            used: AtomicUsize::new(0),
            tick: AtomicU64::new(0),
            tables: parking_lot::Mutex::new(Vec::new()),
            evict_lock: parking_lot::Mutex::new(()),
            evictions: AtomicU64::new(0),
            warms: AtomicU64::new(0),
            oversize_admissions: AtomicU64::new(0),
        })
    }

    /// The configured budget in bytes.
    #[must_use]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Bytes of every cached Main CSR, leased or not, across every manager
    /// sharing this budget.
    #[must_use]
    pub fn used_bytes(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    /// Slots evicted to get back under the budget since the database opened.
    #[must_use]
    pub fn evictions(&self) -> u64 {
        self.evictions.load(Ordering::Relaxed)
    }

    /// Main CSRs built from storage since the database opened (cache misses).
    #[must_use]
    pub fn warms(&self) -> u64 {
        self.warms.load(Ordering::Relaxed)
    }

    /// Main CSRs admitted although each alone was larger than the budget.
    #[must_use]
    pub fn oversize_admissions(&self) -> u64 {
        self.oversize_admissions.load(Ordering::Relaxed)
    }

    pub(crate) fn record_warm(&self) {
        self.warms.fetch_add(1, Ordering::Relaxed);
    }

    fn next_tick(&self) -> u64 {
        self.tick.fetch_add(1, Ordering::Relaxed) + 1
    }

    fn over_budget(&self) -> bool {
        self.used.load(Ordering::Acquire) > self.max_bytes
    }

    fn register(&self, table: Weak<SlotTable>) {
        let mut tables = self.tables.lock();
        tables.retain(|t| t.strong_count() > 0);
        tables.push(table);
    }

    /// Evicts unleased slots, least recently used first, until the total is at
    /// or under the budget or every remaining slot is leased.
    ///
    /// Must not be called while holding a reference into any slot table.
    pub(crate) fn evict_to_fit(&self) {
        if !self.over_budget() {
            return;
        }
        let _guard = self.evict_lock.lock();
        if !self.over_budget() {
            return;
        }
        let tables: Vec<Arc<SlotTable>> = {
            let mut tables = self.tables.lock();
            tables.retain(|t| t.strong_count() > 0);
            tables.iter().filter_map(Weak::upgrade).collect()
        };
        let mut candidates: Vec<(u64, usize, CsrKey)> = Vec::new();
        for (index, table) in tables.iter().enumerate() {
            for entry in table.map.iter() {
                if entry.value().leases.load(Ordering::Acquire) == 0 {
                    candidates.push((
                        entry.value().last_used.load(Ordering::Relaxed),
                        index,
                        *entry.key(),
                    ));
                }
            }
        }
        candidates.sort_unstable_by_key(|&(last_used, _, _)| last_used);
        for (_, index, key) in candidates {
            if !self.over_budget() {
                break;
            }
            if tables[index].remove_if_unleased(key) {
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl std::fmt::Debug for AdjacencyBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdjacencyBudget")
            .field("max_bytes", &self.max_bytes)
            .field("used", &self.used_bytes())
            .field("evictions", &self.evictions())
            .field("warms", &self.warms())
            .field("oversize_admissions", &self.oversize_admissions())
            .finish()
    }
}

/// One cached Main CSR and its accounting.
pub(crate) struct CsrSlot {
    /// The CSR itself.
    pub(crate) csr: Arc<MainCsr>,
    /// What this slot is charged against the budget.
    bytes: usize,
    /// Leases held on this key. Survives a replacement of `csr`, so a reader
    /// that leased the key keeps it through a re-warm or a compaction.
    leases: Arc<AtomicUsize>,
    /// LRU tick of the last lease or install.
    last_used: AtomicU64,
    /// Set by an invalidation that found the slot leased: readers holding a
    /// lease keep reading this CSR, but it no longer counts as cached, so the
    /// next warm replaces it.
    pub(crate) stale: bool,
}

/// The cached Main CSRs of one adjacency manager.
pub(crate) struct SlotTable {
    pub(crate) map: DashMap<CsrKey, CsrSlot>,
    /// Bytes of this table's slots.
    bytes: AtomicUsize,
    budget: Arc<AdjacencyBudget>,
}

impl SlotTable {
    /// Creates an empty table drawing on `budget` and registers it there.
    pub(crate) fn new(budget: Arc<AdjacencyBudget>) -> Arc<Self> {
        let table = Arc::new(Self {
            map: DashMap::new(),
            bytes: AtomicUsize::new(0),
            budget: Arc::clone(&budget),
        });
        budget.register(Arc::downgrade(&table));
        table
    }

    pub(crate) fn budget(&self) -> &Arc<AdjacencyBudget> {
        &self.budget
    }

    /// Bytes of this table's slots.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Acquire)
    }

    fn charge(&self, added: usize, removed: usize) {
        if added >= removed {
            let delta = added - removed;
            self.bytes.fetch_add(delta, Ordering::AcqRel);
            self.budget.used.fetch_add(delta, Ordering::AcqRel);
        } else {
            let delta = removed - added;
            self.bytes.fetch_sub(delta, Ordering::AcqRel);
            self.budget.used.fetch_sub(delta, Ordering::AcqRel);
        }
    }

    /// Installs `csr` for `key`, replacing any slot there, and returns a lease
    /// on it taken before anything could evict it.
    ///
    /// The byte counters move by the difference between the new and the old
    /// CSR while the key's shard is locked, so a concurrent install for the
    /// same key cannot interleave its arithmetic with this one.
    pub(crate) fn install(&self, key: CsrKey, csr: Arc<MainCsr>) -> CsrLease {
        let bytes = csr.memory_usage();
        let tick = self.budget.next_tick();
        let leases = match self.map.entry(key) {
            dashmap::mapref::entry::Entry::Occupied(mut occupied) => {
                let slot = occupied.get_mut();
                let old = slot.bytes;
                slot.csr = csr;
                slot.bytes = bytes;
                slot.stale = false;
                slot.last_used.store(tick, Ordering::Relaxed);
                slot.leases.fetch_add(1, Ordering::AcqRel);
                self.charge(bytes, old);
                Arc::clone(&slot.leases)
            }
            dashmap::mapref::entry::Entry::Vacant(vacant) => {
                let leases = Arc::new(AtomicUsize::new(1));
                vacant.insert(CsrSlot {
                    csr,
                    bytes,
                    leases: Arc::clone(&leases),
                    last_used: AtomicU64::new(tick),
                    stale: false,
                });
                self.charge(bytes, 0);
                leases
            }
        };
        if bytes > self.budget.max_bytes {
            self.budget
                .oversize_admissions
                .fetch_add(1, Ordering::Relaxed);
        }
        let lease = CsrLease {
            leases,
            budget: Arc::clone(&self.budget),
        };
        self.budget.evict_to_fit();
        lease
    }

    /// Replaces the CSR in `key`'s slot with `csr` only when the slot still
    /// holds `expected`; returns whether it did. Leases on the slot carry over.
    pub(crate) fn replace_if(
        &self,
        key: CsrKey,
        csr: Arc<MainCsr>,
        expected: &Arc<MainCsr>,
    ) -> bool {
        let bytes = csr.memory_usage();
        let replaced = match self.map.get_mut(&key) {
            Some(mut slot) if Arc::ptr_eq(&slot.csr, expected) => {
                let old = slot.bytes;
                slot.csr = csr;
                slot.bytes = bytes;
                self.charge(bytes, old);
                true
            }
            _ => false,
        };
        if replaced {
            if bytes > self.budget.max_bytes {
                self.budget
                    .oversize_admissions
                    .fetch_add(1, Ordering::Relaxed);
            }
            self.budget.evict_to_fit();
        }
        replaced
    }

    /// Takes a lease on the current (not stale) slot for `key`, if any.
    pub(crate) fn lease(&self, key: CsrKey) -> Option<CsrLease> {
        let slot = self.map.get(&key)?;
        if slot.stale {
            return None;
        }
        slot.leases.fetch_add(1, Ordering::AcqRel);
        slot.last_used
            .store(self.budget.next_tick(), Ordering::Relaxed);
        Some(CsrLease {
            leases: Arc::clone(&slot.leases),
            budget: Arc::clone(&self.budget),
        })
    }

    /// Whether `key` has a slot that a reader holds a lease on.
    /// The identity of the slot for `key`, if one is installed. A slot
    /// keeps it while any lease is held on it (its lease counter survives a
    /// replacement of the CSR, and a leased slot is never removed).
    pub(crate) fn slot_id(&self, key: CsrKey) -> Option<CsrSlotId> {
        self.map
            .get(&key)
            .map(|slot| CsrSlotId(Arc::as_ptr(&slot.leases) as usize))
    }

    /// Removes the slot for `key` when no lease is held on it.
    pub(crate) fn remove_if_unleased(&self, key: CsrKey) -> bool {
        match self
            .map
            .remove_if(&key, |_, slot| slot.leases.load(Ordering::Acquire) == 0)
        {
            Some((_, slot)) => {
                self.charge(0, slot.bytes);
                true
            }
            None => false,
        }
    }

    /// Stops counting `key`'s slot as cached: removes it, or, when a reader
    /// holds a lease on it, marks it stale so the reader keeps its CSR and the
    /// next warm replaces it.
    pub(crate) fn invalidate(&self, key: CsrKey) {
        if self.remove_if_unleased(key) {
            return;
        }
        if let Some(mut slot) = self.map.get_mut(&key) {
            slot.stale = true;
        }
    }

    /// [`Self::invalidate`] for every key.
    pub(crate) fn invalidate_all(&self) {
        let keys: Vec<CsrKey> = self.map.iter().map(|e| *e.key()).collect();
        for key in keys {
            self.invalidate(key);
        }
    }

    /// Removes every slot, leased or not. For a reset, whose caller holds off
    /// every reader.
    pub(crate) fn clear(&self) {
        let keys: Vec<CsrKey> = self.map.iter().map(|e| *e.key()).collect();
        for key in keys {
            if let Some((_, slot)) = self.map.remove(&key) {
                self.charge(0, slot.bytes);
            }
        }
    }
}

impl Drop for SlotTable {
    fn drop(&mut self) {
        // Give this table's bytes back to the shared budget: a dropped fork or
        // pinned view no longer holds them.
        let bytes = *self.bytes.get_mut();
        self.budget.used.fetch_sub(bytes, Ordering::AcqRel);
    }
}

/// A reader's claim on one cached Main CSR: while it lives, the slot for its
/// `(edge_type, direction)` is not evicted.
///
/// Taken by every warm (`AdjacencyManager::warm`, `warm_coalesced`,
/// `lease_or_warm`) and held for as long as the CSR is read — by the query's
/// `GraphExecutionContext` for a Cypher or Locy query, by the caller for the
/// storage-level readers. Dropping the last lease on a slot runs eviction when
/// the cache is over its budget.
#[must_use = "a CSR is only protected from eviction while its lease is held"]
pub struct CsrLease {
    leases: Arc<AtomicUsize>,
    budget: Arc<AdjacencyBudget>,
}

impl CsrLease {
    /// The slot this lease is on.
    #[must_use]
    pub fn slot_id(&self) -> CsrSlotId {
        CsrSlotId(Arc::as_ptr(&self.leases) as usize)
    }
}

impl Drop for CsrLease {
    fn drop(&mut self) {
        if self.leases.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.budget.evict_to_fit();
        }
    }
}

impl std::fmt::Debug for CsrLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CsrLease")
            .field("holders", &self.leases.load(Ordering::Relaxed))
            .finish()
    }
}

/// The leases a reader holds, one per `(edge_type, direction)` it warmed.
#[derive(Debug, Default)]
#[must_use = "CSRs are only protected from eviction while their leases are held"]
pub struct CsrLeaseSet {
    leases: Vec<CsrLease>,
}

impl CsrLeaseSet {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `lease` to the set.
    pub fn push(&mut self, lease: CsrLease) {
        self.leases.push(lease);
    }

    /// Moves every lease of `other` into this set.
    pub fn extend(&mut self, other: CsrLeaseSet) {
        self.leases.extend(other.leases);
    }

    /// Number of leases held.
    #[must_use]
    pub fn len(&self) -> usize {
        self.leases.len()
    }

    /// Whether the set holds no lease.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.leases.is_empty()
    }
}

/// Identity of one cached CSR slot, for checking that a reader leases what it
/// reads. Opaque; compared only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CsrSlotId(usize);

/// Holds [`CsrLease`]s, and is shown with every read of a Main CSR.
///
/// A neighbor read takes the reader's leases (`AdjacencyManager::get_neighbors`
/// and the other strict reads, `StorageManager::neighbors`), and debug builds
/// assert that one of them is on the slot the read uses: holding a lease on a
/// key is not enough, it has to be the reader's own, or another query's lease
/// could hide a reader that never warmed and lose its edges to an eviction.
/// Release builds never call [`Self::holds`]; the argument is a reference.
pub trait CsrLeaseHolder: Send + Sync {
    /// Whether one of the held leases is on `slot`.
    fn holds(&self, slot: CsrSlotId) -> bool;
}

/// No lease: for an adjacency manager built with `AdjacencyManager::new`,
/// whose reads need none. A manager a `StorageManager` builds asserts on it
/// in debug builds, like any reader that does not lease what it reads.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoCsrLease;

impl CsrLeaseHolder for NoCsrLease {
    fn holds(&self, _slot: CsrSlotId) -> bool {
        false
    }
}

impl CsrLeaseHolder for CsrLease {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.slot_id() == slot
    }
}

impl CsrLeaseHolder for CsrLeaseSet {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.leases.iter().any(|lease| lease.holds(slot))
    }
}

impl CsrLeaseHolder for [CsrLease] {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.iter().any(|lease| lease.holds(slot))
    }
}

impl CsrLeaseHolder for Vec<CsrLease> {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.as_slice().holds(slot)
    }
}

impl<K: Send + Sync, S: Send + Sync> CsrLeaseHolder for std::collections::HashMap<K, CsrLease, S> {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.values().any(|lease| lease.holds(slot))
    }
}

impl<T: CsrLeaseHolder + ?Sized> CsrLeaseHolder for parking_lot::Mutex<T> {
    fn holds(&self, slot: CsrSlotId) -> bool {
        self.lock().holds(slot)
    }
}
