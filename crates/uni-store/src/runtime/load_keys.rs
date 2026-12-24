// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Keys and vertices shared by a bulk load and the commits beside it.
//!
//! A load checks each batch against what is committed at that moment and is
//! seen by nobody until its own commit, so neither a transaction's check nor
//! the load's finds the other. [`LoadRegistry`] closes the three gaps:
//!
//! - a transaction commits a key the load already accepted: the load's
//!   claim is refused;
//! - a transaction, or another load, commits one while the load is being
//!   published: that commit is refused;
//! - a transaction that began before the load became visible commits one after:
//!   that commit is refused, since its own check could not see the load.
//!
//! A vertex that an edge of the load joins is held the same way against a commit
//! that deletes it: the delete sees no edge, and the load's edge would be left
//! without its vertex.
//!
//! A refusal is `UniError::ConstraintConflict` for a key and
//! `UniError::SerializationConflict` for a vertex: on a retry the other side is
//! visible, and the ordinary check answers.
//!
//! Transactions check and record under the writer's `flush_lock`, and so does a
//! claim; the registry's own lock only guards its lists.

// Rust guideline compliant

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use uni_common::UniError;
use uni_common::core::id::Vid;

use crate::runtime::constraints::{Owner, SeenKeys};
use crate::runtime::l0::L0Buffer;
/// The keys a commit adds and the vertices it deletes, borrowed from its
/// buffer.
#[derive(Debug)]
struct CommitKeys<'a> {
    vertices: Vec<&'a Vec<u8>>,
    edges: Vec<&'a Vec<u8>>,
    ext_ids: Vec<&'a String>,
    deleted: &'a HashSet<Vid>,
}

impl<'a> CommitKeys<'a> {
    fn of(l0: &'a L0Buffer) -> Self {
        Self {
            vertices: l0.constraint_index.keys().collect(),
            edges: l0.edge_constraint_index.keys().collect(),
            ext_ids: l0.extid_index.keys().collect(),
            deleted: &l0.vertex_tombstones,
        }
    }

    fn is_empty(&self) -> bool {
        self.vertices.is_empty()
            && self.edges.is_empty()
            && self.ext_ids.is_empty()
            && self.deleted.is_empty()
    }

    /// What of these `held` holds too.
    fn shared_with(&self, held: &SeenKeys) -> Option<Shared> {
        self.shared_key(held)
            .map(Shared::Key)
            .or_else(|| shared(self.deleted, &held.endpoints).then_some(Shared::Vertex))
    }

    fn shared_key(&self, held: &SeenKeys) -> Option<&'static str> {
        if self.vertices.iter().any(|k| held.vertices.contains(*k)) {
            Some("unique key")
        } else if self.edges.iter().any(|k| held.edges.contains(*k)) {
            Some("unique edge key")
        } else if self.ext_ids.iter().any(|k| held.ext_ids.contains(*k)) {
            Some("ext_id")
        } else {
            None
        }
    }

    fn add_to(&self, keys: &mut SeenKeys) {
        keys.vertices.extend(self.vertices.iter().copied().cloned());
        keys.edges.extend(self.edges.iter().copied().cloned());
        keys.ext_ids.extend(self.ext_ids.iter().copied().cloned());
    }
}

/// What a commit and a load cannot both have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shared {
    /// A key of this kind.
    Key(&'static str),
    /// A vertex the one deletes and an edge of the other joins.
    Vertex,
}

fn shared<T: Eq + std::hash::Hash>(a: &HashSet<T>, b: &HashSet<T>) -> bool {
    !a.is_disjoint(b)
}

/// What two sets of keys share.
fn shared_keys(a: &SeenKeys, b: &SeenKeys) -> Option<&'static str> {
    if shared(&a.vertices, &b.vertices) {
        Some("unique key")
    } else if shared(&a.edges, &b.edges) {
        Some("unique edge key")
    } else if shared(&a.ext_ids, &b.ext_ids) {
        Some("ext_id")
    } else {
        None
    }
}

/// The refusal of a load for what a commit of kind `by` took.
fn refuse_load(what: Shared, by: &str) -> UniError {
    match what {
        Shared::Key(what) => key_conflict(what, by),
        Shared::Vertex => vertex_conflict(&format!(
            "a vertex that an edge of this bulk load joins was deleted by a concurrent {by}"
        )),
    }
}

/// The refusal of a transaction for what a bulk load holds.
fn refuse_transaction(what: Shared) -> UniError {
    match what {
        Shared::Key(what) => key_conflict(what, "bulk load"),
        Shared::Vertex => vertex_conflict(
            "a vertex this transaction deletes was given a relationship by a concurrent bulk load",
        ),
    }
}

fn key_conflict(what: &str, by: &str) -> UniError {
    metrics::counter!("uni_ssi_constraint_conflicts_total").increment(1);
    UniError::ConstraintConflict {
        message: format!("{what} already committed by a concurrent {by}"),
    }
}

fn vertex_conflict(message: &str) -> UniError {
    metrics::counter!(
        "uni_ssi_serialization_conflicts_total",
        "kind" => "deleted_endpoint",
    )
    .increment(1);
    UniError::SerializationConflict {
        message: message.to_string(),
    }
}

#[derive(Debug, Default)]
struct LoadState {
    /// Keys of every row the load accepted.
    accepted: SeenKeys,
    /// Keys committed since the batch now being checked was begun, which its
    /// probe may have missed. `None` while no batch is.
    since_batch: Option<SeenKeys>,
    /// Vertices deleted since then.
    deleted_since_batch: HashSet<Vid>,
    /// What another commit took of `accepted`, and which kind of commit.
    taken: Option<(Shared, &'static str)>,
}

impl LoadState {
    fn committed(&mut self, keys: &CommitKeys<'_>) {
        if let Some(what) = keys.shared_with(&self.accepted) {
            self.taken.get_or_insert((what, "transaction"));
        }
        if let Some(since) = &mut self.since_batch {
            keys.add_to(since);
            self.deleted_since_batch.extend(keys.deleted);
        }
    }
}

/// The keys of one bulk load, known to the writer while the load is open.
///
/// Only validated rows enter their keys: a load that opted out of validation is
/// compared by the vertices its edges join alone.
#[derive(Debug, Default)]
pub struct LoadKeys {
    state: Mutex<LoadState>,
}

impl LoadKeys {
    /// Starts checking a batch. Call before the first probe that checks it.
    pub fn begin_batch(&self) {
        let mut state = self.state.lock();
        state.since_batch = Some(SeenKeys::default());
        state.deleted_since_batch.clear();
    }

    /// Adds the keys of a batch whose rows the load has taken.
    pub fn accept(&self, batch: SeenKeys) {
        let mut state = self.state.lock();
        if let Some(what) = state
            .since_batch
            .take()
            .and_then(|since| shared_keys(&batch, &since))
        {
            state.taken.get_or_insert((Shared::Key(what), "commit"));
        }
        let deleted = std::mem::take(&mut state.deleted_since_batch);
        if shared(&deleted, &batch.endpoints) {
            state.taken.get_or_insert((Shared::Vertex, "transaction"));
        }
        state.accepted.extend(batch);
    }

    /// Whether the load accepted a row of `owner` with `key`.
    pub(crate) fn holds_key(&self, owner: Owner<'_>, key: &[u8]) -> bool {
        self.state.lock().accepted.of(owner).contains(key)
    }

    /// Whether the load accepted a row with `ext_id`.
    pub(crate) fn holds_ext_id(&self, ext_id: &str) -> bool {
        self.state.lock().accepted.ext_ids.contains(ext_id)
    }
}

/// The loads that became visible since a transaction began.
#[derive(Debug, Default)]
pub struct LoadsSeen {
    loads: Mutex<Vec<Arc<LoadKeys>>>,
}

#[derive(Debug, Default)]
struct Lists {
    /// Loads that may still be claimed.
    open: Vec<Weak<LoadKeys>>,
    /// Loads that may be committed and are not visible.
    claimed: Vec<Arc<LoadKeys>>,
    /// Transactions, and loads, that began before a load now open becomes
    /// visible.
    watchers: Vec<Weak<LoadsSeen>>,
    /// Length of `watchers` at which the dead ones are dropped.
    prune_at: usize,
}

/// Fewest watchers worth a pass that drops the dead ones.
const MIN_WATCHERS: usize = 64;

impl Lists {
    fn watch(&mut self) -> Arc<LoadsSeen> {
        if self.watchers.len() >= self.prune_at.max(MIN_WATCHERS) {
            self.watchers.retain(|w| w.strong_count() > 0);
            self.prune_at = self.watchers.len() * 2;
        }
        let seen = Arc::new(LoadsSeen::default());
        self.watchers.push(Arc::downgrade(&seen));
        seen
    }
}

/// The loads of one writer; see the [module documentation](self).
#[derive(Debug, Default)]
pub struct LoadRegistry {
    lists: Mutex<Lists>,
}

/// One load's entry in a [`LoadRegistry`].
///
/// Dropping an entry that was claimed leaves the claim in place: whoever drops
/// it does not know whether the load is committed.
#[derive(Debug)]
pub struct LoadEntry {
    keys: Arc<LoadKeys>,
    /// Loads that became visible since this one was opened.
    seen: Arc<LoadsSeen>,
    registry: Arc<LoadRegistry>,
}

impl LoadEntry {
    /// The load's keys.
    #[must_use]
    pub fn keys(&self) -> &LoadKeys {
        &self.keys
    }

    /// The load is discarded: its keys are free.
    pub fn withdraw(self) {
        self.registry.remove_claim(&self.keys);
    }

    /// The load is visible: from now on the ordinary checks find its rows, and
    /// only a transaction that began before needs its keys.
    pub fn shown(self) {
        let mut lists = self.registry.lists.lock();
        lists.watchers.retain(|watcher| {
            let Some(watcher) = watcher.upgrade() else {
                return false;
            };
            watcher.loads.lock().push(Arc::clone(&self.keys));
            true
        });
        lists.claimed.retain(|load| !Arc::ptr_eq(load, &self.keys));
    }
}

impl LoadRegistry {
    /// Enters a load that is about to check its first rows.
    #[must_use]
    pub fn open(self: &Arc<Self>) -> LoadEntry {
        let keys = Arc::new(LoadKeys::default());
        let mut lists = self.lists.lock();
        lists.open.push(Arc::downgrade(&keys));
        LoadEntry {
            keys,
            seen: lists.watch(),
            registry: Arc::clone(self),
        }
    }

    /// Watches for loads that become visible from now on.
    #[must_use]
    pub fn watch(&self) -> Arc<LoadsSeen> {
        self.lists.lock().watch()
    }

    /// Reserves the keys of `load` until it is shown or withdrawn. The caller
    /// holds the writer's `flush_lock`.
    ///
    /// # Errors
    ///
    /// `UniError::ConstraintConflict` when a commit took one of its keys after
    /// the load checked them, `UniError::SerializationConflict` when one deleted
    /// a vertex that its edges join.
    pub(crate) fn claim(&self, load: &LoadEntry) -> Result<(), UniError> {
        let mut lists = self.lists.lock();
        let state = load.keys.state.lock();
        if let Some((what, by)) = state.taken {
            return Err(refuse_load(what, by));
        }
        let seen = load.seen.loads.lock();
        for other in lists.claimed.iter().chain(seen.iter()) {
            // Never the load itself: it is claimed once, and shown after.
            if let Some(what) = shared_keys(&state.accepted, &other.state.lock().accepted) {
                return Err(key_conflict(what, "bulk load"));
            }
        }
        drop((state, seen));
        lists
            .open
            .retain(|open| open.strong_count() > 0 && !open.ptr_eq(&Arc::downgrade(&load.keys)));
        lists.claimed.push(Arc::clone(&load.keys));
        Ok(())
    }

    /// Refuses the commit of `tx_l0` when a load that its own checks could not
    /// see holds one of its keys, or joins a vertex it deletes. The caller
    /// holds the writer's `flush_lock`.
    ///
    /// # Errors
    ///
    /// `UniError::ConstraintConflict`, `UniError::SerializationConflict`.
    pub(crate) fn check_commit(&self, tx_l0: &L0Buffer) -> Result<(), UniError> {
        let keys = CommitKeys::of(tx_l0);
        if keys.is_empty() {
            return Ok(());
        }
        let lists = self.lists.lock();
        let seen = tx_l0.loads_seen.as_ref().map(|seen| seen.loads.lock());
        for load in lists
            .claimed
            .iter()
            .chain(seen.iter().flat_map(|s| s.iter()))
        {
            if let Some(what) = keys.shared_with(&load.state.lock().accepted) {
                return Err(refuse_transaction(what));
            }
        }
        Ok(())
    }

    /// Tells every open load what the commit of `tx_l0` took. The caller holds
    /// the writer's `flush_lock` and the lock of the buffer `tx_l0` was merged
    /// into, so a probe made now waits and sees the commit.
    pub(crate) fn committed(&self, tx_l0: &L0Buffer) {
        let keys = CommitKeys::of(tx_l0);
        if keys.is_empty() {
            return;
        }
        self.lists.lock().open.retain(|open| {
            let Some(open) = open.upgrade() else {
                return false;
            };
            open.state.lock().committed(&keys);
            true
        });
    }

    fn remove_claim(&self, keys: &Arc<LoadKeys>) {
        self.lists
            .lock()
            .claimed
            .retain(|load| !Arc::ptr_eq(load, keys));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn seen(keys: &[u8]) -> SeenKeys {
        SeenKeys {
            vertices: keys.iter().map(|k| vec![*k]).collect(),
            ..SeenKeys::default()
        }
    }

    fn transaction(registry: &LoadRegistry, key: u8) -> L0Buffer {
        let mut l0 = L0Buffer::new(0, None);
        l0.loads_seen = Some(registry.watch());
        l0.constraint_index
            .insert(vec![key], uni_common::core::id::Vid::from(1));
        l0
    }

    #[test]
    fn a_commit_during_a_batch_check_is_found_when_the_batch_is_accepted() {
        let registry = Arc::new(LoadRegistry::default());
        let load = registry.open();
        load.keys().begin_batch();
        registry.committed(&transaction(&registry, 1));
        load.keys().accept(seen(&[1, 2]));
        assert!(registry.claim(&load).is_err());
    }

    #[test]
    fn a_commit_before_the_batch_or_of_a_refused_batch_does_not_count() {
        let registry = Arc::new(LoadRegistry::default());
        let load = registry.open();
        load.keys().begin_batch();
        registry.committed(&transaction(&registry, 1));
        // The batch is refused: nothing is accepted, and the next one starts.
        load.keys().begin_batch();
        load.keys().accept(seen(&[1, 2]));
        assert!(registry.claim(&load).is_ok());
    }

    #[test]
    fn a_claimed_load_refuses_commits_until_it_is_withdrawn() {
        let registry = Arc::new(LoadRegistry::default());
        let load = registry.open();
        load.keys().accept(seen(&[1]));
        let tx = transaction(&registry, 1);
        assert!(registry.check_commit(&tx).is_ok());
        registry.claim(&load).expect("nothing holds the key");
        // Also a transaction that begins while the load is being published.
        assert!(registry.check_commit(&tx).is_err());
        assert!(registry.check_commit(&transaction(&registry, 1)).is_err());
        assert!(registry.check_commit(&transaction(&registry, 2)).is_ok());
        let other = registry.open();
        other.keys().accept(seen(&[1]));
        assert!(registry.claim(&other).is_err());
        load.withdraw();
        assert!(registry.check_commit(&tx).is_ok());
        assert!(registry.claim(&other).is_ok());
    }

    #[test]
    fn a_shown_load_concerns_only_transactions_begun_before() {
        let registry = Arc::new(LoadRegistry::default());
        let before = transaction(&registry, 1);
        let load = registry.open();
        load.keys().accept(seen(&[1]));
        let weak = Arc::downgrade(&load.keys);
        registry.claim(&load).expect("nothing holds the key");
        load.shown();
        assert!(registry.check_commit(&before).is_err());
        assert!(registry.check_commit(&transaction(&registry, 1)).is_ok());
        assert!(weak.upgrade().is_some());
        drop(before);
        assert!(weak.upgrade().is_none(), "keys kept after the last reader");
    }

    fn joining(vid: u64) -> SeenKeys {
        SeenKeys::default().with_endpoints(HashSet::from([Vid::from(vid)]))
    }

    fn deleting(registry: &LoadRegistry, vid: u64) -> L0Buffer {
        let mut l0 = L0Buffer::new(0, None);
        l0.loads_seen = Some(registry.watch());
        l0.vertex_tombstones.insert(Vid::from(vid));
        l0
    }

    #[test]
    fn a_vertex_deleted_before_or_during_a_batch_check_refuses_the_load() {
        let registry = Arc::new(LoadRegistry::default());
        for during in [false, true] {
            let load = registry.open();
            load.keys().begin_batch();
            if during {
                registry.committed(&deleting(&registry, 1));
            }
            load.keys().accept(joining(1));
            if !during {
                registry.committed(&deleting(&registry, 1));
            }
            assert!(matches!(
                registry.claim(&load),
                Err(UniError::SerializationConflict { .. })
            ));
        }
    }

    #[test]
    fn a_joined_vertex_is_held_against_deletion_until_the_load_is_seen() {
        let registry = Arc::new(LoadRegistry::default());
        let (load, other) = (registry.open(), registry.open());
        load.keys().accept(joining(1));
        other.keys().accept(joining(1));
        let before = deleting(&registry, 1);
        assert!(registry.check_commit(&before).is_ok());
        registry.claim(&load).expect("the vertex is there");
        registry
            .claim(&other)
            .expect("two loads may join one vertex");
        assert!(registry.check_commit(&before).is_err());
        assert!(registry.check_commit(&deleting(&registry, 1)).is_err());
        assert!(registry.check_commit(&deleting(&registry, 2)).is_ok());
        other.withdraw();
        load.shown();
        assert!(registry.check_commit(&before).is_err());
        assert!(registry.check_commit(&deleting(&registry, 1)).is_ok());
    }

    #[test]
    fn dead_watchers_are_dropped() {
        let registry = LoadRegistry::default();
        for _ in 0..10 * MIN_WATCHERS {
            drop(registry.watch());
        }
        assert!(registry.lists.lock().watchers.len() <= MIN_WATCHERS);
    }
}
