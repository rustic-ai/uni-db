// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Keys shared by a bulk load and the commits beside it.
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
//! Every refusal is `UniError::ConstraintConflict`: on a retry the other side
//! is visible, and the ordinary check names the holder.
//!
//! Transactions check and record under the writer's `flush_lock`, and so does a
//! claim; the registry's own lock only guards its lists.

// Rust guideline compliant

use std::collections::HashSet;
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use uni_common::UniError;

use crate::runtime::constraints::{Owner, SeenKeys};
use crate::runtime::l0::L0Buffer;
use crate::runtime::occ::WriteSet;

/// The keys a commit adds, borrowed from its write set or its buffer.
#[derive(Debug)]
struct CommitKeys<'a> {
    vertices: Vec<&'a Vec<u8>>,
    edges: Vec<&'a Vec<u8>>,
    ext_ids: Vec<&'a String>,
}

impl<'a> CommitKeys<'a> {
    fn of_buffer(l0: &'a L0Buffer) -> Self {
        Self {
            vertices: l0.constraint_index.keys().collect(),
            edges: l0.edge_constraint_index.keys().collect(),
            ext_ids: l0.extid_index.keys().collect(),
        }
    }

    fn of_write_set(ws: &'a WriteSet) -> Self {
        Self {
            vertices: ws.vertex_keys.iter().collect(),
            edges: ws.edge_keys.iter().collect(),
            ext_ids: ws.ext_ids.iter().collect(),
        }
    }

    fn is_empty(&self) -> bool {
        self.vertices.is_empty() && self.edges.is_empty() && self.ext_ids.is_empty()
    }

    /// What of these `held` holds too.
    fn shared_with(&self, held: &SeenKeys) -> Option<&'static str> {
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

fn conflict(what: &str, by: &str) -> UniError {
    metrics::counter!("uni_ssi_constraint_conflicts_total").increment(1);
    UniError::ConstraintConflict {
        message: format!("{what} already committed by a concurrent {by}"),
    }
}

#[derive(Debug, Default)]
struct LoadState {
    /// Keys of every row the load accepted.
    accepted: SeenKeys,
    /// Keys committed since the batch now being checked was begun, which its
    /// probe may have missed. `None` while no batch is.
    since_batch: Option<SeenKeys>,
    /// What another commit took of `accepted`, and which kind of commit.
    taken: Option<(&'static str, &'static str)>,
}

impl LoadState {
    fn committed(&mut self, keys: &CommitKeys<'_>) {
        if let Some(what) = keys.shared_with(&self.accepted) {
            self.taken.get_or_insert((what, "transaction"));
        }
        if let Some(since) = &mut self.since_batch {
            keys.add_to(since);
        }
    }
}

/// The keys of one bulk load, known to the writer while the load is open.
///
/// Only validated rows are entered: a load that opted out of validation is
/// compared with nothing.
#[derive(Debug, Default)]
pub struct LoadKeys {
    state: Mutex<LoadState>,
}

impl LoadKeys {
    /// Starts checking a batch. Call before the probe that checks it is made.
    pub fn begin_batch(&self) {
        self.state.lock().since_batch = Some(SeenKeys::default());
    }

    /// Adds the keys of a batch whose rows the load has taken.
    pub fn accept(&self, batch: SeenKeys) {
        let mut state = self.state.lock();
        if let Some(what) = state
            .since_batch
            .take()
            .and_then(|since| shared_keys(&batch, &since))
        {
            state.taken.get_or_insert((what, "commit"));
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
    /// the load checked them.
    pub(crate) fn claim(&self, load: &LoadEntry) -> Result<(), UniError> {
        let mut lists = self.lists.lock();
        let state = load.keys.state.lock();
        if let Some((what, by)) = state.taken {
            return Err(conflict(what, by));
        }
        let seen = load.seen.loads.lock();
        for other in lists.claimed.iter().chain(seen.iter()) {
            // Never the load itself: it is claimed once, and shown after.
            if let Some(what) = shared_keys(&state.accepted, &other.state.lock().accepted) {
                return Err(conflict(what, "bulk load"));
            }
        }
        drop((state, seen));
        lists
            .open
            .retain(|open| open.strong_count() > 0 && !open.ptr_eq(&Arc::downgrade(&load.keys)));
        lists.claimed.push(Arc::clone(&load.keys));
        Ok(())
    }

    /// Refuses the commit of `tx_l0` when a load holds one of its keys that its
    /// own checks could not see. The caller holds the writer's `flush_lock`.
    ///
    /// # Errors
    ///
    /// `UniError::ConstraintConflict`.
    pub(crate) fn check_commit(&self, tx_l0: &L0Buffer) -> Result<(), UniError> {
        let keys = CommitKeys::of_buffer(tx_l0);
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
                return Err(conflict(what, "bulk load"));
            }
        }
        Ok(())
    }

    /// Tells every open load which keys a commit took. The caller holds the
    /// writer's `flush_lock`, and the commit is visible to a probe made now.
    pub(crate) fn committed(&self, write_set: &WriteSet) {
        let keys = CommitKeys::of_write_set(write_set);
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

    fn write_set(key: u8) -> WriteSet {
        WriteSet {
            vertex_keys: HashSet::from([vec![key]]),
            ..WriteSet::default()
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
        registry.committed(&write_set(1));
        load.keys().accept(seen(&[1, 2]));
        assert!(registry.claim(&load).is_err());
    }

    #[test]
    fn a_commit_before_the_batch_or_of_a_refused_batch_does_not_count() {
        let registry = Arc::new(LoadRegistry::default());
        let load = registry.open();
        load.keys().begin_batch();
        registry.committed(&write_set(1));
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

    #[test]
    fn dead_watchers_are_dropped() {
        let registry = LoadRegistry::default();
        for _ in 0..10 * MIN_WATCHERS {
            drop(registry.watch());
        }
        assert!(registry.lists.lock().watchers.len() <= MIN_WATCHERS);
    }
}
