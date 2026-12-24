// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a commit must not share with a commit or a bulk load it never saw.
//!
//! # Keys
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
//! # Vertices
//!
//! A vertex that an edge of the load joins is held the same way against a commit
//! that deletes it: the delete sees no edge, and the load's edge would be left
//! without its vertex.
//!
//! Between two transactions [`Ends`] does this. Conflict detection does not: an
//! edge does not write its vertices, and that a deleted vertex had no edge is
//! not part of what a transaction is recorded to have read. `DELETE` must fail
//! for a vertex with relationships, and `DETACH DELETE` removes those it finds,
//! so either is refused when the vertex got an edge that the transaction did
//! not see. In the other order the edge is refused. An edge the transaction
//! deletes itself is one it saw.
//!
//! # Refusals
//!
//! A refusal is `UniError::ConstraintConflict` for a key and
//! `UniError::SerializationConflict` for a vertex: on a retry the other side is
//! visible, and the ordinary check answers.
//!
//! Transactions check and record under the writer's `flush_lock`, and so does a
//! claim; the registry's own lock only guards its lists.

// Rust guideline compliant

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use uni_common::UniError;
use uni_common::core::id::{Eid, Vid};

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

/// The loads that became visible since a transaction began, and when that was.
#[derive(Debug, Default)]
pub struct LoadsSeen {
    loads: Mutex<Vec<Arc<LoadKeys>>>,
    /// The last commit in [`Ends`] when a transaction began; `None` for a load,
    /// which is told of commits through its [`LoadKeys`].
    since: Option<u64>,
}

/// Edge ends, and deleted vertices, above which a pass that dropped the old
/// ones forgets the rest too: about 100 MB each.
const MAX_ENDS: usize = 1 << 21;

/// Fewest entries worth a pass that drops the old ones.
const MIN_ENDS: usize = 1024;

/// The vertices that recent commits joined with a new edge or deleted.
///
/// Holds what a transaction that is still open may have missed, so nothing
/// while no other one is. Beyond [`MAX_ENDS`] it forgets, and a transaction
/// begun before then is refused if it would have to know.
#[derive(Debug)]
struct Ends {
    /// Commits entered so far.
    commits: u64,
    /// The commit that added an edge, for each of its ends.
    joined: BTreeMap<(Vid, Eid), u64>,
    /// The commit that deleted a vertex.
    deleted: HashMap<Vid, u64>,
    /// Commits up to these may be missing from `joined` and `deleted`.
    joined_after: u64,
    deleted_after: u64,
    /// Number of entries at which the old ones are dropped.
    prune_at: usize,
    max: usize,
    /// Entries and watchers looked at, for tests of the cost.
    #[cfg(test)]
    visited: std::cell::Cell<usize>,
}

impl Default for Ends {
    fn default() -> Self {
        Self {
            commits: 0,
            joined: BTreeMap::new(),
            deleted: HashMap::new(),
            joined_after: 0,
            deleted_after: 0,
            prune_at: MIN_ENDS,
            max: MAX_ENDS,
            #[cfg(test)]
            visited: std::cell::Cell::new(0),
        }
    }
}

impl Ends {
    #[cfg(test)]
    fn visit(&self, n: usize) {
        self.visited.set(self.visited.get() + n);
    }

    #[cfg(not(test))]
    fn visit(&self, _n: usize) {}

    fn is_empty(&self) -> bool {
        self.joined.is_empty() && self.deleted.is_empty()
    }

    /// Refuses `tx_l0`, begun after commit `since`, when it deletes a vertex
    /// that got an edge it does not know, or has an edge to a vertex deleted
    /// meanwhile.
    fn check(&self, tx_l0: &L0Buffer, since: u64) -> Result<(), UniError> {
        const TOO_MANY: &str = "too much was committed since this transaction began to rule out \
                                a conflict between an edge and the deletion of its vertex";
        if !tx_l0.vertex_tombstones.is_empty() {
            if since < self.joined_after {
                return Err(vertex_conflict(TOO_MANY));
            }
            if !self.joined.is_empty() {
                for vid in &tx_l0.vertex_tombstones {
                    self.visit(1);
                    let edges = (*vid, Eid::new(0))..=(*vid, Eid::new(u64::MAX));
                    for ((_, eid), commit) in self.joined.range(edges) {
                        self.visit(1);
                        if *commit > since && !tx_l0.tombstones.contains_key(eid) {
                            return Err(vertex_conflict(
                                "a vertex this transaction deletes was given a relationship by a \
                                 concurrent transaction",
                            ));
                        }
                    }
                }
            }
        }
        if (since < self.deleted_after || !self.deleted.is_empty())
            && !tx_l0.edge_endpoints.is_empty()
        {
            for (eid, (src, dst, _)) in &tx_l0.edge_endpoints {
                self.visit(1);
                if tx_l0.tombstones.contains_key(eid) {
                    continue;
                }
                if since < self.deleted_after {
                    return Err(vertex_conflict(TOO_MANY));
                }
                if [src, dst]
                    .iter()
                    .any(|vid| self.deleted.get(vid).is_some_and(|c| *c > since))
                {
                    return Err(vertex_conflict(
                        "a vertex that an edge of this transaction joins was deleted by a \
                         concurrent transaction",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Enters the commit of `tx_l0`. The oldest other open transaction began
    /// after commit `oldest`; `None` when there is no other.
    fn committed(&mut self, tx_l0: &L0Buffer, oldest: Option<u64>) {
        let Some(oldest) = oldest else {
            self.joined = BTreeMap::new();
            self.deleted = HashMap::new();
            self.prune_at = MIN_ENDS;
            return;
        };
        self.commits += 1;
        if !self.joined.is_empty() {
            self.visit(tx_l0.tombstones.len());
            for edge in tx_l0.tombstones.values() {
                self.joined.remove(&(edge.src_vid, edge.eid));
                self.joined.remove(&(edge.dst_vid, edge.eid));
            }
        }
        for eid in &tx_l0.created_edges {
            self.visit(1);
            let Some((src, dst, _)) = tx_l0.edge_endpoints.get(eid) else {
                continue;
            };
            if tx_l0.tombstones.contains_key(eid) {
                continue;
            }
            for vid in [src, dst] {
                // Nobody can delete a vertex of this commit without seeing its
                // edges.
                if !tx_l0.created_vertices.contains(vid) {
                    self.joined.insert((*vid, *eid), self.commits);
                }
            }
        }
        self.visit(tx_l0.vertex_tombstones.len());
        self.deleted.extend(
            tx_l0
                .vertex_tombstones
                .iter()
                .map(|vid| (*vid, self.commits)),
        );
        if self.joined.len() + self.deleted.len() > self.prune_at {
            self.visit(self.joined.len() + self.deleted.len());
            self.joined.retain(|_, commit| *commit > oldest);
            self.deleted.retain(|_, commit| *commit > oldest);
            if self.joined.len() > self.max {
                self.joined = BTreeMap::new();
                self.joined_after = self.commits;
            }
            if self.deleted.len() > self.max {
                self.deleted = HashMap::new();
                self.deleted_after = self.commits;
            }
            self.prune_at = (2 * (self.joined.len() + self.deleted.len())).max(MIN_ENDS);
        }
    }
}

#[derive(Debug, Default)]
struct Lists {
    /// Loads that may still be claimed.
    open: Vec<Weak<LoadKeys>>,
    /// Loads that may be committed and are not visible.
    claimed: Vec<Arc<LoadKeys>>,
    /// Transactions, and loads, that are open.
    watchers: Vec<Weak<LoadsSeen>>,
    /// Length of `watchers` at which the dead ones are dropped.
    prune_at: usize,
    /// The vertices of recent commits.
    ends: Ends,
}

/// Fewest watchers worth a pass that drops the dead ones.
const MIN_WATCHERS: usize = 64;

impl Lists {
    fn watch(&mut self, since: Option<u64>) -> Arc<LoadsSeen> {
        if self.watchers.len() >= self.prune_at.max(MIN_WATCHERS) {
            self.watchers.retain(|w| w.strong_count() > 0);
            self.prune_at = self.watchers.len() * 2;
        }
        let seen = Arc::new(LoadsSeen {
            since,
            ..LoadsSeen::default()
        });
        self.watchers.push(Arc::downgrade(&seen));
        seen
    }

    /// Enters the vertices of the commit of `tx_l0`.
    fn enter_ends(&mut self, tx_l0: &L0Buffer) {
        let concerned = !tx_l0.created_edges.is_empty()
            || !tx_l0.vertex_tombstones.is_empty()
            || !self.ends.is_empty();
        if !concerned {
            return;
        }
        self.ends.visit(self.watchers.len());
        // Every watcher is dropped once, so a commit pays for those now open.
        let own = tx_l0.loads_seen.as_ref().map(Arc::downgrade);
        let mut oldest: Option<u64> = None;
        self.watchers.retain(|watcher| {
            let Some(open) = watcher.upgrade() else {
                return false;
            };
            if !own.as_ref().is_some_and(|own| own.ptr_eq(watcher)) {
                oldest = oldest.into_iter().chain(open.since).min();
            }
            true
        });
        self.ends.committed(tx_l0, oldest);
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
            seen: lists.watch(None),
            registry: Arc::clone(self),
        }
    }

    /// Watches for loads that become visible, and commits, from now on. Call
    /// before the snapshot of the transaction is taken: what falls in between
    /// is then checked needlessly, not missed.
    #[must_use]
    pub fn watch(&self) -> Arc<LoadsSeen> {
        let mut lists = self.lists.lock();
        let since = lists.ends.commits;
        lists.watch(Some(since))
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
    /// see holds one of its keys, or joins a vertex it deletes, and when a
    /// commit it did not see joins such a vertex or deleted one that its edges
    /// join. The caller holds the writer's `flush_lock`.
    ///
    /// # Errors
    ///
    /// `UniError::ConstraintConflict`, `UniError::SerializationConflict`.
    pub(crate) fn check_commit(&self, tx_l0: &L0Buffer) -> Result<(), UniError> {
        let keys = CommitKeys::of(tx_l0);
        let lists = self.lists.lock();
        if let Some(since) = tx_l0.loads_seen.as_ref().and_then(|seen| seen.since) {
            lists.ends.check(tx_l0, since)?;
        }
        if keys.is_empty() {
            return Ok(());
        }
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

    /// Tells every open load and transaction what the commit of `tx_l0` took. The caller holds
    /// the writer's `flush_lock` and the lock of the buffer `tx_l0` was merged
    /// into, so a probe made now waits and sees the commit.
    pub(crate) fn committed(&self, tx_l0: &L0Buffer) {
        let mut lists = self.lists.lock();
        lists.enter_ends(tx_l0);
        let keys = CommitKeys::of(tx_l0);
        if keys.is_empty() {
            return;
        }
        lists.open.retain(|open| {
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

    /// A transaction on `registry` with new edges, each its own id, between
    /// the given vertices.
    fn edges(registry: &LoadRegistry, ends: impl IntoIterator<Item = (u64, u64, u64)>) -> L0Buffer {
        let mut l0 = L0Buffer::new(0, None);
        l0.loads_seen = Some(registry.watch());
        for (eid, src, dst) in ends {
            let (src, dst) = (Vid::from(src), Vid::from(dst));
            l0.insert_edge(src, dst, 1, Eid::from(eid), Default::default(), None)
                .expect("the vertices are there");
        }
        l0
    }

    fn entries(registry: &LoadRegistry) -> usize {
        let lists = registry.lists.lock();
        lists.ends.joined.len() + lists.ends.deleted.len()
    }

    /// Entries looked at since the last call.
    fn visited(registry: &LoadRegistry) -> usize {
        registry.lists.lock().ends.visited.take()
    }

    #[test]
    fn an_edge_and_the_deletion_of_its_vertex_exclude_each_other() {
        let registry = LoadRegistry::default();
        let (delete, other) = (deleting(&registry, 1), deleting(&registry, 3));
        let edge = edges(&registry, [(7, 1, 2)]);
        assert!(registry.check_commit(&edge).is_ok());
        registry.committed(&edge);
        drop(edge);
        let refused = registry.check_commit(&delete);
        assert!(matches!(
            refused,
            Err(UniError::SerializationConflict { .. })
        ));
        assert!(registry.check_commit(&other).is_ok());
        // One begun now sees the edge.
        let mut late = deleting(&registry, 1);
        assert!(registry.check_commit(&late).is_ok());

        let edge = edges(&registry, [(8, 1, 2)]);
        // It takes along the first edge, and does not know the second.
        late.delete_edge(Eid::from(7), Vid::from(1), Vid::from(2), 1)
            .expect("deletable");
        registry.committed(&late);
        assert!(registry.check_commit(&edge).is_err());
        assert!(
            registry
                .check_commit(&edges(&registry, [(9, 1, 2)]))
                .is_ok()
        );
        // The first edge is gone, so the delete that never saw it may commit.
        assert!(registry.check_commit(&delete).is_ok());
    }

    #[test]
    fn a_commit_beside_no_other_transaction_leaves_nothing() {
        let registry = LoadRegistry::default();
        for n in 0..100_u64 {
            let edge = edges(&registry, (0..100).map(|i| (n * 100 + i, i, i + 1)));
            registry.check_commit(&edge).expect("nothing is open");
            registry.committed(&edge);
        }
        assert_eq!(entries(&registry), 0);
        // Its own watcher, and that of the transaction before it: not the
        // edges.
        assert!(visited(&registry) <= 200);

        // What an open transaction needed goes with the next commit after it.
        let open = deleting(&registry, 1);
        registry.committed(&edges(&registry, [(1, 1, 2)]));
        assert_eq!(entries(&registry), 2);
        drop(open);
        registry.committed(&L0Buffer::new(0, None));
        assert_eq!(entries(&registry), 0);
    }

    #[test]
    fn a_commit_pays_for_its_own_edges_and_the_open_transactions() {
        let registry = LoadRegistry::default();
        let open: Vec<_> = (0..10).map(|_| registry.watch()).collect();
        visited(&registry);
        let mut most = 0;
        for n in 0..1000_u64 {
            let edge = edges(&registry, (0..10).map(|i| (n * 10 + i, i, i + 1)));
            registry.check_commit(&edge).expect("no deletion");
            registry.committed(&edge);
            most = most.max(entries(&registry));
        }
        // 10 edges and at most 12 watchers a commit, and the passes that found
        // nothing to drop, each at twice the size of the one before.
        assert!(visited(&registry) < 1000 * (10 + 12) + 2 * 20_000);
        assert_eq!(most, 20_000);

        // A vertex-only commit looks at no edge while nothing is kept.
        drop(open);
        registry.committed(&L0Buffer::new(0, None));
        visited(&registry);
        let mut vertex = L0Buffer::new(0, None);
        vertex.loads_seen = Some(registry.watch());
        vertex.insert_vertex(Vid::from(1), Default::default());
        registry.check_commit(&vertex).expect("no conflict");
        registry.committed(&vertex);
        assert_eq!(visited(&registry), 0);
    }

    #[test]
    fn what_no_open_transaction_needs_is_dropped() {
        let registry = LoadRegistry::default();
        let mut open = registry.watch();
        for n in 0..100_000_u64 {
            registry.committed(&edges(&registry, [(n, n, n + 1)]));
            // One transaction is always open, none for long.
            let next = registry.watch();
            open = next;
        }
        assert!(entries(&registry) <= MIN_ENDS + 2);
        drop(open);
    }

    #[test]
    fn a_transaction_older_than_what_is_kept_is_refused() {
        let registry = LoadRegistry::default();
        registry.lists.lock().ends.max = 2000;
        let delete = deleting(&registry, 1_000_000);
        let edge = edges(&registry, [(1_000_000, 1_000_000, 1_000_001)]);
        registry.committed(&edges(&registry, (0..1001).map(|n| (n, n, n + 1))));
        assert_eq!(entries(&registry), 0);
        assert!(registry.check_commit(&delete).is_err());
        // Only deletions are missing from what an edge asks for.
        assert!(registry.check_commit(&edge).is_ok());
        assert!(registry.check_commit(&deleting(&registry, 5)).is_ok());

        let mut many = L0Buffer::new(0, None);
        many.vertex_tombstones.extend((0..2001).map(Vid::from));
        registry.committed(&many);
        assert!(registry.check_commit(&edge).is_err());
        assert!(
            registry
                .check_commit(&edges(&registry, [(1, 1, 2)]))
                .is_ok()
        );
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
