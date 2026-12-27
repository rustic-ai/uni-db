// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Which state of the store a statement reads.
//!
//! A snapshot restore replaces the rows, the labels, the edges and the catalog
//! a handle serves. They live in several places, and a statement asks them one
//! at a time, so it could take rows from before a restore and edges from after
//! it. A rename or drop of a property replaces the rows and the catalog in the
//! same way ([`crate::storage::property_change`]), and "restore" below means
//! either. [`StoreStates`] numbers the states:
//!
//! - A statement takes the number when it begins ([`StoreStates::settled`],
//!   which waits while a restore is replacing the state) and compares it when it
//!   ends ([`SeenState::check`]). If a restore began in between, the statement
//!   fails with [`UniError::StoreRestored`]: the state it began in is gone. This
//!   costs a statement two atomic loads and no lock.
//! - A transaction carries the number it began with
//!   (`L0Buffer::state_seen`), which each statement and the commit compare.
//! - What changes stored tables or the catalog outside the flush lock, a schema
//!   change or the publish of a bulk load, announces itself
//!   ([`StoreStates::begin_change`], [`StoreStates::begin_load`]). It waits for a
//!   running restore; a restore waits for schema changes and refuses while a load
//!   publishes.
//!
//! A restore runs in a task of its own, which goes on without its caller once it
//! replaces the state (`runtime::attended`). One that does not finish, because of
//! an error or a panic, leaves parts of two states. The
//! handle then serves neither: statements fail and its write fence is tripped.
//! The next open completes the restore, or completes or undoes the change of
//! the property.

// Rust guideline compliant

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use tokio::sync::Notify;
use uni_common::UniError;

use crate::lease::WriteFence;

/// What runs now, beside statements.
#[derive(Debug, Default)]
struct Running {
    restore: bool,
    changes: usize,
    loads: usize,
    /// The `restores` count of the manifest a read-only handle reads.
    followed: Option<u64>,
    /// Why no state is whole; see [`Replacing`].
    broken: Option<String>,
}

/// The states of one store as its handles see them; see the [module](self).
#[derive(Debug, Default)]
pub struct StoreStates {
    /// The number of the state, odd while a restore replaces it.
    epoch: AtomicU64,
    /// How often a read-only handle moved to another manifest.
    moves: AtomicU64,
    running: Mutex<Running>,
    /// Notified when anything in `running` ends or the epoch becomes even.
    ended: Notify,
    forget: Forget,
}

/// See [`StoreStates::on_leaving`].
#[derive(Default)]
struct Forget(OnceLock<Box<dyn Fn() + Send + Sync>>);

impl std::fmt::Debug for Forget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Forget")
            .field(&self.0.get().is_some())
            .finish()
    }
}

impl StoreStates {
    /// The first state of a store just opened.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Names what is read now, for a cache that must not outlive it: a value
    /// read under one name is not served under another.
    #[must_use]
    pub fn cache_name(&self) -> (u64, u64) {
        (
            self.epoch.load(Ordering::SeqCst),
            self.moves.load(Ordering::SeqCst),
        )
    }

    /// The state now, without waiting.
    ///
    /// Taken while a restore replaces it, it is one that every later
    /// [`SeenState::check`] refuses.
    #[must_use]
    pub fn seen(self: &Arc<Self>) -> SeenState {
        SeenState {
            epoch: Arc::new(AtomicU64::new(self.epoch.load(Ordering::SeqCst))),
            states: Arc::clone(self),
        }
    }

    /// The state now, once no restore is replacing it.
    ///
    /// # Errors
    ///
    /// [`UniError::WriterFenced`] after a restore that did not finish.
    pub async fn settled(self: &Arc<Self>) -> Result<SeenState, UniError> {
        self.when(|states, running| {
            if let Some(e) = running.unfinished() {
                return Some(Err(e));
            }
            let seen = states.seen();
            (!seen.is_partial()).then_some(Ok(seen))
        })
        .await
    }

    /// Announces a change of the schema or of an index, once no restore runs.
    ///
    /// `seen` is the state of the statement that makes it, if one does. Changes
    /// nest: one running already does not make another wait. A restore waits for
    /// them, so the flush lock must not be held here.
    ///
    /// # Errors
    ///
    /// [`UniError::StoreRestored`] if a restore ran since `seen`;
    /// [`UniError::WriterFenced`] after one that did not finish.
    pub async fn begin_change(
        self: &Arc<Self>,
        seen: Option<&SeenState>,
    ) -> Result<Announced, UniError> {
        self.announce(Kind::Change, seen).await
    }

    /// Announces that a bulk load begun in the state `seen` publishes, once no
    /// restore runs. A restore is refused until the value returned is dropped.
    ///
    /// # Errors
    ///
    /// As [`Self::begin_change`].
    pub async fn begin_load(self: &Arc<Self>, seen: &SeenState) -> Result<Announced, UniError> {
        self.announce(Kind::Load, Some(seen)).await
    }

    async fn announce(
        self: &Arc<Self>,
        kind: Kind,
        seen: Option<&SeenState>,
    ) -> Result<Announced, UniError> {
        self.when(|states, running| {
            if let Some(e) = running.unfinished() {
                return Some(Err(e));
            }
            if running.restore {
                return None;
            }
            // Under the lock a restore must take to begin.
            if let Some(Err(e)) = seen.map(SeenState::compare) {
                return Some(Err(e));
            }
            *running.count(kind) += 1;
            Some(Ok(Announced {
                kind,
                states: Arc::clone(states),
            }))
        })
        .await
    }

    /// Takes the turn of a restore, once no schema change and no other restore
    /// runs. Until it is dropped, neither these nor bulk loads begin.
    ///
    /// Statements go on: they stop at [`RestoreTurn::replace`].
    ///
    /// # Errors
    ///
    /// [`UniError::RestoreBlocked`] while a bulk load publishes;
    /// [`UniError::WriterFenced`] after a restore that did not finish.
    pub async fn begin_restore(self: &Arc<Self>) -> Result<RestoreTurn, UniError> {
        self.when(|states, running| {
            if let Some(e) = running.unfinished() {
                return Some(Err(e));
            }
            if running.loads > 0 {
                return Some(Err(UniError::RestoreBlocked {
                    reason: "a bulk load is publishing".to_string(),
                }));
            }
            if running.restore || running.changes > 0 {
                return None;
            }
            running.restore = true;
            Some(Ok(RestoreTurn {
                states: Arc::clone(states),
            }))
        })
        .await
    }

    /// Tells that a read-only handle reads another manifest from now on, one
    /// that `restores` restores led to. Call it as the cut moves; if
    /// [`Self::leave`] was called then, once the rest has followed.
    pub fn follow(&self, restores: u64) {
        self.moves.fetch_add(1, Ordering::SeqCst);
        let before = self.running.lock().followed.replace(restores);
        if before.is_some_and(|before| before != restores) {
            // From one whole state to the next: nothing in between is served.
            let left = !self.epoch.load(Ordering::SeqCst).is_multiple_of(2);
            let steps = if left { 1 } else { 2 };
            self.epoch.fetch_add(steps, Ordering::SeqCst);
        }
        self.ended.notify_waiters();
    }

    /// Whether a manifest that `restores` restores led to is another state
    /// than the one a read-only handle reads.
    #[must_use]
    pub fn is_other(&self, restores: u64) -> bool {
        let followed = self.running.lock().followed;
        followed.is_some_and(|followed| followed != restores)
    }

    /// Ends the state a read-only handle reads, on its way to one that
    /// [`Self::is_other`]: statements that begin wait for [`Self::follow`].
    ///
    /// Call it as the cut moves, and `follow` without an `await` in between.
    pub fn leave(&self) {
        self.moves.fetch_add(1, Ordering::SeqCst);
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }

    /// Sets what a read-only handle forgets on its way to another state: the
    /// commits it read from the WAL when it opened. The manifest of the other
    /// state covers them, and they are rows of the state it leaves.
    ///
    /// The first call decides.
    pub fn on_leaving(&self, forget: impl Fn() + Send + Sync + 'static) {
        let _ = self.forget.0.set(Box::new(forget));
    }

    /// Runs what [`Self::on_leaving`] set, between `leave` and `follow`.
    pub fn forget_replayed(&self) {
        if let Some(forget) = self.forget.0.get() {
            forget();
        }
    }

    /// Waits until `ready` answers, asking again whenever something ended.
    async fn when<T>(
        self: &Arc<Self>,
        mut ready: impl FnMut(&Arc<Self>, &mut Running) -> Option<T>,
    ) -> T {
        loop {
            let ended = self.ended.notified();
            tokio::pin!(ended);
            // Registered before asking, or an end in between would be missed.
            ended.as_mut().enable();
            let answer = ready(self, &mut self.running.lock());
            if let Some(answer) = answer {
                return answer;
            }
            ended.await;
        }
    }
}

impl Running {
    fn unfinished(&self) -> Option<UniError> {
        let reason = self.broken.clone()?;
        Some(UniError::WriterFenced { reason })
    }

    fn count(&mut self, kind: Kind) -> &mut usize {
        match kind {
            Kind::Change => &mut self.changes,
            Kind::Load => &mut self.loads,
        }
    }
}

/// The state a statement, a transaction or a load began in.
///
/// Clones share it.
#[derive(Clone, Debug)]
pub struct SeenState {
    states: Arc<StoreStates>,
    epoch: Arc<AtomicU64>,
}

impl SeenState {
    /// Fails once the state is not the one served any more.
    ///
    /// # Errors
    ///
    /// [`UniError::StoreRestored`], or [`UniError::WriterFenced`] after a
    /// restore that did not finish.
    pub fn check(&self) -> Result<(), UniError> {
        self.compare().map_err(|moved| {
            let unfinished = self.states.running.lock().unfinished();
            unfinished.unwrap_or(moved)
        })
    }

    /// Takes the state served now for the one it began in: the statement that
    /// restored it goes on in it.
    pub fn catch_up(&self) {
        let now = self.states.epoch.load(Ordering::SeqCst);
        self.epoch.store(now, Ordering::SeqCst);
    }

    /// [`Self::check`] without the lock of [`StoreStates::running`].
    fn compare(&self) -> Result<(), UniError> {
        let now = self.states.epoch.load(Ordering::SeqCst);
        if !self.is_partial() && now == self.epoch.load(Ordering::SeqCst) {
            return Ok(());
        }
        Err(UniError::StoreRestored)
    }

    fn is_partial(&self) -> bool {
        !self.epoch.load(Ordering::SeqCst).is_multiple_of(2)
    }
}

#[derive(Clone, Copy, Debug)]
enum Kind {
    Change,
    Load,
}

/// A running schema change or bulk publish; it ends when this is dropped.
#[derive(Debug)]
#[must_use = "the change is announced only while this is held"]
pub struct Announced {
    kind: Kind,
    states: Arc<StoreStates>,
}

impl Drop for Announced {
    fn drop(&mut self) {
        *self.states.running.lock().count(self.kind) -= 1;
        self.states.ended.notify_waiters();
    }
}

/// The turn of a restore, before it replaces anything; see
/// [`StoreStates::begin_restore`].
#[derive(Debug)]
#[must_use = "the restore has its turn only while this is held"]
pub struct RestoreTurn {
    states: Arc<StoreStates>,
}

impl RestoreTurn {
    /// Starts to replace the state: statements that began before will fail, and
    /// those that begin wait for [`Replacing::finish`].
    ///
    /// Without that call the state stays unusable, and `fence` is tripped with
    /// `what`, which names what replaces it ("restore of snapshot ..").
    pub fn replace<'a>(&'a self, fence: &'a WriteFence, what: &'a str) -> Replacing<'a> {
        self.states.epoch.fetch_add(1, Ordering::SeqCst);
        Replacing {
            states: &self.states,
            fence,
            what,
            failure: None,
            finished: false,
        }
    }
}

impl Drop for RestoreTurn {
    fn drop(&mut self) {
        self.states.running.lock().restore = false;
        self.states.ended.notify_waiters();
    }
}

/// A restore between two states; see [`RestoreTurn::replace`].
#[derive(Debug)]
#[must_use = "dropping it leaves the handle without a state to serve"]
pub struct Replacing<'a> {
    states: &'a Arc<StoreStates>,
    fence: &'a WriteFence,
    what: &'a str,
    failure: Option<String>,
    finished: bool,
}

impl Replacing<'_> {
    /// Serves the new state: everything of it is in place.
    pub fn finish(mut self) {
        self.finished = true;
        self.states.epoch.fetch_add(1, Ordering::SeqCst);
        self.states.ended.notify_waiters();
    }

    /// Gives up, for `error`.
    pub fn fail(mut self, error: &anyhow::Error) {
        self.failure = Some(error.to_string());
    }
}

impl Drop for Replacing<'_> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let cause = self
            .failure
            .take()
            .unwrap_or_else(|| "it was cut short".to_string());
        let reason = format!(
            "{} failed part way ({cause}); reopen the database to complete it",
            self.what
        );
        self.fence.trip(reason.clone());
        self.states.running.lock().broken = Some(reason);
        self.states.ended.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Whether `future` is still waiting after one poll.
    async fn waits(future: impl Future) -> bool {
        tokio::select! {
            biased;
            _ = future => false,
            () = std::future::ready(()) => true,
        }
    }

    #[tokio::test]
    async fn what_began_before_a_restore_fails_and_what_begins_after_does_not() {
        let states = StoreStates::new();
        let fence = WriteFence::new();
        let before = states.settled().await.unwrap();
        let turn = states.begin_restore().await.unwrap();
        before.check().expect("nothing is replaced yet");

        let replacing = turn.replace(&fence, "s");
        assert!(matches!(before.check(), Err(UniError::StoreRestored)));
        let during = states.seen();
        assert!(matches!(during.check(), Err(UniError::StoreRestored)));
        assert!(waits(states.settled()).await);
        replacing.finish();
        drop(turn);

        for old in [&before, &during] {
            assert!(matches!(old.check(), Err(UniError::StoreRestored)));
        }
        states.settled().await.unwrap().check().unwrap();
        before.catch_up();
        before.check().expect("it goes on in the new state");
        fence.check().unwrap();
    }

    #[tokio::test]
    async fn a_waiting_statement_is_woken_by_the_end_of_the_restore() {
        let states = StoreStates::new();
        let fence = WriteFence::new();
        let turn = states.begin_restore().await.unwrap();
        let replacing = turn.replace(&fence, "s");
        let waiting = {
            let states = Arc::clone(&states);
            tokio::spawn(async move { states.settled().await })
        };
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        replacing.finish();
        waiting.await.unwrap().unwrap().check().unwrap();
    }

    #[tokio::test]
    async fn a_restore_waits_for_changes_and_they_for_it() {
        let states = StoreStates::new();
        let seen = states.seen();
        let outer = states.begin_change(None).await.unwrap();
        assert!(waits(states.begin_restore()).await);
        let inner = states.begin_change(Some(&seen)).await.unwrap();
        drop(outer);
        assert!(waits(states.begin_restore()).await);
        drop(inner);

        let turn = states.begin_restore().await.unwrap();
        assert!(waits(states.begin_restore()).await);
        assert!(waits(states.begin_change(None)).await);
        assert!(waits(states.begin_load(&seen)).await);
        turn.replace(&WriteFence::new(), "s").finish();
        drop(turn);
        drop(states.begin_change(None).await.unwrap());
        for refused in [
            states.begin_change(Some(&seen)).await,
            states.begin_load(&seen).await,
        ] {
            assert!(matches!(refused, Err(UniError::StoreRestored)));
        }
    }

    #[tokio::test]
    async fn a_restore_is_refused_while_a_load_publishes() {
        let states = StoreStates::new();
        let load = states.begin_load(&states.seen()).await.unwrap();
        let refused = states.begin_restore().await;
        assert!(matches!(refused, Err(UniError::RestoreBlocked { .. })));
        drop(load);
        drop(states.begin_restore().await.unwrap());
    }

    #[tokio::test]
    async fn a_restore_that_does_not_finish_leaves_no_state() {
        for failure in [None, Some(anyhow::anyhow!("disk full"))] {
            let states = StoreStates::new();
            let fence = WriteFence::new();
            let before = states.seen();
            let turn = states.begin_restore().await.unwrap();
            let replacing = turn.replace(&fence, "restore of snapshot s");
            match &failure {
                Some(e) => replacing.fail(e),
                None => drop(replacing),
            }
            drop(turn);

            assert!(fence.is_tripped());
            let refusals = [
                before.check().err(),
                states.settled().await.err(),
                states.begin_change(None).await.err(),
                states.begin_restore().await.err(),
            ];
            for refusal in refusals {
                let Some(UniError::WriterFenced { reason }) = refusal else {
                    panic!("{refusal:?}");
                };
                assert!(reason.contains("restore of snapshot s"), "{reason}");
            }
        }
    }

    #[test]
    fn a_read_only_handle_moves_states_only_across_a_restore() {
        let states = StoreStates::new();
        states.follow(3);
        let seen = states.seen();
        let name = states.cache_name();
        states.follow(3);
        seen.check().expect("a later flush is the same history");
        assert_ne!(states.cache_name(), name);
        assert!(!states.is_other(3));
        assert!(states.is_other(4));
        states.follow(4);
        assert!(matches!(seen.check(), Err(UniError::StoreRestored)));
        states.seen().check().unwrap();
    }

    /// Between two states a read-only handle forgets what belongs to the first,
    /// and what begins meanwhile waits for the second.
    #[tokio::test]
    async fn a_read_only_handle_is_in_no_state_while_it_moves() {
        let states = StoreStates::new();
        states.follow(3);
        let forgot = Arc::new(AtomicU64::new(0));
        let count = Arc::clone(&forgot);
        states.on_leaving(move || {
            count.fetch_add(1, Ordering::SeqCst);
        });
        let seen = states.seen();
        states.leave();
        assert!(matches!(seen.check(), Err(UniError::StoreRestored)));
        assert!(waits(states.settled()).await);
        states.forget_replayed();
        states.follow(4);
        assert_eq!(forgot.load(Ordering::SeqCst), 1);
        states.settled().await.unwrap().check().unwrap();
        assert!(matches!(seen.check(), Err(UniError::StoreRestored)));
    }
}
