// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The gate every statement of a transaction passes through.
//!
//! A transaction ends by consuming its `Transaction`, but handles prepared in
//! it live on, on other tasks too. [`TxGate`] holds the state all of them
//! share: whether the transaction still takes statements, how many are running,
//! its private buffer and its row locks. A handle reaches the buffer only
//! through the [`Statement`] permit [`TxGate::enter`] returns, so a new kind of
//! handle cannot skip the checks.
//!
//! Invariants:
//!
//! - A statement that returns `Ok` is in the buffer the commit writes: a commit
//!   waits for the running statements, and refuses new ones, before it reads
//!   the buffer. A statement the transaction ended under returns
//!   [`UniError::TransactionAlreadyCompleted`], whatever it computed.
//! - No half-applied statement is committed. A failed Cypher statement makes
//!   the transaction rollback-only; so does a Locy program that failed, or any
//!   statement whose future was dropped, once it had written.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use tokio_util::sync::CancellationToken;
use uni_common::{Result, UniError, Value};
use uni_query::QueryCursor;
use uni_store::runtime::l0::L0Buffer;
use uni_store::runtime::{SnapshotView, TxIdReservoir};

use crate::api::UniInner;
use crate::api::statement::TxView;
use crate::api::statement_stack::stack_for;

/// Longest wait for one `FOR UPDATE` row lock.
///
/// Bounded so a deadlock surfaces as a retriable [`UniError::LockTimeout`]
/// rather than hanging the transaction.
const ROW_LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether `cypher` is worth parsing for a `FOR UPDATE` hint; the parsed
/// statement decides.
///
/// Matching `"for update"` itself missed the hint with other whitespace or a
/// comment between the two words, and the lock was silently not taken.
fn may_lock_for_update(cypher: &str) -> bool {
    cypher.to_ascii_lowercase().contains("update")
}

/// Whether a transaction takes statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Open,
    /// A commit is waiting for the running statements, or writing.
    Committing,
    /// Committed, rolled back or dropped.
    Ended,
}

#[derive(Debug)]
struct GateState {
    phase: Phase,
    /// A statement failed: only a rollback is accepted.
    rollback_only: bool,
    /// Statements holding a [`Statement`] permit.
    running: usize,
}

/// `FOR UPDATE` locks held until the transaction ends.
///
/// Only populated when `UniConfig::ssi_enabled` is `true`.
#[derive(Default)]
struct RowLocks {
    guards: Vec<tokio::sync::OwnedMutexGuard<()>>,
    /// Keys of `guards`, so a repeated match does not deadlock on itself.
    held: HashSet<Vec<u8>>,
}

/// The state a transaction shares with every handle prepared in it.
pub(crate) struct TxGate {
    db: Arc<UniInner>,
    id: String,
    deadline: Option<Instant>,
    cancellation: CancellationToken,
    l0: Arc<RwLock<L0Buffer>>,
    id_reservoir: Arc<TxIdReservoir>,
    /// The transaction's snapshot slot, read live by each statement: a `FOR
    /// UPDATE` re-pins it and the end of the transaction empties it.
    snapshot: Arc<Mutex<Option<SnapshotView>>>,
    state: Mutex<GateState>,
    /// Notified when `running` returns to zero.
    idle: tokio::sync::Notify,
    locks: Mutex<RowLocks>,
}

impl std::fmt::Debug for TxGate {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TxGate")
            .field("id", &self.id)
            .field("state", &*self.state.lock())
            .finish_non_exhaustive()
    }
}

impl TxGate {
    pub(crate) fn new(
        db: Arc<UniInner>,
        id: String,
        deadline: Option<Instant>,
        cancellation: CancellationToken,
        l0: Arc<RwLock<L0Buffer>>,
        id_reservoir: Arc<TxIdReservoir>,
        snapshot: Arc<Mutex<Option<SnapshotView>>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            db,
            id,
            deadline,
            cancellation,
            l0,
            id_reservoir,
            snapshot,
            state: Mutex::new(GateState {
                phase: Phase::Open,
                rollback_only: false,
                running: 0,
            }),
            idle: tokio::sync::Notify::new(),
            locks: Mutex::default(),
        })
    }

    /// Refuse a statement the transaction can no longer take.
    ///
    /// # Errors
    ///
    /// [`UniError::TransactionAlreadyCompleted`] once the transaction ended or
    /// is committing, [`UniError::TransactionRollbackOnly`] after a failed
    /// statement ([`UniError::StoreRestored`] if a restore or the change of a
    /// property replaced the state it began in),
    /// [`UniError::TransactionExpired`] past its deadline.
    pub(crate) fn check(&self) -> Result<()> {
        self.check_state(&self.state.lock())
    }

    fn check_state(&self, state: &GateState) -> Result<()> {
        if state.phase != Phase::Open {
            return Err(UniError::TransactionAlreadyCompleted);
        }
        if state.rollback_only {
            return Err(self.rollback_only());
        }
        if self.deadline.is_some_and(|at| Instant::now() > at) {
            return Err(UniError::TransactionExpired {
                tx_id: self.id.clone(),
                hint: "Transaction exceeded its timeout. All operations are rejected. The transaction will auto-rollback on drop.",
            });
        }
        Ok(())
    }

    /// Start a statement; see the module documentation.
    ///
    /// # Errors
    ///
    /// As [`Self::check`].
    pub(crate) fn enter(self: &Arc<Self>) -> Result<Statement> {
        let mut state = self.state.lock();
        self.check_state(&state)?;
        state.running += 1;
        drop(state);
        Ok(Statement {
            gate: Arc::clone(self),
            before: self.write_mark(),
            finished: false,
        })
    }

    /// Run `body` as one statement of the transaction.
    ///
    /// # Errors
    ///
    /// As [`Self::check`], and `body`'s own error, which makes the transaction
    /// rollback-only.
    pub(crate) async fn run<T>(
        self: &Arc<Self>,
        body: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let statement = self.enter()?;
        let result = body.await;
        statement.finish(result)
    }

    /// Run a Locy program as [`Self::run`] runs a statement; see
    /// [`Statement::finish_program`].
    ///
    /// # Errors
    ///
    /// As [`Self::run`].
    pub(crate) async fn run_program<T>(
        self: &Arc<Self>,
        body: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let statement = self.enter()?;
        let result = body.await;
        statement.finish_program(result)
    }

    /// Changes whenever the transaction's buffer is written.
    fn write_mark(&self) -> (u64, usize) {
        let l0 = self.l0.read();
        (l0.current_version, l0.mutation_count)
    }

    /// Stop taking statements and wait for the running ones, before a commit
    /// reads the buffer.
    ///
    /// Bounded by `timeout`: a caller can hold a statement's future without
    /// polling it, which would otherwise block the commit for good.
    ///
    /// # Errors
    ///
    /// As [`Self::check`], [`UniError::TransactionRollbackOnly`] when a
    /// statement waited for failed, and [`UniError::CommitTimeout`] when one
    /// did not end in time (nothing is committed).
    pub(crate) async fn begin_commit(&self, timeout: Duration) -> Result<()> {
        {
            let mut state = self.state.lock();
            self.check_state(&state)?;
            state.phase = Phase::Committing;
        }
        let drained = async {
            loop {
                // Registered before the check, so a statement ending between
                // the two is not missed.
                let idle = self.idle.notified();
                tokio::pin!(idle);
                idle.as_mut().enable();
                if self.state.lock().running == 0 {
                    return;
                }
                idle.await;
            }
        };
        if tokio::time::timeout(timeout, drained).await.is_err() {
            return Err(UniError::CommitTimeout {
                tx_id: self.id.clone(),
                hint: "A prepared statement of this transaction was still running. Nothing was committed.",
            });
        }
        if self.state.lock().rollback_only {
            return Err(self.rollback_only());
        }
        Ok(())
    }

    /// Why only a rollback is left after a failed statement: whatever failed,
    /// a transaction whose state of the store was replaced is to be begun
    /// again, which is what its next statement or commit says without one.
    fn rollback_only(&self) -> UniError {
        let replaced = self.l0.read().state_seen.as_ref().map(|seen| seen.check());
        match replaced {
            Some(Err(replaced)) => replaced,
            _ => UniError::TransactionRollbackOnly,
        }
    }

    /// End the transaction; `false` when it had already ended.
    ///
    /// Statements still running (none, after a commit) are cancelled and
    /// return [`UniError::TransactionAlreadyCompleted`].
    pub(crate) fn end(&self) -> bool {
        let running = {
            let mut state = self.state.lock();
            if state.phase == Phase::Ended {
                return false;
            }
            state.phase = Phase::Ended;
            state.running
        };
        if running > 0 {
            self.cancellation.cancel();
        }
        true
    }

    /// Whether the transaction committed, rolled back or was dropped.
    pub(crate) fn has_ended(&self) -> bool {
        self.state.lock().phase == Phase::Ended
    }

    /// Release the `FOR UPDATE` locks and prune their entries from the
    /// writer's lock map, which otherwise grows once per distinct locked key.
    ///
    /// Call after [`Self::end`], which stops a statement still waiting for a
    /// lock from adding it.
    pub(crate) fn release_row_locks(&self) {
        // The guards drop first, so an entry's `Arc` count reflects only the
        // map when it is pruned.
        let RowLocks { guards, held } = std::mem::take(&mut *self.locks.lock());
        drop(guards);
        if !held.is_empty()
            && let Some(writer) = self.db.writer.as_ref()
        {
            writer.release_for_update_locks(&held.into_iter().collect::<Vec<_>>());
        }
    }

    /// Take the row locks a statement's `FOR UPDATE` asks for, held until the
    /// transaction ends.
    ///
    /// Only single keyed-node matches are locked (the read-modify-write case);
    /// other `FOR UPDATE` patterns log a warning. Without SSI there are no row
    /// locks, and the hint logs a warning.
    ///
    /// # Errors
    ///
    /// [`UniError::LockTimeout`] (retriable) when a lock is not acquired
    /// within the bound: a likely deadlock or a long-held lock.
    pub(crate) async fn lock_for_update(
        &self,
        cypher: &str,
        params: &HashMap<String, Value>,
    ) -> Result<()> {
        // Only parse for locks when the hint may be present; the statement's
        // own parse still happens downstream.
        if !may_lock_for_update(cypher) {
            return Ok(());
        }
        // The walks and the drop of the syntax tree recurse as deep as it is.
        let collected = uni_query::deep_stack::run(stack_for(cypher), || {
            // Execution surfaces a parse error uniformly.
            let ast = uni_cypher::parse(cypher).ok()?;
            crate::api::for_update::locks_for_update(&ast)
                .then(|| crate::api::for_update::collect_for_update_keys(&ast, params))
        });
        let Some(collected) = collected else {
            return Ok(());
        };
        if !self.db.config.ssi_enabled {
            // Surfaced loudly so a runtime misconfiguration does not silently
            // drop pessimistic locking.
            tracing::warn!(
                ssi_enabled = false,
                "FOR UPDATE ignored: ssi_enabled is false, so no row locks are acquired and \
                 concurrent writers are not serialized — enable SSI or guard the RMW externally"
            );
            return Ok(());
        }
        if collected.unsupported {
            tracing::warn!(
                "FOR UPDATE applied to an unsupported pattern (only single keyed nodes are \
                 locked); that lock hint is ignored"
            );
        }
        let writer = self.db.writer.as_ref().ok_or(UniError::ReadOnly {
            operation: "for_update".to_string(),
        })?;
        let mut keys = collected.keys;
        keys.sort();
        keys.dedup();
        let mut acquired_any = false;
        for key in keys {
            if self.locks.lock().held.contains(&key) {
                continue;
            }
            let handle = writer.row_lock_handle(&key);
            let guard = tokio::time::timeout(ROW_LOCK_TIMEOUT, handle.lock_owned())
                .await
                .map_err(|_| UniError::LockTimeout {
                    timeout_ms: ROW_LOCK_TIMEOUT.as_millis() as u64,
                })?;
            let mut locks = self.locks.lock();
            // The transaction can end while this waits. Checked under the lock
            // table's mutex, which `release_row_locks` takes after `end`: a
            // lock added here is released there, or not added at all.
            if self.has_ended() {
                return Err(UniError::TransactionAlreadyCompleted);
            }
            locks.held.insert(key);
            locks.guards.push(guard);
            acquired_any = true;
        }

        // Read-latest under the lock. If this acquisition actually took a lock
        // and the transaction is still FRESH (no reads, no writes yet), re-pin
        // the snapshot and re-stamp the OCC read sequence to NOW. The locked
        // read then sees the latest committed value, so a `FOR UPDATE`
        // read-modify-write commits WITHOUT a retry: the lock keeps the row
        // stable, while a non-FOR-UPDATE writer that commits the row after this
        // new baseline is still caught by OCC (correct). Fresh-only because a
        // single per-tx `occ_read_seq` cannot keep earlier reads at their begin
        // basis — a tx that read before `FOR UPDATE` keeps today's mutex+retry
        // behaviour.
        if acquired_any && self.is_fresh() {
            // Order mirrors transaction begin: advance `occ_read_seq` first,
            // then pin, so the snapshot always reflects state >= read_seq (a
            // racing commit causes at most a spurious retry, never a missed
            // conflict / lost update). The C2 L1 pin is rebuilt at the new
            // baseline alongside the L0 pin.
            {
                let mut l0 = self.l0.write();
                l0.occ_read_seq = writer.current_commit_sequence();
                if l0.loads_seen.is_some() {
                    l0.loads_seen = Some(writer.watch_loads());
                }
            }
            let mut snap = writer.l0_manager.pin_snapshot();
            snap.pin_storage(&self.db.storage);
            *self.snapshot.lock() = Some(snap);
        }
        Ok(())
    }

    /// Whether the transaction has neither read nor written yet.
    fn is_fresh(&self) -> bool {
        let l0 = self.l0.read();
        l0.mutation_count == 0
            && l0
                .occ_read_set
                .as_ref()
                .is_none_or(|rs| rs.lock().is_empty())
    }

    /// A cursor over a statement that writes, gated batch by batch.
    ///
    /// A cursor runs while it is drained, after the call that opened it
    /// returned, so each batch is produced as a statement of its own: refused
    /// once the transaction ended, and poisoning it on an error. A write is
    /// applied whole before its first row, so a cursor left undrained after
    /// that leaves no half statement.
    pub(crate) fn gate_cursor(self: &Arc<Self>, cursor: QueryCursor) -> QueryCursor {
        let gate = Arc::clone(self);
        let columns = Arc::new(cursor.columns().to_vec());
        let stream = futures::stream::unfold(Some(cursor), move |cursor| {
            let gate = Arc::clone(&gate);
            async move {
                let mut cursor = cursor?;
                let statement = match gate.enter() {
                    Ok(statement) => statement,
                    Err(e) => return Some((Err(e), None)),
                };
                match cursor.next_batch().await {
                    Some(batch) => {
                        let batch = statement.finish(batch);
                        let rest = batch.is_ok().then_some(cursor);
                        Some((batch, rest))
                    }
                    None => match statement.finish(Ok(())) {
                        Ok(()) => None,
                        Err(e) => Some((Err(e), None)),
                    },
                }
            }
        });
        QueryCursor::new(columns, Box::pin(stream))
    }
}

/// One running statement; see [`TxGate::enter`].
///
/// Dropped without [`Self::finish`] (its future was cancelled), it makes the
/// transaction rollback-only if it had written.
#[must_use = "a statement permit dropped unfinished can poison its transaction"]
pub(crate) struct Statement {
    gate: Arc<TxGate>,
    /// [`TxGate::write_mark`] when the statement started.
    before: (u64, usize),
    finished: bool,
}

impl Statement {
    /// The buffer, id reservoir and snapshot this statement uses.
    ///
    /// Read after [`TxGate::lock_for_update`], which can re-pin the snapshot.
    pub(crate) fn view(&self) -> TxView {
        TxView {
            l0: Arc::clone(&self.gate.l0),
            id_reservoir: Some(Arc::clone(&self.gate.id_reservoir)),
            snapshot: self.gate.snapshot.lock().clone(),
        }
    }

    /// The gate this statement passed.
    pub(crate) fn gate(&self) -> &TxGate {
        &self.gate
    }

    /// End the statement with `result`.
    ///
    /// # Errors
    ///
    /// `result`'s error, which makes the transaction rollback-only, or
    /// [`UniError::TransactionAlreadyCompleted`] when the transaction ended
    /// while the statement ran: what it wrote is discarded.
    pub(crate) fn finish<T>(self, result: Result<T>) -> Result<T> {
        let poison = result.is_err();
        self.end(result, poison)
    }

    /// End a Locy program with `result`.
    ///
    /// Unlike a Cypher statement, a program that failed before it wrote
    /// anything (refused by a policy, not compiling, failing in a rule) leaves
    /// the transaction usable: nothing of it is there to commit.
    ///
    /// # Errors
    ///
    /// As [`Self::finish`].
    pub(crate) fn finish_program<T>(self, result: Result<T>) -> Result<T> {
        let poison = result.is_err() && self.has_written();
        self.end(result, poison)
    }

    /// Whether the buffer changed since the statement started.
    ///
    /// Another statement running beside this one changes it too, so this can
    /// only err towards refusing the commit.
    fn has_written(&self) -> bool {
        self.gate.write_mark() != self.before
    }

    fn end<T>(mut self, result: Result<T>, poison: bool) -> Result<T> {
        self.finished = true;
        if poison {
            self.gate.state.lock().rollback_only = true;
        }
        if self.gate.has_ended() {
            return Err(UniError::TransactionAlreadyCompleted);
        }
        result
    }
}

impl Drop for Statement {
    fn drop(&mut self) {
        let half_applied = !self.finished && self.has_written();
        let mut state = self.gate.state.lock();
        state.rollback_only |= half_applied;
        state.running -= 1;
        if state.running == 0 {
            self.gate.idle.notify_waiters();
        }
    }
}
