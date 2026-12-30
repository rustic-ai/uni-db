// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What a query cursor and a commit stream share between their readers.
//!
//! Several threads or tasks may read one of them. A reader that finds another
//! one at work waits for its turn: if it took the empty place for the end of
//! the rows, it would stop while there are more.

use crate::core::{QueryCursor, Row};
use crate::shared::Turn;
use ::uni_db::{CommitNotification, CommitStream};
use pyo3::PyResult;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;
use uni_common::UniError;

/// What a call on a cursor that is being read would wait for.
pub(crate) const CURSOR_BUSY: &str = "another call is reading this cursor";

/// The rows of a query that nobody has read yet.
///
/// One lock covers all of it: `Shared` for the sync cursor, a tokio mutex for
/// the async one.
pub(crate) struct CursorState {
    /// `None` once it has ended or was closed.
    cursor: Option<QueryCursor>,
    buffer: VecDeque<Row>,
}

impl CursorState {
    pub(crate) fn new(cursor: QueryCursor) -> Self {
        Self {
            cursor: Some(cursor),
            buffer: VecDeque::new(),
        }
    }

    /// Takes the next row, or `None` when there are no more.
    ///
    /// # Errors
    ///
    /// As [`Self::next_rows`].
    pub(crate) async fn next_row(&mut self) -> Result<Option<Row>, UniError> {
        Ok(self.next_rows(1).await?.pop())
    }

    /// Takes up to `n` rows; fewer only when there are no more.
    ///
    /// Rows leave the buffer once all `n` are there, so an error or a
    /// cancelled task loses none.
    ///
    /// # Errors
    ///
    /// Returns the engine's error, typed: callers map it to the exception a
    /// retry recognizes by its class.
    pub(crate) async fn next_rows(&mut self, n: usize) -> Result<Vec<Row>, UniError> {
        while self.buffer.len() < n {
            let Some(cursor) = &mut self.cursor else {
                break;
            };
            match cursor.next_batch().await {
                Some(batch) => self.buffer.extend(batch?),
                // The stream must not be polled after its end.
                None => self.cursor = None,
            }
        }
        if n >= self.buffer.len() {
            return Ok(std::mem::take(&mut self.buffer).into());
        }
        Ok(self.buffer.drain(..n).collect())
    }

    /// Drops the query and the rows left.
    pub(crate) fn close(&mut self) {
        self.cursor = None;
        self.buffer.clear();
    }
}

/// A commit stream that can be closed while a reader waits for a commit.
pub(crate) struct CommitReader {
    stream: Arc<tokio::sync::Mutex<Option<CommitStream>>>,
    closed: AtomicBool,
    wakeup: Notify,
}

impl CommitReader {
    pub(crate) fn new(stream: CommitStream) -> Self {
        Self {
            stream: Arc::new(tokio::sync::Mutex::new(Some(stream))),
            closed: AtomicBool::new(false),
            wakeup: Notify::new(),
        }
    }

    /// The turn of a new reader, for [`Self::next`].
    ///
    /// # Errors
    ///
    /// Returns `RuntimeError` inside a Python callback while another reader
    /// waits for a commit: it may be the one the callback belongs to.
    pub(crate) fn turn(&self) -> PyResult<Turn<Option<CommitStream>>> {
        Turn::of(&self.stream, "another call is reading this commit stream")
    }

    /// Waits for `turn` and for the next commit; `None` when the stream is
    /// closed or the database is gone.
    pub(crate) async fn next(
        &self,
        turn: Turn<Option<CommitStream>>,
    ) -> Option<CommitNotification> {
        let closing = self.wakeup.notified();
        tokio::pin!(closing);
        // Registered before the flag is read, so no `close()` is missed.
        closing.as_mut().enable();
        if self.closed.load(Ordering::SeqCst) {
            // `close()` could not drop the stream if this reader held it.
            drop(turn);
            self.release();
            return None;
        }
        // Dropping the wait for a commit loses none.
        let next = tokio::select! {
            next = async move { turn.take().await.as_mut()?.next().await } => next,
            () = closing => None,
        };
        if self.closed.load(Ordering::SeqCst) {
            self.release();
        }
        next
    }

    /// Ends the stream; every waiting reader gets `None`. Does not wait.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        self.wakeup.notify_waiters();
        self.release();
    }

    /// Drops the closed stream. While a reader holds it, that reader does so
    /// when it stops: the flag was set before.
    fn release(&self) {
        if let Ok(mut stream) = self.stream.try_lock() {
            *stream = None;
        }
    }
}
