// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The lock around state a Python object shares between threads.
//!
//! A bulk writer or an appender is one mutable Rust value behind a Python
//! object that any thread may call. Its operations release the interpreter
//! lock while they run and take it back when they end (or call a progress
//! callback), so a plain mutex guard deadlocks the whole interpreter: one
//! thread holds the mutex and waits for the interpreter lock, the other holds
//! the interpreter lock and waits for the mutex. [`Shared`] hands out no
//! guard, so that order cannot be written.

use pyo3::prelude::*;
use std::cell::Cell;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// The `owner` value of a slot nobody holds.
const NOBODY: u64 = 0;

/// A process-wide number for the calling thread, never [`NOBODY`].
fn this_thread() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(NOBODY + 1);
    thread_local! {
        static ID: Cell<u64> = const { Cell::new(NOBODY) };
    }
    ID.with(|id| {
        if id.get() == NOBODY {
            id.set(NEXT.fetch_add(1, Ordering::Relaxed));
        }
        id.get()
    })
}

/// A value several Python threads may use, one at a time.
///
/// A second thread waits without the interpreter lock. A call from inside a
/// running operation of the same value (a progress callback calling its own
/// writer) is refused, since it would wait for itself.
#[derive(Debug)]
pub(crate) struct Shared<T> {
    slot: Mutex<T>,
    /// The thread inside `run`, or [`NOBODY`]. Only the owner itself can read
    /// its own number here, so `Relaxed` is enough.
    owner: AtomicU64,
}

/// Clears the owner when the operation ends, by unwinding too.
struct ClearOwner<'a>(&'a AtomicU64);

impl Drop for ClearOwner<'_> {
    fn drop(&mut self) {
        self.0.store(NOBODY, Ordering::Relaxed);
    }
}

impl<T: Send> Shared<T> {
    pub(crate) fn new(value: T) -> Self {
        Self {
            slot: Mutex::new(value),
            owner: AtomicU64::new(NOBODY),
        }
    }

    /// Runs `f` on the value, without the interpreter lock.
    ///
    /// The interpreter lock is released first, then the slot is taken, `f`
    /// runs and the slot is released, and only then is the interpreter lock
    /// taken back. Convert Python arguments before the call and Python
    /// results after it.
    ///
    /// # Errors
    ///
    /// Returns `RuntimeError` when called from inside an operation of the same
    /// value, or when an earlier operation panicked; otherwise what `f` returns.
    pub(crate) fn with<R: Send>(
        &self,
        py: Python<'_>,
        f: impl FnOnce(&mut T) -> PyResult<R> + Send,
    ) -> PyResult<R> {
        py.detach(|| self.with_detached(f))
    }

    /// [`Self::with`] for a caller that does not hold the interpreter lock,
    /// such as a `spawn_blocking` closure.
    ///
    /// # Errors
    ///
    /// As [`Self::with`].
    pub(crate) fn with_detached<R>(&self, f: impl FnOnce(&mut T) -> PyResult<R>) -> PyResult<R> {
        let me = this_thread();
        if self.owner.load(Ordering::Relaxed) == me {
            return Err(pyo3::exceptions::PyRuntimeError::new_err(
                "called from inside a running operation of the same object (from its progress \
                 callback?); wait until that operation has returned",
            ));
        }
        let mut slot = self
            .slot
            .lock()
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))?;
        self.owner.store(me, Ordering::Relaxed);
        // Declared after `slot`, so it is dropped before the slot is released.
        let _clear = ClearOwner(&self.owner);
        f(&mut slot)
    }
}
