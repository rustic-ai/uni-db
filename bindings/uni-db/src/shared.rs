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
//!
//! Waiting has a second trap: the engine calls Python functions while a
//! statement runs, and one of those may use the object the statement holds. A
//! wait there never ends, so [`refuse_wait`] turns it into an error; [`Turn`]
//! does so for the locks of the async classes.

use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use uni_plugin_pyo3::callback;

/// Refuses to wait inside a Python callback; `busy` says what is waited for.
///
/// Call it where an operation is about to wait, not before: one that can go on
/// at once is welcome in a callback.
///
/// It is refused whichever statement called the callback, since a statement
/// does not tell its callbacks which one it is. Work that a callback hands to
/// another thread is not recognized.
///
/// # Errors
///
/// Returns `RuntimeError`, as joining the current thread does.
pub(crate) fn refuse_wait(busy: &str) -> PyResult<()> {
    if callback::inside() {
        return Err(PyRuntimeError::new_err(format!(
            "{busy}, and this call comes from inside a Python callback (a plugin function, a \
             hook, a classifier or a progress callback): waiting could be waiting for the \
             callback itself. Call it after the callback has returned"
        )));
    }
    Ok(())
}

/// The turn of one call at a value that async calls use one after the other.
pub(crate) enum Turn<T> {
    /// Taken when the call was made.
    Taken(tokio::sync::OwnedMutexGuard<T>),
    /// To be waited for.
    Waiting(Arc<tokio::sync::Mutex<T>>),
}

impl<T> Turn<T> {
    /// Gets in line for `lock`; inside a Python callback, takes it at once.
    ///
    /// Call it in the Python method, on the caller's thread: an awaitable runs
    /// on another one.
    ///
    /// # Errors
    ///
    /// As [`refuse_wait`], when a callback would have to wait.
    pub(crate) fn of(lock: &Arc<tokio::sync::Mutex<T>>, busy: &str) -> PyResult<Self> {
        if callback::inside() {
            match Arc::clone(lock).try_lock_owned() {
                Ok(guard) => return Ok(Self::Taken(guard)),
                Err(_) => refuse_wait(busy)?,
            }
        }
        Ok(Self::Waiting(Arc::clone(lock)))
    }

    /// Waits for the turn.
    pub(crate) async fn take(self) -> tokio::sync::OwnedMutexGuard<T> {
        match self {
            Self::Taken(guard) => guard,
            Self::Waiting(lock) => lock.lock_owned().await,
        }
    }
}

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
        self.refuse_own_call()?;
        self.run(self.slot.lock().map_err(broken)?, f)
    }

    /// [`Self::with`], for a value whose operations may call Python on other
    /// threads than the caller's: a callback never waits for its turn.
    ///
    /// The operations of a writer call Python on the caller's thread alone, so
    /// for them [`Self::with`] knows its own callbacks exactly, and lets those
    /// of other statements wait.
    ///
    /// # Errors
    ///
    /// As [`Self::with`], and as [`refuse_wait`] while another call runs.
    pub(crate) fn with_or_refuse<R: Send>(
        &self,
        py: Python<'_>,
        busy: &str,
        f: impl FnOnce(&mut T) -> PyResult<R> + Send,
    ) -> PyResult<R> {
        py.detach(|| {
            self.refuse_own_call()?;
            let slot = match self.slot.try_lock() {
                Ok(slot) => slot,
                Err(TryLockError::WouldBlock) => {
                    refuse_wait(busy)?;
                    self.slot.lock().map_err(broken)?
                }
                Err(TryLockError::Poisoned(e)) => return Err(broken(e)),
            };
            self.run(slot, f)
        })
    }

    /// Refuses a call from the thread that is inside an operation.
    fn refuse_own_call(&self) -> PyResult<()> {
        if self.owner.load(Ordering::Relaxed) == this_thread() {
            return Err(PyRuntimeError::new_err(
                "called from inside a running operation of the same object (from a callback of \
                 that operation?); wait until that operation has returned",
            ));
        }
        Ok(())
    }

    /// Runs `f` on the value in the slot this thread has just locked.
    fn run<R>(
        &self,
        mut slot: MutexGuard<'_, T>,
        f: impl FnOnce(&mut T) -> PyResult<R>,
    ) -> PyResult<R> {
        self.owner.store(this_thread(), Ordering::Relaxed);
        // Declared after `slot`, so it is dropped before the slot is released.
        let _clear = ClearOwner(&self.owner);
        f(&mut slot)
    }
}

/// The error of a value whose earlier operation panicked.
fn broken<G>(e: std::sync::PoisonError<G>) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}
