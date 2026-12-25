//! Blocking work a procedure or a background job does for the database.
//!
//! A statement that such work runs is waited for by the thread the work is
//! on. On the thread of a single-threaded runtime that would never end: the
//! statement needs the thread that waits. [`spawn_blocking`] moves the work to
//! a thread that may wait on every runtime, and [`on_blocking_thread`] tells
//! the host's Cypher executor that it is there.

// Rust guideline compliant

use std::cell::Cell;

use tokio::task::JoinHandle;
use uni_common::statement_limits;

thread_local! {
    static MAY_BLOCK: Cell<bool> = const { Cell::new(false) };
}

/// Runs `work` on this thread, which is one of the runtime's blocking pool.
///
/// For work started without [`spawn_blocking`], such as a trigger that must not
/// inherit the limits of the statement before it. On the thread that drives a
/// single-threaded runtime, a statement that `work` waits for panics.
pub fn allow_blocking<R>(work: impl FnOnce() -> R) -> R {
    /// Restores the mark, on unwinding too: the pool uses its threads again.
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            MAY_BLOCK.set(self.0);
        }
    }
    let _restore = Restore(MAY_BLOCK.replace(true));
    work()
}

/// Runs `work` on a thread that may wait for the runtime.
///
/// `work` runs under the limits of the statement this thread runs, so
/// [`statement_limits::check`] sees its deadline and cancellation. The
/// principal and the session's plugins stay behind: pass them, as
/// [`CallerContext`](crate::scheduler::CallerContext) does. `work` goes on when
/// the handle is dropped.
///
/// # Panics
///
/// Panics outside a tokio runtime.
///
/// # Examples
///
/// ```
/// use uni_plugin::host::{on_blocking_thread, spawn_blocking};
///
/// let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// let there = runtime.block_on(async { spawn_blocking(on_blocking_thread).await });
/// assert!(there.unwrap() && !on_blocking_thread());
/// ```
pub fn spawn_blocking<R, F>(work: F) -> JoinHandle<R>
where
    R: Send + 'static,
    F: FnOnce() -> R + Send + 'static,
{
    let limits = statement_limits::current();
    tokio::task::spawn_blocking(move || {
        allow_blocking(|| match limits {
            Some(limits) => limits.enter(work),
            None => work(),
        })
    })
}

/// Whether this thread runs work of [`spawn_blocking`] or [`allow_blocking`].
#[must_use]
pub fn on_blocking_thread() -> bool {
    MAY_BLOCK.get()
}
