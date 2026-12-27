// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! What the running statement may still use: memory, and time. And its clock.
//!
//! An operator reserves in the statement's memory pool and checks its deadline
//! between batches. The code that evaluates an expression has neither at hand:
//! `range(1, 2000000000)` allocated what it was asked for, and a loop over a
//! long list ran past the timeout. Rather than pass the limits through every
//! evaluator, whoever polls a statement installs them for the thread
//! ([`StatementLimits::enter`]), and the evaluators ask here:
//!
//! - [`reserve`] before one allocation whose size comes from the input;
//! - [`OutputSize`] for a result that grows in a loop;
//! - [`check`] in a loop that may run long.
//!
//! The instant the statement started at travels with them, since it is needed
//! in the same places: `datetime()` has one value for a statement however it is
//! evaluated ([`statement_time`]). A statement that another one runs (a trigger's
//! action, a procedure's query, a Locy rule's body) takes the clock of the outer
//! one.
//!
//! With no statement installed (a plugin's own thread, a unit test) an
//! allocation is held to the default of `UniConfig::max_query_memory`, no
//! deadline applies, and the clock is the wall clock.

// Rust guideline compliant

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::api::error::UniError;
use crate::open_calls::StartedIn;

/// `UniConfig::max_query_memory` when nothing sets it.
pub const DEFAULT_MAX_QUERY_MEMORY: usize = 1024 * 1024 * 1024;

/// Why a statement must stop.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Interrupt {
    /// Its deadline passed.
    TimedOut,
    /// Its cancellation token, or its session's or transaction's, fired.
    Cancelled,
}

type Interrupted = dyn Fn() -> Option<Interrupt> + Send + Sync;
type Used = dyn Fn() -> usize + Send + Sync;

/// The limits of one statement: see the [module documentation](self).
#[derive(Clone)]
pub struct StatementLimits {
    max_bytes: usize,
    timeout: Duration,
    interrupted: Option<Arc<Interrupted>>,
    used: Option<Arc<Used>>,
    /// The guest calls the statement was started in: see [`crate::open_calls`].
    started_in: Option<Arc<StartedIn>>,
    started: DateTime<Utc>,
}

impl fmt::Debug for StatementLimits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StatementLimits")
            .field("max_bytes", &self.max_bytes)
            .field("timeout", &self.timeout)
            .field("started", &self.started)
            .finish_non_exhaustive()
    }
}

impl StatementLimits {
    /// Limits of `max_bytes` (`0` for none) and a `timeout`, which is only what
    /// a refusal reports: [`Self::with_interrupt`] says when it has passed.
    ///
    /// Made where the statement starts: they note the guest calls the running
    /// code is inside of ([`crate::open_calls`]).
    /// The clock is that of the statement running on this thread, or now.
    #[must_use]
    pub fn new(max_bytes: usize, timeout: Duration) -> Self {
        Self {
            max_bytes,
            timeout,
            interrupted: None,
            used: None,
            started_in: StartedIn::here().map(Arc::new),
            started: statement_time(),
        }
    }

    /// Sets the statement's clock to `started`.
    #[must_use]
    pub fn with_statement_time(mut self, started: DateTime<Utc>) -> Self {
        self.started = started;
        self
    }

    /// The statement's clock: see [`statement_time`].
    #[must_use]
    pub fn statement_time(&self) -> DateTime<Utc> {
        self.started
    }

    /// Asks `interrupted` whether the statement must stop.
    #[must_use]
    pub fn with_interrupt(
        mut self,
        interrupted: impl Fn() -> Option<Interrupt> + Send + Sync + 'static,
    ) -> Self {
        self.interrupted = Some(Arc::new(interrupted));
        self
    }

    /// Counts `used` bytes, what the statement's operators hold, against the
    /// limit.
    #[must_use]
    pub fn with_used(mut self, used: impl Fn() -> usize + Send + Sync + 'static) -> Self {
        self.used = Some(Arc::new(used));
        self
    }

    /// The guest calls the statement was started in, if any.
    pub(crate) fn started_in(&self) -> Option<&StartedIn> {
        self.started_in.as_deref()
    }

    /// Bytes the statement may use in all; `0` for no limit.
    #[must_use]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// The time the statement was given when it started; a refusal reports it.
    #[must_use]
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Runs `f` with these limits as the ones this thread's evaluators ask.
    pub fn enter<R>(self: &Arc<Self>, f: impl FnOnce() -> R) -> R {
        /// Restores the previous limits, on unwinding too.
        struct Restore(Option<Arc<StatementLimits>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                CURRENT.with(|c| *c.borrow_mut() = self.0.take());
            }
        }
        let _restore = Restore(CURRENT.with(|c| c.borrow_mut().replace(Arc::clone(self))));
        f()
    }

    /// Why the statement must stop, if it must.
    #[must_use]
    pub fn interrupted(&self) -> Option<Interrupt> {
        self.interrupted.as_ref().and_then(|f| f())
    }

    /// Fails if the statement must stop.
    ///
    /// For work that a statement started and that another thread watches;
    /// code on the statement's own thread asks the free function [`check`].
    ///
    /// # Errors
    ///
    /// [`UniError::Timeout`] or [`UniError::Cancelled`].
    pub fn check(&self) -> Result<(), UniError> {
        match self.interrupted() {
            None => Ok(()),
            Some(Interrupt::Cancelled) => Err(UniError::Cancelled),
            Some(Interrupt::TimedOut) => Err(UniError::Timeout {
                timeout_ms: u64::try_from(self.timeout.as_millis()).unwrap_or(u64::MAX),
            }),
        }
    }

    fn reserve(&self, bytes: usize) -> Result<(), UniError> {
        if self.max_bytes == 0 {
            // No limit is set, but a request the address space cannot hold
            // aborts the process instead of failing.
            return match bytes > isize::MAX as usize {
                true => Err(too_large(bytes, isize::MAX as usize)),
                false => Ok(()),
            };
        }
        let used = self.used.as_ref().map_or(0, |f| f());
        if bytes > self.max_bytes.saturating_sub(used) {
            return Err(too_large(bytes, self.max_bytes));
        }
        Ok(())
    }
}

/// A future whose every poll runs under one statement's limits.
pub struct Limited<F> {
    inner: Pin<Box<F>>,
    limits: Arc<StatementLimits>,
}

impl<F> Limited<F> {
    /// Wraps `inner` so each poll sees `limits` as [`current`].
    pub fn new(inner: F, limits: Arc<StatementLimits>) -> Self {
        Self {
            inner: Box::pin(inner),
            limits,
        }
    }
}

impl<F> fmt::Debug for Limited<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Limited")
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}

impl<F: Future> Future for Limited<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let limits = Arc::clone(&self.limits);
        limits.enter(|| self.inner.as_mut().poll(cx))
    }
}

fn too_large(bytes: usize, limit_bytes: usize) -> UniError {
    UniError::MemoryLimitExceeded {
        limit_bytes,
        message: format!("an expression asked for {bytes} bytes"),
    }
}

thread_local! {
    static CURRENT: RefCell<Option<Arc<StatementLimits>>> = const { RefCell::new(None) };
}

/// The limits installed on this thread, for work that moves to another.
#[must_use]
pub fn current() -> Option<Arc<StatementLimits>> {
    CURRENT.with(|c| c.borrow().clone())
}

/// The instant the statement on this thread started at.
///
/// What every constructor of the current time answers from (`datetime()`,
/// `date()`, ...), so that they agree throughout a statement. The wall clock
/// when no statement is installed.
///
/// # Examples
///
/// ```
/// use std::sync::Arc;
/// use std::time::Duration;
/// use uni_common::statement_limits::{StatementLimits, statement_time};
///
/// let limits = Arc::new(StatementLimits::new(0, Duration::ZERO));
/// limits.enter(|| assert_eq!(statement_time(), limits.statement_time()));
/// ```
#[must_use]
pub fn statement_time() -> DateTime<Utc> {
    CURRENT
        .with(|c| c.borrow().as_ref().map(|limits| limits.started))
        .unwrap_or_else(Utc::now)
}

/// Refuses an allocation of `bytes` that the statement has no room for.
///
/// Nothing is held: this asks before allocating, it does not account.
///
/// # Errors
///
/// [`UniError::MemoryLimitExceeded`].
///
/// # Examples
///
/// ```
/// use uni_common::statement_limits::reserve;
///
/// assert!(reserve(1024).is_ok());
/// assert!(reserve(usize::MAX).is_err());
/// ```
pub fn reserve(bytes: usize) -> Result<(), UniError> {
    match current() {
        Some(limits) => limits.reserve(bytes),
        None => StatementLimits::new(DEFAULT_MAX_QUERY_MEMORY, Duration::ZERO).reserve(bytes),
    }
}

/// [`reserve`] for `count` elements of `size` bytes, without overflow.
///
/// # Errors
///
/// As [`reserve`].
pub fn reserve_elements(count: usize, size: usize) -> Result<(), UniError> {
    reserve(count.saturating_mul(size))
}

/// Fails if the statement's deadline has passed or it was cancelled.
///
/// # Errors
///
/// [`UniError::Timeout`] or [`UniError::Cancelled`].
pub fn check() -> Result<(), UniError> {
    current().map_or(Ok(()), |limits| limits.check())
}

/// The size of a result that grows step by step, and the time it takes.
///
/// # Examples
///
/// ```
/// use uni_common::statement_limits::OutputSize;
///
/// let mut size = OutputSize::new();
/// for word in ["a", "b"] {
///     size.add(word.len())?;
/// }
/// # Ok::<(), uni_common::UniError>(())
/// ```
#[derive(Debug)]
pub struct OutputSize {
    limits: Option<Arc<StatementLimits>>,
    bytes: usize,
    asked: usize,
    steps: u32,
}

impl Default for OutputSize {
    fn default() -> Self {
        Self::new()
    }
}

impl OutputSize {
    /// Bytes, or steps, between two looks at the limits.
    const STRIDE: usize = 64 * 1024;
    const STEPS: u32 = 256;

    /// A result of no bytes yet, for the statement this thread runs.
    #[must_use]
    pub fn new() -> Self {
        Self {
            limits: current(),
            bytes: 0,
            asked: 0,
            steps: 0,
        }
    }

    /// Adds a step that makes `bytes` more.
    ///
    /// # Errors
    ///
    /// As [`reserve`], for the total so far, and as [`check`].
    pub fn add(&mut self, bytes: usize) -> Result<(), UniError> {
        self.bytes = self.bytes.saturating_add(bytes);
        self.steps += 1;
        if self.bytes - self.asked >= Self::STRIDE {
            self.asked = self.bytes;
            match &self.limits {
                Some(limits) => limits.reserve(self.bytes)?,
                None => reserve(self.bytes)?,
            }
        } else if self.steps < Self::STEPS {
            return Ok(());
        }
        self.steps = 0;
        self.limits.as_ref().map_or(Ok(()), |l| l.check())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn limits_are_the_innermost_ones_and_do_not_leak() {
        let outer = Arc::new(StatementLimits::new(100, Duration::ZERO));
        let inner = Arc::new(StatementLimits::new(1000, Duration::ZERO).with_used(|| 500));
        outer.enter(|| {
            assert!(reserve(101).is_err());
            inner.enter(|| {
                assert!(reserve(500).is_ok());
                assert!(reserve(501).is_err());
            });
            assert!(reserve(101).is_err());
            let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                inner.enter(|| panic!("unwinds"))
            }));
            assert!(unwound.is_err());
            assert!(reserve(101).is_err());
        });
        assert!(reserve(101).is_ok());
    }

    #[test]
    fn a_statement_within_another_has_its_clock() {
        let long_ago = DateTime::UNIX_EPOCH;
        let outer = StatementLimits::new(0, Duration::ZERO).with_statement_time(long_ago);
        Arc::new(outer).enter(|| {
            let inner = Arc::new(StatementLimits::new(0, Duration::ZERO));
            assert_eq!(inner.statement_time(), long_ago);
            inner.enter(|| assert_eq!(statement_time(), long_ago));
        });
        assert!(statement_time() > long_ago);
    }

    #[test]
    fn no_limit_still_refuses_what_cannot_be_allocated() {
        Arc::new(StatementLimits::new(0, Duration::ZERO)).enter(|| {
            assert!(reserve(1 << 40).is_ok());
            assert!(reserve_elements(usize::MAX, 8).is_err());
        });
    }

    #[test]
    fn a_growing_result_stops_at_the_limit_and_at_the_deadline() {
        let limits = Arc::new(StatementLimits::new(1 << 20, Duration::ZERO));
        limits.enter(|| {
            let mut size = OutputSize::new();
            let steps = (0..).take_while(|_| size.add(1024).is_ok()).count();
            assert!((900..=1100).contains(&steps), "{steps}");
        });

        let late = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&late);
        let limits = Arc::new(
            StatementLimits::new(0, Duration::from_millis(7)).with_interrupt(move || {
                seen.load(Ordering::Relaxed).then_some(Interrupt::TimedOut)
            }),
        );
        limits.enter(|| {
            let mut size = OutputSize::new();
            assert!((0..1000).all(|_| size.add(0).is_ok()));
            late.store(true, Ordering::Relaxed);
            let e = (0..1000).find_map(|_| size.add(0).err()).expect("stopped");
            assert!(matches!(e, UniError::Timeout { timeout_ms: 7 }), "{e}");
            assert!(check().is_err());
        });
    }
}
