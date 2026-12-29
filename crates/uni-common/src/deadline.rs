// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The instant a caller's timeout ends at, and the longest wait a timer takes.

use std::time::{Duration, Instant};

/// A century: far enough away that nothing waits that long, near enough that
/// every platform's clock can represent the instant.
pub const LONGEST_WAIT: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Returns `timeout`, at most [`LONGEST_WAIT`], so that it can be added to the
/// present instant of any clock.
///
/// # Examples
///
/// ```
/// use std::time::{Duration, Instant};
/// use uni_common::deadline::{LONGEST_WAIT, bounded_wait};
///
/// assert_eq!(bounded_wait(Duration::from_secs(1)), Duration::from_secs(1));
/// assert_eq!(bounded_wait(Duration::MAX), LONGEST_WAIT);
/// let _end = Instant::now() + bounded_wait(Duration::MAX);
/// ```
#[must_use]
pub fn bounded_wait(timeout: Duration) -> Duration {
    timeout.min(LONGEST_WAIT)
}

/// Returns the instant `timeout` after `start`, at most a century later.
///
/// `start + timeout` panics when the clock cannot represent the result, and a
/// timeout is the caller's value: `Duration::MAX` is a common way to say "no
/// limit".
///
/// # Examples
///
/// ```
/// use std::time::{Duration, Instant};
/// use uni_common::deadline::deadline_after;
///
/// let start = Instant::now();
/// let second = Duration::from_secs(1);
/// assert_eq!(deadline_after(start, second), start + second);
/// assert!(deadline_after(start, Duration::MAX) > start + second);
/// ```
#[must_use]
pub fn deadline_after(start: Instant, timeout: Duration) -> Instant {
    start + bounded_wait(timeout)
}
