// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! The instant a caller's timeout ends at.

use std::time::{Duration, Instant};

/// Far enough away that no statement reaches it, near enough that every
/// platform's clock can represent it.
const FAR: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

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
    start + timeout.min(FAR)
}
