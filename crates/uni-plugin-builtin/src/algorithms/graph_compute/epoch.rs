// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Session epochs: which 16-bit tags belong to a live session.
//!
//! A handle carries the epoch of the session that minted it, which is what
//! makes it unusable in any other. On the JSON registry path (Extism, WASM),
//! where the guest supplies both the session id and the handle, the epoch is
//! the only cross-session guard, so no two live sessions may share one.
//!
//! Sixteen bits name 65,535 sessions, far fewer than a process runs, so an
//! epoch is leased and returns when its session ends. The next lease is taken
//! after the last one, wrapping round, so an epoch is reused only after all the
//! others: a handle kept from a dead session would have to outlive 65,534 later
//! ones, and then still match the kind, slot and generation.

// Rust guideline compliant

use parking_lot::Mutex;
use uni_plugin::errors::FnError;

use super::{error, handle::MAX_EPOCH};

/// The epochs of this process's live sessions.
static LIVE: Mutex<LiveEpochs> = Mutex::new(LiveEpochs::new());

const WORDS: usize = (MAX_EPOCH as usize + 1) / 64;

/// The epochs in use, one bit each, and the last one handed out.
struct LiveEpochs {
    used: [u64; WORDS],
    live: u16,
    cursor: u16,
}

impl LiveEpochs {
    const fn new() -> Self {
        Self {
            used: [0; WORDS],
            live: 0,
            cursor: 0,
        }
    }

    /// Takes the next free epoch after the cursor, or `None` when all are in
    /// use. Never 0: the all-zeros handle must not match a live session.
    fn take(&mut self) -> Option<u16> {
        if self.live == MAX_EPOCH {
            return None;
        }
        let mut epoch = self.cursor;
        loop {
            epoch = epoch.checked_add(1).unwrap_or(1);
            let (word, bit) = Self::position(epoch);
            if self.used[word] & bit == 0 {
                self.used[word] |= bit;
                self.live += 1;
                self.cursor = epoch;
                return Some(epoch);
            }
        }
    }

    fn release(&mut self, epoch: u16) {
        let (word, bit) = Self::position(epoch);
        self.used[word] &= !bit;
        self.live -= 1;
    }

    fn position(epoch: u16) -> (usize, u64) {
        (usize::from(epoch) / 64, 1 << (epoch % 64))
    }
}

/// An epoch no other live session of this process has, until dropped.
///
/// The [`AlgoSession`](super::AlgoSession) built from it with
/// [`AlgoSession::with_epoch`](super::AlgoSession::with_epoch) owns it.
#[derive(Debug, PartialEq, Eq)]
pub struct EpochLease(u16);

impl EpochLease {
    /// The leased epoch; never 0.
    #[must_use]
    pub fn epoch(&self) -> u16 {
        self.0
    }
}

impl Drop for EpochLease {
    fn drop(&mut self) {
        LIVE.lock().release(self.0);
    }
}

/// Leases an epoch for a new session.
///
/// # Errors
///
/// Returns `0x86B` (`WRAP_FAIL_CLOSED`) while 65,535 sessions are open at
/// once: one more would share an epoch, and so its handles, with a live one.
pub fn next_session_epoch() -> Result<EpochLease, FnError> {
    LIVE.lock().take().map(EpochLease).ok_or_else(|| {
        error::wrap_fail_closed(format!(
            "all {MAX_EPOCH} session epochs are in use; \
             another would alias a live session's handles"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two live sessions sharing an epoch could resolve each other's handles
    /// on the JSON registry path, so the last epoch's holder is not doubled:
    /// the next session is refused, and served once one has ended.
    #[test]
    fn no_epoch_is_shared_and_exhaustion_fails_closed() {
        let mut live = LiveEpochs::new();
        let mut seen = std::collections::HashSet::new();
        for _ in 0..MAX_EPOCH {
            assert!(seen.insert(live.take().expect("epochs are left")));
        }
        assert!(!seen.contains(&0), "0 would match the all-zeros handle");
        assert_eq!(live.take(), None);
        assert_eq!(live.take(), None, "still refused");
        live.release(777);
        assert_eq!(live.take(), Some(777));
        assert_eq!(live.take(), None);
    }

    #[test]
    fn an_epoch_is_reused_only_after_all_others() {
        let mut live = LiveEpochs::new();
        let held = live.take().expect("first");
        let ended = live.take().expect("second");
        live.release(ended);
        for later in 1..MAX_EPOCH - 1 {
            let epoch = live.take().expect("free");
            assert!(epoch != ended && epoch != held, "reused after {later}");
            live.release(epoch);
        }
        assert_eq!(live.take(), Some(ended));
    }

    /// Through the process-wide set: a refusal is typed, and dropped leases
    /// return their epochs. Holds every epoch of the process, which is safe
    /// because nextest gives each test its own.
    #[test]
    fn exhaustion_is_the_fail_closed_code() {
        let held: Vec<EpochLease> = std::iter::from_fn(|| next_session_epoch().ok()).collect();
        assert!(!held.is_empty());
        let err = next_session_epoch().expect_err("all are held");
        assert_eq!(err.code, error::WRAP_FAIL_CLOSED);
        assert!(err.message.contains("alias"), "{}", err.message);
        drop(held);
        next_session_epoch().expect("free again");
    }
}
