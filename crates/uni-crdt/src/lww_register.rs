// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::CrdtMerge;
use crate::validate::{CrdtInvariant, Validate};
use serde::{Deserialize, Serialize};

/// A Last-Writer-Wins (LWW) Register.
///
/// States are ordered by `(timestamp, canonical bytes of the value)`; merge
/// keeps the larger. A local [`set`](Self::set) always moves the register up
/// that order: a write whose timestamp is not above the current one is
/// stamped `current + 1` (a hybrid-logical-clock bump). Without the bump, a
/// write at an equal timestamp could lose the byte tie-break to the state it
/// replaced, so merging the replica with its own earlier snapshot undid the
/// write.
///
/// A remote state still merges by `(timestamp, bytes)` with no bump.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LWWRegister<T: Clone> {
    value: T,
    timestamp: i64,
}

impl<T: Clone> LWWRegister<T> {
    /// Create a new LWWRegister.
    pub fn new(value: T, timestamp: i64) -> Self {
        Self { value, timestamp }
    }

    /// Writes `value` at `timestamp`, or at `current + 1` if that is later.
    ///
    /// A local write always wins over the state it replaces. When `timestamp`
    /// is at or below the current timestamp the write is stamped
    /// `current + 1`, so [`timestamp`](Self::timestamp) may read back larger
    /// than the value passed. At `i64::MAX` the timestamp cannot advance; the
    /// write keeps `i64::MAX` and an equal-timestamp concurrent write is
    /// ordered by value bytes.
    pub fn set(&mut self, value: T, timestamp: i64) {
        self.value = value;
        self.timestamp = if timestamp > self.timestamp {
            timestamp
        } else {
            self.timestamp.saturating_add(1)
        };
    }

    /// Get the current value.
    pub fn get(&self) -> &T {
        &self.value
    }

    /// Get the current timestamp.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }
}

impl<T: Clone> Validate for LWWRegister<T> {
    /// Every `(value, timestamp)` pair is a valid state.
    fn validate(&self) -> Result<(), CrdtInvariant> {
        Ok(())
    }
}

impl<T: Clone + Serialize> CrdtMerge for LWWRegister<T> {
    fn merge(&mut self, other: &Self) {
        if other.timestamp > self.timestamp {
            self.value = other.value.clone();
            self.timestamp = other.timestamp;
        } else if other.timestamp == self.timestamp {
            // Deterministic tie-break: compare serialized forms so merge is commutative.
            //
            // #233 Tier 1: both sides used `unwrap_or_default()`, which yields
            // EMPTY bytes on failure. If exactly one side fails the order is
            // still total and both replicas agree, so they converge. If BOTH
            // fail, both compare equal, each replica keeps its own value at an
            // identical timestamp, and they diverge permanently with no signal.
            // Unreachable for the in-tree `T = serde_json::Value` (infallible),
            // but `T` is public generic API.
            //
            // Two unserializable values cannot be ordered, so this cannot be
            // repaired here: the structural remedy is a fallible `merge` or a
            // `T: Ord` bound. Reported instead of diverging silently.
            let self_bytes = serde_json::to_vec(&self.value);
            let other_bytes = serde_json::to_vec(&other.value);
            match (&self_bytes, &other_bytes) {
                (Err(e), Err(_)) => {
                    tracing::error!(
                        error = %e,
                        "LWWRegister: neither value could be serialized for the equal-timestamp \
                         tie-break; replicas may diverge permanently",
                    );
                }
                _ => {
                    // `Err` sorts below `Ok`, so a side that failed loses to one
                    // that did not — computed identically on every replica.
                    let self_key = self_bytes.ok();
                    let other_key = other_bytes.ok();
                    if other_key > self_key {
                        self.value = other.value.clone();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_set() {
        let mut reg = LWWRegister::new("initial".to_string(), 100);
        reg.set("newer".to_string(), 110);
        assert_eq!(reg.get(), "newer");
        assert_eq!(reg.timestamp(), 110);

        // A local write at an older timestamp still wins, stamped current + 1.
        reg.set("older".to_string(), 105);
        assert_eq!(reg.get(), "older");
        assert_eq!(reg.timestamp(), 111);
    }

    #[test]
    fn test_merge() {
        let a = LWWRegister::new("A".to_string(), 100);
        let mut b = LWWRegister::new("B".to_string(), 110);

        let mut a_clone = a.clone();
        a_clone.merge(&b);
        assert_eq!(a_clone.get(), "B");

        b.merge(&a);
        assert_eq!(b.get(), "B"); // B wins
    }
}
