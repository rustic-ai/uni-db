// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

use crate::validate::{CrdtInvariant, Validate};
use crate::{CrdtError, CrdtMerge};
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

/// A Grow-only Counter (GCounter).
///
/// Increments are tracked per actor. The total value is the sum of all actor counts.
/// Merging takes the maximum count for each actor.
///
/// # Invariants ([`Validate`])
///
/// - No actor's count is `0` (decoders drop zero entries).
/// - The total fits in a `u64`: [`value`](Self::value) never wraps.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(try_from = "GCounterWire")]
pub struct GCounter {
    /// actor_id -> count
    /// Using FxHashMap for better performance.
    counts: FxHashMap<String, u64>,
}

impl GCounter {
    /// Create a new, empty GCounter.
    pub fn new() -> Self {
        Self::default()
    }

    /// Increment the counter for a specific actor.
    ///
    /// # Panics
    ///
    /// Panics if the actor's count or the counter's total would exceed
    /// `u64::MAX`. Use [`try_increment`](Self::try_increment) to handle that.
    pub fn increment(&mut self, actor: &str, value: u64) {
        if let Err(e) = self.try_increment(actor, value) {
            panic!("{e}");
        }
    }

    /// Increment the counter for a specific actor, refusing an overflow.
    ///
    /// # Errors
    ///
    /// Returns [`CrdtError::Invalid`] if the actor's count or the total would
    /// exceed `u64::MAX`; the counter is unchanged.
    pub fn try_increment(&mut self, actor: &str, value: u64) -> Result<(), CrdtError> {
        if value == 0 {
            return Ok(());
        }
        let overflow =
            || CrdtError::Invalid(format!("GCounter: increment by {value} overflows u64"));
        self.checked_value()
            .and_then(|t| t.checked_add(value))
            .ok_or_else(overflow)?;
        let slot = self.counts.entry(actor.to_string()).or_insert(0);
        *slot = slot.checked_add(value).ok_or_else(overflow)?;
        Ok(())
    }

    /// Get the current total value of the counter.
    ///
    /// Saturates at `u64::MAX`. A validated counter never reaches the
    /// saturation point; [`checked_value`](Self::checked_value) reports it.
    pub fn value(&self) -> u64 {
        self.checked_value().unwrap_or(u64::MAX)
    }

    /// The total, or `None` if it does not fit in a `u64`.
    pub fn checked_value(&self) -> Option<u64> {
        self.counts
            .values()
            .try_fold(0u64, |acc, c| acc.checked_add(*c))
    }

    /// Get a specific actor's count.
    pub fn actor_count(&self, actor: &str) -> u64 {
        *self.counts.get(actor).unwrap_or(&0)
    }

    /// Returns an iterator over all actor counts.
    pub fn counts(&self) -> impl Iterator<Item = (&String, &u64)> {
        self.counts.iter()
    }
}

impl Validate for GCounter {
    fn validate(&self) -> Result<(), CrdtInvariant> {
        if let Some((actor, _)) = self.counts.iter().find(|(_, c)| **c == 0) {
            return Err(CrdtInvariant::new(
                "GCounter",
                format!("actor {actor:?} has a zero count"),
            ));
        }
        if self.checked_value().is_none() {
            return Err(CrdtInvariant::new("GCounter", "total overflows u64"));
        }
        Ok(())
    }
}

/// Wire shape; zero counts are dropped on decode.
#[derive(Deserialize)]
struct GCounterWire {
    counts: FxHashMap<String, u64>,
}

impl TryFrom<GCounterWire> for GCounter {
    type Error = CrdtInvariant;

    fn try_from(mut wire: GCounterWire) -> Result<Self, CrdtInvariant> {
        wire.counts.retain(|_, c| *c != 0);
        let counter = GCounter {
            counts: wire.counts,
        };
        counter.validate()?;
        Ok(counter)
    }
}

impl CrdtMerge for GCounter {
    fn merge(&mut self, other: &Self) {
        for (actor, other_count) in &other.counts {
            let count = self.counts.entry(actor.clone()).or_insert(0);
            *count = (*count).max(*other_count);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_increment() {
        let mut gc = GCounter::new();
        gc.increment("A", 5);
        gc.increment("B", 3);
        gc.increment("A", 2);
        assert_eq!(gc.value(), 10);
        assert_eq!(gc.actor_count("A"), 7);
        assert_eq!(gc.actor_count("B"), 3);
    }

    #[test]
    fn test_merge() {
        let mut a = GCounter::new();
        a.increment("A", 5);
        a.increment("B", 2);

        let mut b = GCounter::new();
        b.increment("B", 7);
        b.increment("C", 3);

        a.merge(&b);

        assert_eq!(a.actor_count("A"), 5);
        assert_eq!(a.actor_count("B"), 7);
        assert_eq!(a.actor_count("C"), 3);
        assert_eq!(a.value(), 15);
    }

    #[test]
    fn test_merge_idempotency() {
        let mut a = GCounter::new();
        a.increment("A", 5);
        let b = a.clone();
        a.merge(&b);
        assert_eq!(a, b);
    }

    #[test]
    fn test_merge_commutativity() {
        let mut a = GCounter::new();
        a.increment("A", 5);
        a.increment("B", 2);

        let mut b = GCounter::new();
        b.increment("B", 7);
        b.increment("C", 3);

        let mut a_merge_b = a.clone();
        a_merge_b.merge(&b);

        let mut b_merge_a = b.clone();
        b_merge_a.merge(&a);

        assert_eq!(a_merge_b, b_merge_a);
    }
}
