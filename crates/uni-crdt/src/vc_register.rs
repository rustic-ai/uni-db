// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Multi-value register ordered by vector clocks.

use super::{CrdtMerge, VectorClock};
use crate::validate::{CrdtInvariant, Validate, canonical_bytes};
use serde::{Deserialize, Serialize};

/// Outcome of merging another [`VCRegister`] into this one.
///
/// Returned by [`VCRegister::merge_register`] so callers can observe how the
/// two states related. The blanket [`CrdtMerge::merge`] impl discards it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeResult {
    /// `other` held nothing `self` had not observed: `self` is unchanged.
    KeptSelf,
    /// `other` had observed everything `self` held: the result is `other`.
    TookOther,
    /// Each side held a write the other had not observed: the result keeps
    /// the concurrent writes of both sides.
    Concurrent,
}

/// One write held by a [`VCRegister`]: a value and the clock it was written at.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VcEntry<T> {
    /// The written value.
    pub value: T,
    /// The vector clock of the write.
    pub clock: VectorClock,
}

/// A multi-value register: concurrent writes are all kept until a later
/// write observes them.
///
/// The state is an antichain of `(value, clock)` entries: no entry's clock
/// happened before another's.
///
/// - [`set`](Self::set) supersedes every entry this replica has observed: the
///   new entry's clock is the join of all held clocks, advanced at the actor.
/// - [`merge`](CrdtMerge::merge) is the union of both antichains, keeping only
///   the entries no other entry dominates. Union-and-prune is commutative,
///   associative and idempotent by construction, and a replica merged with its
///   own past is unchanged.
/// - [`get`](Self::get) reads one value deterministically: the entry whose
///   value has the largest canonical JSON encoding. Every replica holding the
///   same entries reads the same value. [`values`](Self::values) exposes every
///   concurrent value.
///
/// # Invariants ([`Validate`])
///
/// - At least one entry.
/// - No clock holds a zero counter (zero is "absent"; decoders drop them).
/// - No entry's clock happened before another entry's clock.
/// - No two entries are identical (decoders drop duplicates).
///
/// # Wire format
///
/// A single-entry register serializes in the v1 shape `{value, clock}`, which
/// every earlier reader decodes. A register holding concurrent writes
/// serializes in the v2 shape `{v: 2, value, entries: [{value, clock}, ...]}`,
/// where `value` is the deterministic read. v2 has no top-level `clock`, so
/// earlier readers refuse it with a decode error ("missing field `clock`")
/// rather than reading one value as if it were the only one.
///
/// v1 payloads written by the earlier single-value merge decode as one entry.
/// That merge discarded the losing value of a concurrent write and kept the
/// joined clock; the discarded value is not in the payload and cannot be
/// recovered by the upgrade.
///
/// # Equal clocks
///
/// Two entries can share a clock only if two replicas wrote under the same
/// actor id. Both entries are kept (neither dominates), so merge stays
/// commutative; a later write that observes both supersedes both.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    try_from = "VCRegisterWire<T>",
    into = "VCRegisterWire<T>",
    bound(
        serialize = "T: Serialize + Clone",
        deserialize = "T: Deserialize<'de> + Serialize + Clone"
    )
)]
pub struct VCRegister<T: Clone> {
    /// Antichain, in canonical order (see [`sort_entries`]).
    entries: Vec<VcEntry<T>>,
    /// Join of every entry's clock (derived; not serialized in v2).
    clock: VectorClock,
}

impl<T: Clone> VCRegister<T> {
    /// Creates a register holding `value`, written by `actor`.
    pub fn new(value: T, actor: &str) -> Self {
        let mut clock = VectorClock::new();
        clock.increment(actor);
        Self {
            entries: vec![VcEntry {
                value,
                clock: clock.clone(),
            }],
            clock,
        }
    }

    /// Creates a register holding one write of `value` at `clock`.
    ///
    /// For a state received from elsewhere (for example a replica that wrote
    /// at that clock). Zero counters in `clock` are dropped.
    pub fn with_clock(value: T, mut clock: VectorClock) -> Self {
        clock.clocks.retain(|_, c| *c != 0);
        Self {
            entries: vec![VcEntry {
                value,
                clock: clock.clone(),
            }],
            clock,
        }
    }

    /// The join of every held write's clock.
    pub fn clock(&self) -> &VectorClock {
        &self.clock
    }

    /// Every concurrent value, in canonical order.
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.entries.iter().map(|e| &e.value)
    }

    /// Every held write (value and clock), in canonical order.
    pub fn entries(&self) -> &[VcEntry<T>] {
        &self.entries
    }

    /// Whether more than one concurrent write is held.
    pub fn is_conflicted(&self) -> bool {
        self.entries.len() > 1
    }

    /// Writes `value` as `actor`, superseding every write this replica holds.
    pub fn set(&mut self, value: T, actor: &str) {
        let mut clock = self.clock.clone();
        clock.increment(actor);
        self.entries = vec![VcEntry {
            value,
            clock: clock.clone(),
        }];
        self.clock = clock;
    }
}

impl<T: Clone + Serialize> VCRegister<T> {
    /// Reads one value deterministically.
    ///
    /// With a single write this is its value. With concurrent writes it is the
    /// value with the largest canonical JSON encoding, so every replica holding
    /// the same writes reads the same value. Use [`values`](Self::values) to
    /// see all of them.
    pub fn get(&self) -> &T {
        let last = self.entries.len() - 1;
        if last == 0 {
            return &self.entries[0].value;
        }
        let mut best = 0;
        let mut best_key = canonical_bytes(&self.entries[0].value);
        for (i, e) in self.entries.iter().enumerate().skip(1) {
            let key = canonical_bytes(&e.value);
            if key > best_key {
                best = i;
                best_key = key;
            }
        }
        &self.entries[best].value
    }

    /// Merges `other` into `self` (union of both antichains, pruned).
    pub fn merge_register(&mut self, other: &VCRegister<T>) -> MergeResult
    where
        T: PartialEq,
    {
        let mut all: Vec<VcEntry<T>> = self.entries.clone();
        for e in &other.entries {
            if !all.contains(e) {
                all.push(e.clone());
            }
        }
        let merged = prune(all);
        let result = if same_entries(&merged, &self.entries) {
            MergeResult::KeptSelf
        } else if same_entries(&merged, &other.entries) {
            MergeResult::TookOther
        } else {
            MergeResult::Concurrent
        };
        self.entries = sort_entries(merged);
        self.clock.merge_clock(&other.clock);
        result
    }
}

/// Order-insensitive equality of two entry lists without duplicates.
fn same_entries<T: PartialEq>(a: &[VcEntry<T>], b: &[VcEntry<T>]) -> bool {
    a.len() == b.len() && a.iter().all(|e| b.contains(e))
}

/// Keeps only the entries whose clock no other entry's clock dominates.
fn prune<T>(all: Vec<VcEntry<T>>) -> Vec<VcEntry<T>> {
    let keep: Vec<bool> = all
        .iter()
        .map(|e| !all.iter().any(|o| e.clock.happened_before(&o.clock)))
        .collect();
    all.into_iter()
        .zip(keep)
        .filter_map(|(e, k)| k.then_some(e))
        .collect()
}

/// Sorts entries canonically: by the value's canonical JSON, then the clock's.
///
/// A canonical order makes equal states serialize identically on every
/// replica, which content hashing of stored properties depends on.
fn sort_entries<T: Serialize>(entries: Vec<VcEntry<T>>) -> Vec<VcEntry<T>> {
    /// Canonical bytes of an entry's value and clock.
    type SortKey = (Option<Vec<u8>>, Option<Vec<u8>>);
    let mut keyed: Vec<(SortKey, VcEntry<T>)> = entries
        .into_iter()
        .map(|e| ((canonical_bytes(&e.value), canonical_bytes(&e.clock)), e))
        .collect();
    keyed.sort_by(|a, b| a.0.cmp(&b.0));
    keyed.into_iter().map(|(_, e)| e).collect()
}

/// Semantic equality: the same set of writes.
impl<T: Clone + PartialEq> PartialEq for VCRegister<T> {
    fn eq(&self, other: &Self) -> bool {
        same_entries(&self.entries, &other.entries)
    }
}

impl<T: Clone + Serialize + PartialEq> CrdtMerge for VCRegister<T> {
    fn merge(&mut self, other: &Self) {
        self.merge_register(other);
    }
}

impl<T: Clone> Validate for VCRegister<T> {
    fn validate(&self) -> Result<(), CrdtInvariant> {
        const NAME: &str = "VCRegister";
        if self.entries.is_empty() {
            return Err(CrdtInvariant::new(NAME, "no entries"));
        }
        for (i, e) in self.entries.iter().enumerate() {
            e.clock
                .validate()
                .map_err(|v| CrdtInvariant::new(NAME, format!("entry {i}: {}", v.reason)))?;
            if let Some(j) = self
                .entries
                .iter()
                .position(|o| e.clock.happened_before(&o.clock))
            {
                return Err(CrdtInvariant::new(
                    NAME,
                    format!("entry {i} is dominated by entry {j}: not an antichain"),
                ));
            }
        }
        let mut join = VectorClock::new();
        for e in &self.entries {
            join.merge_clock(&e.clock);
        }
        if join != self.clock {
            return Err(CrdtInvariant::new(
                NAME,
                "cached clock is not the join of the entries",
            ));
        }
        Ok(())
    }
}

// --- Serialization wire formats -------------------------------------------

/// v1: one value and its clock (the pre-antichain shape).
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireV1<T> {
    value: T,
    clock: VectorClock,
}

/// v2: the antichain, plus the deterministic read under `value`.
///
/// `value` is derived (it is what [`VCRegister::get`] returns) and is written
/// so that a Cypher read of `d.value` keeps returning one value of the same
/// type whether or not the register is conflicted. There is deliberately no
/// top-level `clock`: an earlier reader requires one, so it refuses a v2
/// payload instead of reading `value` as the register's only value.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireV2<T> {
    v: u32,
    value: T,
    entries: Vec<VcEntry<T>>,
}

/// Either wire shape. A payload carrying fields of both shapes matches
/// neither (`deny_unknown_fields`) and is refused.
#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum VCRegisterWire<T> {
    V1(WireV1<T>),
    V2(WireV2<T>),
}

impl<T: Clone + Serialize> From<VCRegister<T>> for VCRegisterWire<T> {
    fn from(r: VCRegister<T>) -> Self {
        if r.entries.len() == 1 {
            let mut entries = r.entries;
            let e = entries.remove(0);
            VCRegisterWire::V1(WireV1 {
                value: e.value,
                clock: e.clock,
            })
        } else {
            let value = r.get().clone();
            VCRegisterWire::V2(WireV2 {
                v: 2,
                value,
                entries: r.entries,
            })
        }
    }
}

impl<T: Clone + Serialize> TryFrom<VCRegisterWire<T>> for VCRegister<T> {
    type Error = CrdtInvariant;

    fn try_from(wire: VCRegisterWire<T>) -> Result<Self, CrdtInvariant> {
        let (entries, read) = match wire {
            VCRegisterWire::V1(w) => (
                vec![VcEntry {
                    value: w.value,
                    clock: w.clock,
                }],
                None,
            ),
            VCRegisterWire::V2(w) if w.v == 2 => (w.entries, Some(w.value)),
            VCRegisterWire::V2(w) => {
                return Err(CrdtInvariant::new(
                    "VCRegister",
                    format!("unsupported wire version {}", w.v),
                ));
            }
        };
        // `VectorClock` decoding already dropped zero counters. Drop
        // identical duplicates; anything else must already be an antichain.
        let mut unique: Vec<VcEntry<T>> = Vec::with_capacity(entries.len());
        for e in entries {
            let key = (canonical_bytes(&e.value), &e.clock);
            if !unique
                .iter()
                .any(|u| (canonical_bytes(&u.value), &u.clock) == key)
            {
                unique.push(e);
            }
        }
        let mut clock = VectorClock::new();
        for e in &unique {
            clock.merge_clock(&e.clock);
        }
        let reg = VCRegister {
            entries: sort_entries(unique),
            clock,
        };
        reg.validate()?;
        if let Some(read) = read
            && canonical_bytes(&read) != canonical_bytes(reg.get())
        {
            return Err(CrdtInvariant::new(
                "VCRegister",
                "v2 `value` is not the deterministic read of `entries`",
            ));
        }
        Ok(reg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_vc_register_causal() {
        let mut r1 = VCRegister::new("A".to_string(), "node1"); // {node1: 1}
        let r2 = r1.clone();

        r1.set("B".to_string(), "node1"); // {node1: 2} -> r1 > r2

        // r1 merge r2 -> keep r1 (B)
        let mut r1_copy = r1.clone();
        r1_copy.merge(&r2);
        assert_eq!(r1_copy.get(), "B");

        // r2 merge r1 -> take r1 (B)
        let mut r2_copy = r2.clone();
        r2_copy.merge(&r1);
        assert_eq!(r2_copy.get(), "B");
    }

    #[test]
    fn test_vc_register_concurrent() {
        let r_base = VCRegister::new("Base".to_string(), "node1"); // {node1: 1}

        let mut r1 = r_base.clone();
        r1.set("A".to_string(), "node1"); // {node1: 2}

        let mut r2 = r_base.clone();
        r2.set("B".to_string(), "node2"); // {node1: 1, node2: 1}

        // Concurrent:
        // r1 {node1: 2} vs r2 {node1: 1, node2: 1}
        // r1 has node1 > r2
        // r2 has node2 > r1

        let mut r1_copy = r1.clone();
        let res = r1_copy.merge_register(&r2);
        assert_eq!(res, MergeResult::Concurrent);
        // Deterministic tie-break: the larger serialized value ("B" > "A") wins,
        // regardless of which side is `self`.
        assert_eq!(r1_copy.get(), "B");
        // Clock should be merged {node1: 2, node2: 1}
        assert_eq!(r1_copy.clock.get("node1"), 2);
        assert_eq!(r1_copy.clock.get("node2"), 1);
    }

    /// Regression for the 2026-06-10 review bug #4: on concurrent clocks the
    /// merge must be commutative — both replicas must converge to the SAME value,
    /// not arbitrarily keep their own (which left equal clocks but divergent
    /// values forever).
    #[test]
    fn test_vc_register_concurrent_merge_converges() {
        let r_base = VCRegister::new("Base".to_string(), "node1");

        let mut a = r_base.clone();
        a.set("A".to_string(), "node1"); // {node1: 2}
        let mut b = r_base.clone();
        b.set("B".to_string(), "node2"); // {node1: 1, node2: 1}

        // a.merge(b) on replica 1, b.merge(a) on replica 2.
        let mut a_into = a.clone();
        a_into.merge(&b);
        let mut b_into = b.clone();
        b_into.merge(&a);

        // Both replicas converge to the same value and the same merged clock.
        assert_eq!(
            a_into.get(),
            b_into.get(),
            "concurrent merge must converge to the same value (was divergent)"
        );
        assert_eq!(a_into.clock.get("node1"), b_into.clock.get("node1"));
        assert_eq!(a_into.clock.get("node2"), b_into.clock.get("node2"));
    }

    // ---- #368 verification -------------------------------------------------

    /// Tiny deterministic PRNG so the randomized check needs no extra deps.
    fn xorshift(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    /// Exact three-write sequence from #368: A writes `z` on mac (mac:1), B
    /// continues A's history on mac and writes `a` (mac:2), C independently
    /// writes `m` on phone (phone:1). Every actor writes only its own counter.
    #[test]
    fn issue_368_three_valid_writes_converge() {
        let a = VCRegister::new("z", "mac");
        let mut b = a.clone();
        b.set("a", "mac");
        let c = VCRegister::new("m", "phone");

        let mut abc = a.clone();
        abc.merge_register(&b);
        abc.merge_register(&c);
        let mut acb = a.clone();
        acb.merge_register(&c);
        acb.merge_register(&b);

        assert_eq!(abc.clock(), acb.clock(), "clocks agree");
        // Exchange final states: equal clocks take the `Equal` (KeptSelf) arm.
        let abc_before = abc.clone();
        abc.merge_register(&acb);
        acb.merge_register(&abc_before);
        assert!(
            abc.get() != &"z" && acb.get() != &"z",
            "`z` is causally superseded by `a` (mac:2 > mac:1) and must not win; \
             got ABC={:?} ACB={:?} after exchange",
            abc.get(),
            acb.get()
        );
        assert_eq!(
            abc.get(),
            acb.get(),
            "equal clocks with different values after exchanging final states"
        );
    }

    /// Randomized shared-history check: 3 replicas, each writing only under its
    /// own actor (valid use), interleaved with random state deliveries. Then
    /// check commutativity, associativity and idempotence of merge on the final
    /// states, and "equal clocks => equal values" for all 6 delivery orders.
    #[test]
    fn issue_368_randomized_merge_laws() {
        let mut seed: u64 = 0x9E37_79B9_7F4A_7C15;
        let (mut comm, mut assoc, mut idem, mut order, mut trials) = (0, 0, 0, 0, 0);
        // Miri interprets ~10^4x slower than a native debug run: the full 2000
        // trials take ~0.3-0.5 s natively and ran past 45 minutes under miri,
        // beyond the nightly miri job's 90-minute budget. The miri lane looks
        // for undefined behaviour, which a few trials exercise; every native
        // lane still runs all 2000. Set here, not by env var: miri hides the
        // environment.
        let rounds = if cfg!(miri) { 20 } else { 2000 };
        for _ in 0..rounds {
            let actors = ["r0", "r1", "r2"];
            let mut reps: Vec<VCRegister<String>> = actors
                .iter()
                .map(|act| VCRegister::new(format!("{act}-0"), act))
                .collect();
            for step in 0..8 {
                let i = (xorshift(&mut seed) % 3) as usize;
                if xorshift(&mut seed).is_multiple_of(2) {
                    let v = format!("{}", (b'a' + (xorshift(&mut seed) % 26) as u8) as char);
                    reps[i].set(format!("{v}{step}"), actors[i]);
                } else {
                    let j = (xorshift(&mut seed) % 3) as usize;
                    let other = reps[j].clone();
                    reps[i].merge_register(&other);
                }
            }
            trials += 1;
            let (a, b, c) = (&reps[0], &reps[1], &reps[2]);
            let m = |x: &VCRegister<String>, y: &VCRegister<String>| {
                let mut r = x.clone();
                r.merge_register(y);
                r
            };
            let (ab, ba) = (m(a, b), m(b, a));
            if ab.clock() == ba.clock() && ab.get() != ba.get() {
                comm += 1;
            }
            if m(&ab, c).get() != m(a, &m(b, c)).get() {
                assoc += 1;
            }
            if m(a, a) != *a {
                idem += 1;
            }
            let perms = [
                [0, 1, 2],
                [0, 2, 1],
                [1, 0, 2],
                [1, 2, 0],
                [2, 0, 1],
                [2, 1, 0],
            ];
            let results: Vec<VCRegister<String>> = perms
                .iter()
                .map(|p| m(&m(&reps[p[0]], &reps[p[1]]), &reps[p[2]]))
                .collect();
            if results.iter().any(|r| r.get() != results[0].get()) {
                order += 1;
            }
        }
        assert!(
            comm + assoc + idem + order == 0,
            "of {trials} trials: commutativity={comm} associativity={assoc} \
             idempotence={idem} delivery-order-divergence={order}"
        );
    }
}
