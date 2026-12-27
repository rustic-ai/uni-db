// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Shared-history CRDT law harness (RFC §6.5), for all 8 types.
//!
//! `LawHarness<T, A>` replaces the independent per-replica generators of
//! `merge_properties.rs`. Every trial forks 3 replicas from one base, then
//! interleaves:
//! - valid public-API operations (with equal-timestamp collisions for the
//!   LWW types and Rga),
//! - random state deliveries (`replica_i.merge(replica_j)`),
//! - a serialize round-trip of one replica, through JSON or MessagePack. The
//!   decoders validate, so this op is the guard against a decoder refusing a
//!   state the API legitimately produces.
//!
//! After every step it checks `validate()` on every replica and ancestor
//! absorption (`x ⊔ past(x) == x`) against the replica's whole history; at the
//! end of each trial it checks commutativity, associativity, idempotence and
//! agreement of all 6 delivery orders.
//!
//! `A` is per-replica bookkeeping the CRDT does not expose (Rga node ids a
//! replica created), carried beside the state and never merged.

use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fmt::Debug;
use uni_crdt::{
    CrdtMerge, GCounter, GSet, LWWMap, LWWRegister, ORSet, Rga, VCRegister, Validate, VectorClock,
};
use uuid::Uuid;

/// Bound shared by every type the harness drives.
pub trait LawType: Clone + CrdtMerge + Validate + Serialize + DeserializeOwned + Debug {}
impl<T: Clone + CrdtMerge + Validate + Serialize + DeserializeOwned + Debug> LawType for T {}

/// xorshift64: deterministic, dependency-free.
pub fn xs(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

/// Merges a copy of `x` with `y`.
pub fn m<T: Clone + CrdtMerge>(x: &T, y: &T) -> T {
    let mut r = x.clone();
    r.merge(y);
    r
}

/// Serialize-then-decode through JSON (`msgpack == false`) or MessagePack.
///
/// # Errors
///
/// Returns the decoder's message when it refuses the state.
pub fn roundtrip<T: Serialize + DeserializeOwned>(x: &T, msgpack: bool) -> Result<T, String> {
    if msgpack {
        let bytes = rmp_serde::to_vec_named(x).map_err(|e| e.to_string())?;
        rmp_serde::from_slice(&bytes).map_err(|e| e.to_string())
    } else {
        let v = serde_json::to_value(x).map_err(|e| e.to_string())?;
        serde_json::from_value(v).map_err(|e| e.to_string())
    }
}

/// Violation counts for one type.
#[derive(Default, Debug, PartialEq)]
pub struct Counts {
    pub comm: usize,
    pub assoc: usize,
    pub idem: usize,
    pub order: usize,
    pub ancestor: usize,
    pub invalid: usize,
    pub refused: usize,
}

impl Counts {
    pub fn total(&self) -> usize {
        self.comm
            + self.assoc
            + self.idem
            + self.order
            + self.ancestor
            + self.invalid
            + self.refused
    }
}

/// One replica's local operation: `(state, bookkeeping, rng, timestamp)`.
pub type OpFn<'a, T, A> = Box<dyn FnMut(&mut T, &mut A, &mut u64, i64) + 'a>;

/// Shared-history law harness for one CRDT type.
pub struct LawHarness<'a, T, A> {
    pub name: String,
    /// Three replicas forked from one shared base, with their bookkeeping.
    pub base: Box<dyn Fn() -> Vec<(T, A)> + 'a>,
    pub op: OpFn<'a, T, A>,
    pub eq: fn(&T, &T) -> bool,
    /// Allow several local writes at the same timestamp.
    pub ts_collisions: bool,
    pub trials: usize,
    pub steps: usize,
    pub seed: u64,
}

impl<T: LawType, A: Clone> LawHarness<'_, T, A> {
    /// Runs every trial and returns the violation counts.
    pub fn run(&mut self) -> Counts {
        let mut rng = self.seed;
        let mut c = Counts::default();
        let eq = self.eq;
        for _ in 0..self.trials {
            let (mut reps, mut aux): (Vec<T>, Vec<A>) = (self.base)().into_iter().unzip();
            let n = reps.len();
            let mut history: Vec<Vec<T>> = vec![Vec::new(); n];
            let mut ts: i64 = 100;
            let mut trial_ancestor = false;
            let mut trial_invalid = false;
            for _ in 0..self.steps {
                let i = (xs(&mut rng) % n as u64) as usize;
                history[i].push(reps[i].clone());
                match xs(&mut rng) % 6 {
                    0 | 1 => {
                        let j = (xs(&mut rng) % n as u64) as usize;
                        let o = reps[j].clone();
                        reps[i].merge(&o);
                    }
                    2 => {
                        let msgpack = xs(&mut rng).is_multiple_of(2);
                        match roundtrip(&reps[i], msgpack) {
                            Ok(r) => reps[i] = r,
                            Err(e) => {
                                eprintln!("{}: decoder refused a reachable state: {e}", self.name);
                                c.refused += 1;
                            }
                        }
                    }
                    _ => {
                        if !(self.ts_collisions && xs(&mut rng).is_multiple_of(3)) {
                            ts += 1;
                        }
                        (self.op)(&mut reps[i], &mut aux[i], &mut rng, ts);
                    }
                }
                if reps.iter().any(|r| r.validate().is_err()) {
                    trial_invalid = true;
                }
                if reps
                    .iter()
                    .zip(&history)
                    .any(|(s, past)| past.iter().any(|p| !eq(&m(s, p), s)))
                {
                    trial_ancestor = true;
                }
            }
            c.ancestor += usize::from(trial_ancestor);
            c.invalid += usize::from(trial_invalid);
            score(&reps, eq, &mut c);
        }
        c
    }
}

/// Commutativity, associativity, idempotence and delivery-order agreement on
/// a trial's final states.
pub fn score<T: LawType>(reps: &[T], eq: fn(&T, &T) -> bool, c: &mut Counts) {
    let (a, b, d) = (&reps[0], &reps[1], &reps[2]);
    if !eq(&m(a, b), &m(b, a)) {
        c.comm += 1;
    }
    if !eq(&m(&m(a, b), d), &m(a, &m(b, d))) {
        c.assoc += 1;
    }
    if !eq(&m(a, a), a) {
        c.idem += 1;
    }
    let perms = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let res: Vec<T> = perms
        .iter()
        .map(|p| m(&m(&reps[p[0]], &reps[p[1]]), &reps[p[2]]))
        .collect();
    if res.iter().any(|r| !eq(r, &res[0])) {
        c.order += 1;
    }
    if res.iter().any(|r| r.validate().is_err()) {
        c.invalid += 1;
    }
}

pub const ACTORS: [&str; 3] = ["r0", "r1", "r2"];

fn letter(rng: &mut u64) -> String {
    ((b'a' + (xs(rng) % 4) as u8) as char).to_string()
}

fn eq_plain<T: PartialEq>(x: &T, y: &T) -> bool {
    x == y
}

fn eq_rga(x: &Rga<String>, y: &Rga<String>) -> bool {
    x == y && x.to_vec() == y.to_vec()
}

fn no_aux<T: Clone>(t: T) -> Vec<(T, ())> {
    vec![(t.clone(), ()), (t.clone(), ()), (t, ())]
}

/// Runs the harness for all 8 types; returns `(name, counts)` per type.
pub fn all_types(trials: usize, steps: usize) -> Vec<(String, Counts)> {
    let mut out = Vec::new();
    macro_rules! go {
        ($h:expr) => {{
            let mut h = $h;
            let name = h.name.clone();
            out.push((name, h.run()));
        }};
    }

    go!(LawHarness::<GCounter, usize> {
        name: "GCounter".into(),
        base: Box::new(|| (0..3).map(|i| (GCounter::new(), i)).collect()),
        op: Box::new(|r, me, g, _| r.increment(ACTORS[*me], 1 + xs(g) % 3)),
        eq: eq_plain,
        ts_collisions: false,
        trials,
        steps,
        seed: 1,
    });

    go!(LawHarness::<GSet<String>, ()> {
        name: "GSet".into(),
        base: Box::new(|| no_aux(GSet::new())),
        op: Box::new(|r, _, g, _| r.add(letter(g))),
        eq: eq_plain,
        ts_collisions: false,
        trials,
        steps,
        seed: 2,
    });

    go!(LawHarness::<VectorClock, usize> {
        name: "VectorClock".into(),
        base: Box::new(|| (0..3).map(|i| (VectorClock::new(), i)).collect()),
        op: Box::new(|r, me, _, _| r.increment(ACTORS[*me])),
        eq: eq_plain,
        ts_collisions: false,
        trials,
        steps,
        seed: 3,
    });

    go!(LawHarness::<ORSet<String>, ()> {
        name: "ORSet".into(),
        base: Box::new(|| {
            let mut b: ORSet<String> = ORSet::new();
            b.add("a".into());
            vec![(b.fork(), ()), (b.fork(), ()), (b.fork(), ())]
        }),
        op: Box::new(|r, _, g, _| {
            let e = letter(g);
            if xs(g).is_multiple_of(2) {
                r.add(e);
            } else {
                r.remove(&e);
            }
        }),
        eq: eq_plain,
        ts_collisions: false,
        trials,
        steps,
        seed: 4,
    });

    go!(LawHarness::<VCRegister<String>, usize> {
        name: "VCRegister".into(),
        base: Box::new(|| {
            let b = VCRegister::new("base".to_string(), "r0");
            (0..3).map(|i| (b.clone(), i)).collect()
        }),
        op: Box::new(|r, me, g, _| r.set(letter(g), ACTORS[*me])),
        eq: eq_plain,
        ts_collisions: false,
        trials,
        steps,
        seed: 5,
    });

    for (collide, tag) in [(false, "unique ts"), (true, "ts collisions")] {
        go!(LawHarness::<LWWRegister<String>, ()> {
            name: format!("LWWRegister ({tag})"),
            base: Box::new(|| no_aux(LWWRegister::new("base".to_string(), 100))),
            op: Box::new(|r, _, g, ts| r.set(letter(g), ts)),
            eq: eq_plain,
            ts_collisions: collide,
            trials,
            steps,
            seed: 6,
        });
        go!(LawHarness::<LWWMap<String, String>, ()> {
            name: format!("LWWMap ({tag})"),
            base: Box::new(|| no_aux(LWWMap::new())),
            op: Box::new(|r, _, g, ts| {
                let k = letter(g);
                if xs(g).is_multiple_of(3) {
                    r.remove(&k, ts);
                } else {
                    r.put(k, letter(g), ts);
                }
            }),
            eq: eq_plain,
            ts_collisions: collide,
            trials,
            steps,
            seed: 7,
        });
        go!(LawHarness::<Rga<String>, Vec<Uuid>> {
            name: format!("Rga ({tag})"),
            base: Box::new(|| vec![(Rga::new(), Vec::new()); 3]),
            op: Box::new(|r, mine, g, ts| {
                if !mine.is_empty() && xs(g).is_multiple_of(4) {
                    let id = mine[(xs(g) as usize) % mine.len()];
                    r.delete(id);
                } else {
                    let prev = if mine.is_empty() || xs(g).is_multiple_of(3) {
                        None
                    } else {
                        Some(mine[(xs(g) as usize) % mine.len()])
                    };
                    let id = r
                        .insert(prev, letter(g), ts)
                        .expect("prev is an id this replica created");
                    mine.push(id);
                }
            }),
            eq: eq_rga,
            ts_collisions: collide,
            trials,
            steps,
            seed: 8,
        });
    }
    out
}

fn assert_clean(all: &[(String, Counts)], trials: usize) {
    let lines: Vec<String> = all.iter().map(|(n, c)| format!("{n}: {c:?}")).collect();
    eprintln!("trials per type = {trials}\n{}", lines.join("\n"));
    let bad: Vec<&String> = all
        .iter()
        .zip(&lines)
        .filter(|((_, c), _)| c.total() > 0)
        .map(|(_, l)| l)
        .collect();
    assert!(bad.is_empty(), "law violations:\n{bad:#?}");
}

/// PR budget: 500 trials x 16 steps per type.
#[test]
fn law_harness_all_types_shared_history() {
    let trials = 500;
    assert_clean(&all_types(trials, 16), trials);
}

/// Nightly budget (picked up by the ignored-test sweep): 20 000 trials x 24
/// steps per type.
#[test]
#[ignore = "nightly: large law-harness budget"]
fn law_harness_all_types_shared_history_nightly() {
    let trials = 20_000;
    assert_clean(&all_types(trials, 24), trials);
}
