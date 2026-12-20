// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Bounded exhaustive law check on the real types.
//!
//! The randomized `law_harness` samples executions; this enumerates EVERY
//! execution within small bounds: `R` replicas forked from one base, each step
//! one of: a local operation from a small alphabet (at most `max_local` per
//! replica), a delivery `i ← j`, or a JSON / MessagePack round-trip of one
//! replica. Every state seen in one execution (each replica's present and
//! past) comes from one consistent history, so every pair and triple of them
//! must satisfy commutativity, associativity and idempotence, every state must
//! `validate()`, and each replica must absorb its own past.
//!
//! States from *different* executions are never paired: replicas keep their
//! actor ids across branches, so two branches can mint the same dot for
//! different elements, which no single history produces.

use super::law_harness::{LawType, m, roundtrip};
use std::collections::HashSet;
use uni_crdt::{GCounter, GSet, LWWMap, LWWRegister, ORSet, Rga, VCRegister, VectorClock};
use uuid::Uuid;

/// A local operation: `(state, bookkeeping, step index)`.
type Op<T, A> = Box<dyn Fn(&mut T, &mut A, i64)>;

struct Explore<T, A> {
    name: &'static str,
    roots: Vec<(T, A)>,
    ops: Vec<Op<T, A>>,
    eq: fn(&T, &T) -> bool,
    depth: usize,
    max_local: usize,
}

#[derive(Default, Debug)]
struct Report {
    executions: usize,
    triples: usize,
    violations: Vec<String>,
}

fn key<T: serde::Serialize>(x: &T) -> String {
    // `to_value` first: its map type orders keys, so equal states built in
    // different orders usually share a key (a miss only costs a re-check).
    serde_json::to_string(&serde_json::to_value(x).expect("serializes")).expect("serializes")
}

impl<T: LawType, A: Clone> Explore<T, A> {
    fn run(&self) -> Report {
        let mut rep = Report::default();
        let mut checked: HashSet<(String, String, String)> = HashSet::new();
        let reps: Vec<(T, A)> = self.roots.clone();
        let history: Vec<Vec<T>> = vec![Vec::new(); reps.len()];
        let local = vec![0usize; reps.len()];
        self.dfs(reps, history, local, 0, &mut rep, &mut checked);
        rep
    }

    fn dfs(
        &self,
        reps: Vec<(T, A)>,
        history: Vec<Vec<T>>,
        local: Vec<usize>,
        step: usize,
        rep: &mut Report,
        checked: &mut HashSet<(String, String, String)>,
    ) {
        let eq = self.eq;
        for (i, (s, _)) in reps.iter().enumerate() {
            if let Err(e) = uni_crdt::Validate::validate(s) {
                rep.violations.push(format!(
                    "{}: replica {i} invalid at step {step}: {e}",
                    self.name
                ));
            }
            for p in &history[i] {
                if !eq(&m(s, p), s) {
                    rep.violations.push(format!(
                        "{}: replica {i} does not absorb its past: {s:?} vs {p:?}",
                        self.name
                    ));
                }
            }
        }
        if step == self.depth {
            rep.executions += 1;
            self.check_triples(&reps, &history, rep, checked);
            return;
        }
        let n = reps.len();
        for i in 0..n {
            let mut push = |next: T, local_inc: usize, aux: Option<A>| {
                let mut reps2 = reps.clone();
                let mut hist2 = history.clone();
                let mut local2 = local.clone();
                hist2[i].push(reps2[i].0.clone());
                reps2[i].0 = next;
                if let Some(a) = aux {
                    reps2[i].1 = a;
                }
                local2[i] += local_inc;
                self.dfs(reps2, hist2, local2, step + 1, rep, checked);
            };
            if local[i] < self.max_local {
                for op in &self.ops {
                    let (mut s, mut a) = reps[i].clone();
                    op(&mut s, &mut a, step as i64);
                    push(s, 1, Some(a));
                }
            }
            for j in (0..n).filter(|j| *j != i) {
                push(m(&reps[i].0, &reps[j].0), 0, None);
            }
            let msgpack = step.is_multiple_of(2);
            match roundtrip(&reps[i].0, msgpack) {
                Ok(s) => push(s, 0, None),
                Err(e) => rep.violations.push(format!(
                    "{}: decoder refused reachable state {:?}: {e}",
                    self.name, reps[i].0
                )),
            }
        }
    }

    fn check_triples(
        &self,
        reps: &[(T, A)],
        history: &[Vec<T>],
        rep: &mut Report,
        checked: &mut HashSet<(String, String, String)>,
    ) {
        let eq = self.eq;
        let mut states: Vec<T> = Vec::new();
        for s in reps.iter().map(|(s, _)| s).chain(history.iter().flatten()) {
            if !states.iter().any(|x| eq(x, s)) {
                states.push(s.clone());
            }
        }
        let keys: Vec<String> = states.iter().map(key).collect();
        for (ia, a) in states.iter().enumerate() {
            for (ib, b) in states.iter().enumerate() {
                for (ic, c) in states.iter().enumerate() {
                    let k = (keys[ia].clone(), keys[ib].clone(), keys[ic].clone());
                    if !checked.insert(k) {
                        continue;
                    }
                    rep.triples += 1;
                    if !eq(&m(a, b), &m(b, a)) {
                        rep.violations
                            .push(format!("{}: not commutative: {a:?} / {b:?}", self.name));
                    }
                    if !eq(&m(&m(a, b), c), &m(a, &m(b, c))) {
                        rep.violations.push(format!(
                            "{}: not associative: {a:?} / {b:?} / {c:?}",
                            self.name
                        ));
                    }
                    if !eq(&m(a, a), a) {
                        rep.violations
                            .push(format!("{}: not idempotent: {a:?}", self.name));
                    }
                    let abc = m(&m(a, b), c);
                    if let Err(e) = uni_crdt::Validate::validate(&abc) {
                        rep.violations.push(format!(
                            "{}: merge produced an invalid state: {e}",
                            self.name
                        ));
                    }
                }
            }
        }
    }
}

fn eq_plain<T: PartialEq>(x: &T, y: &T) -> bool {
    x == y
}

fn eq_rga(x: &Rga<String>, y: &Rga<String>) -> bool {
    x == y && x.to_vec() == y.to_vec()
}

const ACTORS: [&str; 3] = ["r0", "r1", "r2"];

fn indexed<T: Clone>(t: T, n: usize) -> Vec<(T, usize)> {
    (0..n).map(|i| (t.clone(), i)).collect()
}

/// Explores all 8 types with `n` replicas and returns `(name, report)`.
fn explore_all(n: usize, depth: usize, max_local: usize) -> Vec<(&'static str, Report)> {
    let mut out = Vec::new();

    out.push((
        "GCounter",
        Explore::<GCounter, usize> {
            name: "GCounter",
            roots: indexed(GCounter::new(), n),
            ops: vec![Box::new(|s, me, _| s.increment(ACTORS[*me], 1))],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    out.push((
        "GSet",
        Explore::<GSet<String>, ()> {
            name: "GSet",
            roots: vec![(GSet::new(), ()); n],
            ops: vec![
                Box::new(|s, _, _| s.add("a".into())),
                Box::new(|s, _, _| s.add("b".into())),
            ],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    out.push((
        "VectorClock",
        Explore::<VectorClock, usize> {
            name: "VectorClock",
            roots: indexed(VectorClock::new(), n),
            ops: vec![Box::new(|s, me, _| s.increment(ACTORS[*me]))],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    let root: ORSet<String> = ORSet::new();
    out.push((
        "ORSet",
        Explore::<ORSet<String>, ()> {
            name: "ORSet",
            roots: (0..n).map(|_| (root.fork(), ())).collect(),
            ops: vec![
                Box::new(|s, _, _| {
                    s.add("x".into());
                }),
                Box::new(|s, _, _| {
                    s.add("y".into());
                }),
                Box::new(|s, _, _| s.remove(&"x".to_string())),
            ],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    out.push((
        "VCRegister",
        Explore::<VCRegister<String>, usize> {
            name: "VCRegister",
            roots: indexed(VCRegister::new("base".to_string(), "r0"), n),
            ops: vec![
                Box::new(|s, me, _| s.set("a".into(), ACTORS[*me])),
                Box::new(|s, me, _| s.set("m".into(), ACTORS[*me])),
            ],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    // Timestamps: `100 + step / 2` makes consecutive steps collide, and the
    // fixed `100` op writes at or below the current timestamp (the HLC bump).
    out.push((
        "LWWRegister",
        Explore::<LWWRegister<String>, ()> {
            name: "LWWRegister",
            roots: vec![(LWWRegister::new("base".into(), 100), ()); n],
            ops: vec![
                Box::new(|s, _, step| s.set("a".into(), 100 + step / 2)),
                Box::new(|s, _, step| s.set("b".into(), 100 + step / 2)),
                Box::new(|s, _, _| s.set("c".into(), 100)),
            ],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    out.push((
        "LWWMap",
        Explore::<LWWMap<String, String>, ()> {
            name: "LWWMap",
            roots: vec![(LWWMap::new(), ()); n],
            ops: vec![
                Box::new(|s, _, step| s.put("k".into(), "a".into(), 100 + step / 2)),
                Box::new(|s, _, step| s.put("k".into(), "b".into(), 100 + step / 2)),
                Box::new(|s, _, _| s.remove(&"k".to_string(), 100)),
            ],
            eq: eq_plain,
            depth,
            max_local,
        }
        .run(),
    ));
    out.push((
        "Rga",
        Explore::<Rga<String>, Vec<Uuid>> {
            name: "Rga",
            roots: vec![(Rga::new(), Vec::new()); n],
            ops: vec![
                Box::new(|s, mine, step| {
                    let id = s.insert(None, "h".into(), 100 + step / 2).expect("head");
                    mine.push(id);
                }),
                Box::new(|s, mine, step| {
                    let prev = mine.last().copied();
                    let id = s.insert(prev, "t".into(), 100 + step / 2).expect("own id");
                    mine.push(id);
                }),
                Box::new(|s, mine, _| {
                    if let Some(id) = mine.first() {
                        s.delete(*id);
                    }
                }),
            ],
            eq: eq_rga,
            depth,
            max_local,
        }
        .run(),
    ));
    out
}

fn assert_clean(all: &[(&'static str, Report)]) {
    for (name, r) in all {
        eprintln!(
            "{name}: executions={} distinct triples={} violations={}",
            r.executions,
            r.triples,
            r.violations.len()
        );
    }
    let bad: Vec<&String> = all
        .iter()
        .flat_map(|(_, r)| r.violations.iter())
        .take(20)
        .collect();
    assert!(bad.is_empty(), "violations (first 20):\n{bad:#?}");
}

/// PR budget: 2 replicas, 4 steps, at most 2 local ops per replica.
#[test]
fn exhaustive_laws_two_replicas() {
    assert_clean(&explore_all(2, 4, 2));
}

/// Nightly budget (ignored-test sweep): 3 replicas, 4 steps, at most 2 local
/// ops per replica.
#[test]
#[ignore = "nightly: larger exhaustive bound"]
fn exhaustive_laws_three_replicas_nightly() {
    assert_clean(&explore_all(3, 4, 2));
}
