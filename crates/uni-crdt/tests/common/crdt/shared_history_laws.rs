// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Merge laws over SHARED history (class audit for #368 / #369).
//!
//! `merge_properties.rs` generates every replica independently, so no two
//! replicas ever share causal history and no replica is ever merged with its
//! own past. Here 3 replicas start from one base, run only valid public-API
//! operations interleaved with random state deliveries, and then the final
//! states are checked for:
//! - commutativity, associativity, idempotence;
//! - agreement of all 6 delivery orders;
//! - **ancestor absorption**: merging a replica with any earlier snapshot of
//!   its own history must leave it unchanged (updates must be inflationary).

use uni_crdt::{
    CrdtMerge, GCounter, GSet, LWWMap, LWWRegister, ORSet, Rga, VCRegister, VectorClock,
};
use uuid::Uuid;

const TRIALS: usize = 2000;
const STEPS: usize = 12;

fn xs(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[derive(Default, Debug, PartialEq)]
struct Counts {
    comm: usize,
    assoc: usize,
    idem: usize,
    order: usize,
    ancestor: usize,
}

impl Counts {
    fn total(&self) -> usize {
        self.comm + self.assoc + self.idem + self.order + self.ancestor
    }
}

fn m<S: Clone + CrdtMerge>(x: &S, y: &S) -> S {
    let mut r = x.clone();
    r.merge(y);
    r
}

/// Score one trial's final states and per-replica history snapshots.
fn score<S: Clone + CrdtMerge>(
    reps: &[S],
    history: &[Vec<S>],
    eq: &dyn Fn(&S, &S) -> bool,
    c: &mut Counts,
) {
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
    let res: Vec<S> = perms
        .iter()
        .map(|p| m(&m(&reps[p[0]], &reps[p[1]]), &reps[p[2]]))
        .collect();
    if res.iter().any(|r| !eq(r, &res[0])) {
        c.order += 1;
    }
    if reps
        .iter()
        .zip(history)
        .any(|(s, past)| past.iter().any(|p| !eq(&m(s, p), s)))
    {
        c.ancestor += 1;
    }
}

/// One local update: `(replicas, index, rng, timestamp)`.
type LocalOp<'a, S> = dyn FnMut(&mut Vec<S>, usize, &mut u64, i64) + 'a;

/// Generic driver. `op(reps, i, rng, ts)` performs one valid local update on
/// replica `i`; deliveries are done here.
fn run<S: Clone + CrdtMerge>(
    seed: u64,
    base: &dyn Fn() -> Vec<S>,
    op: &mut LocalOp<'_, S>,
    eq: &dyn Fn(&S, &S) -> bool,
    ts_collisions: bool,
) -> Counts {
    let mut rng = seed;
    let mut c = Counts::default();
    for _ in 0..TRIALS {
        let mut reps = base();
        let mut history: Vec<Vec<S>> = vec![Vec::new(); reps.len()];
        let mut ts: i64 = 100;
        for _ in 0..STEPS {
            let i = (xs(&mut rng) % 3) as usize;
            history[i].push(reps[i].clone());
            if xs(&mut rng).is_multiple_of(3) {
                let j = (xs(&mut rng) % 3) as usize;
                let o = reps[j].clone();
                reps[i].merge(&o);
            } else {
                // Wall-clock-like timestamps: strictly increasing, or with
                // same-millisecond collisions when `ts_collisions`.
                if !(ts_collisions && xs(&mut rng).is_multiple_of(3)) {
                    ts += 1;
                }
                op(&mut reps, i, &mut rng, ts);
            }
        }
        score(&reps, &history, eq, &mut c);
    }
    c
}

const ACTORS: [&str; 3] = ["r0", "r1", "r2"];
fn letter(rng: &mut u64) -> String {
    ((b'a' + (xs(rng) % 4) as u8) as char).to_string()
}

fn report(name: &str, c: &Counts) -> String {
    format!(
        "{name}: comm={} assoc={} idem={} order={} ancestor={}",
        c.comm, c.assoc, c.idem, c.order, c.ancestor
    )
}

fn all_counts() -> Vec<(String, Counts)> {
    let mut out = Vec::new();

    out.push((
        "GCounter".into(),
        run::<GCounter>(
            1,
            &|| vec![GCounter::new(); 3],
            &mut |r, i, g, _| r[i].increment(ACTORS[i], 1 + xs(g) % 3),
            &|x, y| x == y,
            false,
        ),
    ));

    out.push((
        "GSet".into(),
        run::<GSet<String>>(
            2,
            &|| vec![GSet::new(); 3],
            &mut |r, i, g, _| r[i].add(letter(g)),
            &|x, y| x == y,
            false,
        ),
    ));

    out.push((
        "VectorClock".into(),
        run::<VectorClock>(
            3,
            &|| vec![VectorClock::new(); 3],
            &mut |r, i, _, _| r[i].increment(ACTORS[i]),
            &|x, y| x == y,
            false,
        ),
    ));

    let orset_base = || {
        let mut b: ORSet<String> = ORSet::new();
        b.add("a".into());
        vec![b.fork(), b.fork(), b.fork()]
    };
    out.push((
        "ORSet".into(),
        run::<ORSet<String>>(
            4,
            &orset_base,
            &mut |r, i, g, _| {
                let e = letter(g);
                if xs(g).is_multiple_of(2) {
                    r[i].add(e);
                } else {
                    r[i].remove(&e);
                }
            },
            &|x, y| x == y,
            false,
        ),
    ));

    out.push((
        "VCRegister".into(),
        run::<VCRegister<String>>(
            5,
            &|| vec![VCRegister::new("base".to_string(), "r0"); 3],
            &mut |r, i, g, _| r[i].set(letter(g), ACTORS[i]),
            &|x, y| x == y,
            false,
        ),
    ));

    for (collide, tag) in [(false, "unique ts"), (true, "ts collisions")] {
        out.push((
            format!("LWWRegister ({tag})"),
            run::<LWWRegister<String>>(
                6,
                &|| vec![LWWRegister::new("base".to_string(), 100); 3],
                &mut |r, i, g, ts| r[i].set(letter(g), ts),
                &|x, y| x == y,
                collide,
            ),
        ));
        out.push((
            format!("LWWMap ({tag})"),
            run::<LWWMap<String, String>>(
                7,
                &|| vec![LWWMap::new(); 3],
                &mut |r, i, g, ts| {
                    let k = letter(g);
                    if xs(g).is_multiple_of(3) {
                        r[i].remove(&k, ts);
                    } else {
                        r[i].put(k, letter(g), ts);
                    }
                },
                &|x, y| x == y,
                collide,
            ),
        ));
    }

    // Rga: replicas insert after an id they know (or at the head) and delete
    // ids they know. Known ids are tracked outside the CRDT since Rga exposes
    // no id enumeration; a replica's known set grows on delivery.
    for (collide, tag) in [(false, "unique ts"), (true, "ts collisions")] {
        let known: std::cell::RefCell<Vec<Vec<Uuid>>> = Default::default();
        let base = || {
            *known.borrow_mut() = vec![Vec::new(); 3];
            vec![Rga::<String>::new(); 3]
        };
        let mut op = |r: &mut Vec<Rga<String>>, i: usize, g: &mut u64, ts: i64| {
            let mut k = known.borrow_mut();
            // Only ids this replica created itself are used (always present).
            let mine: Vec<Uuid> = k[i].clone();
            if !mine.is_empty() && xs(g).is_multiple_of(4) {
                let id = mine[(xs(g) as usize) % mine.len()];
                r[i].delete(id);
            } else {
                let prev = if mine.is_empty() || xs(g).is_multiple_of(3) {
                    None
                } else {
                    Some(mine[(xs(g) as usize) % mine.len()])
                };
                let id = r[i]
                    .insert(prev, letter(g), ts)
                    .expect("prev is an id this replica created");
                k[i].push(id);
            }
        };
        out.push((
            format!("Rga ({tag}, local ids)"),
            run::<Rga<String>>(
                8,
                &base,
                &mut op,
                &|x, y| x == y && x.to_vec() == y.to_vec(),
                collide,
            ),
        ));
    }

    out
}

#[test]
fn class_audit_shared_history_merge_laws() {
    let all = all_counts();
    let lines: Vec<String> = all.iter().map(|(n, c)| report(n, c)).collect();
    eprintln!("trials per type = {TRIALS}\n{}", lines.join("\n"));
    let bad: Vec<&String> = all
        .iter()
        .zip(&lines)
        .filter(|((_, c), _)| c.total() > 0)
        .map(|(_, l)| l)
        .collect();
    assert!(
        bad.is_empty(),
        "violations:\n{}",
        bad.iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
}

/// Minimal LWWRegister instance of the ancestor-absorption failure: a local
/// `set` at an equal timestamp is not inflationary in merge's order, so
/// merging with the replica's own pre-write snapshot undoes the write.
#[test]
fn class_audit_lww_register_equal_ts_set_undone_by_own_past() {
    let past = LWWRegister::new("z".to_string(), 5);
    let mut now = past.clone();
    now.set("a".to_string(), 5); // accepted: set uses `>=`
    assert_eq!(now.get(), "a");
    now.merge(&past);
    assert_eq!(
        now.get(),
        "a",
        "own earlier snapshot overwrote a later local write"
    );
}

/// VectorClock / VCRegister: an explicit zero entry (wire-only) makes equal
/// clocks compare as concurrent.
#[test]
fn class_audit_vector_clock_zero_entry_is_concurrent_with_empty() {
    let z: VectorClock = serde_json::from_value(serde_json::json!({"clocks": {"a": 0}})).unwrap();
    let e = VectorClock::new();
    assert_eq!(
        z.causal_cmp(&e),
        Some(std::cmp::Ordering::Equal),
        "{{a:0}} vs {{}}"
    );
}

/// Rga: wire node keyed under an id different from its own `id` field.
#[test]
fn class_audit_rga_key_id_mismatch_accepted() {
    let k = Uuid::new_v4();
    let real = Uuid::new_v4();
    let wire = serde_json::json!({"nodes": {k.to_string(): {
        "id": real, "elem": "x", "origin_left": null, "tombstone": false, "timestamp": 1}}});
    let decoded = serde_json::from_value::<Rga<String>>(wire);
    assert!(
        decoded.is_err(),
        "Rga decode accepted node keyed under a foreign id"
    );
}

/// Rga: a node whose origin_left names a node that does not exist was
/// accepted, counted by `len()`, but never rendered by `to_vec()`.
///
/// P3: `insert` now refuses an unknown `prev_id` (`CrdtError::UnknownNode`),
/// so the dangling node never enters the array and `len()` and `to_vec()`
/// agree. (The verification version asserted `(1, 1)`; with the refusal the
/// agreeing pair is `(0, 0)`.)
#[test]
fn class_audit_rga_dangling_origin_len_vs_to_vec() {
    let mut r: Rga<String> = Rga::new();
    let unknown = Uuid::new_v4();
    assert_eq!(
        r.insert(Some(unknown), "x".into(), 1),
        Err(uni_crdt::CrdtError::UnknownNode(unknown)),
        "insert after an unknown node must be refused"
    );
    assert_eq!((r.len(), r.to_vec().len()), (0, 0), "(len, to_vec().len())");
}
