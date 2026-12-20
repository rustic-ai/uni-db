// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! Cases adapted from an external formal review of #368 / #369.

use proptest::prelude::*;
use serde_json::json;
use uni_crdt::{Crdt, CrdtMerge, ORSet, VCRegister, decode};

/// #368: A = z@(mac:1), B = A.set(a) = a@(mac:2), C = m@(phone:1). Every one
/// of the 6 delivery orders, followed by a replay of every state, must end
/// with heads {a, m}; every pair of results must be equal and their cross
/// merge idempotent.
///
/// `get()` is the deterministic read: the head with the largest canonical
/// JSON encoding. `"m"` encodes as `"m"` (bytes `22 6d 22`), above `"a"`, so
/// every order reads `m`.
#[test]
fn issue_368_permutation_and_replay() {
    let a = VCRegister::new("z", "mac");
    let mut b = a.clone();
    b.set("a", "mac");
    let c = VCRegister::new("m", "phone");
    let states = [a, b, c];
    let mut results = Vec::new();
    for [i, j, k] in [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ] {
        let mut r = states[i].clone();
        r.merge(&states[j]);
        r.merge(&states[k]);
        for s in &states {
            r.merge(s);
        }
        let mut heads: Vec<&str> = r.values().copied().collect();
        heads.sort_unstable();
        assert_eq!(heads, vec!["a", "m"], "order {i}{j}{k}");
        results.push(r);
    }
    for r in &results {
        assert_eq!(r.clock(), results[0].clock());
        assert_eq!(r.get(), &"m");
    }
    for x in &results {
        for y in &results {
            let mut r = x.clone();
            r.merge(y);
            assert_eq!(&r, x);
            assert_eq!(&r, y);
        }
    }
}

/// The four malformed #369 payloads, through MessagePack (`Crdt` envelope)
/// and JSON (bare type).
#[test]
fn issue_369_invalid_wire() {
    for wire in [
        json!({"dots": {"x": [["a", 2]]}, "vv": {"a": 1}}),
        json!({"dots": {"x": [["a", 0]]}, "vv": {"a": 1}}),
        json!({"dots": {"x": [["a", 1]], "y": [["a", 1]]}, "vv": {"a": 1}}),
        json!({"dots": {"x": [["a", 1]]}, "vv": {}}),
    ] {
        let bytes = rmp_serde::to_vec_named(&json!({"t": "os", "d": wire.clone()})).unwrap();
        assert!(decode(bytes.as_slice()).is_err(), "MessagePack: {wire}");
        assert!(
            serde_json::from_value::<ORSet<String>>(wire.clone()).is_err(),
            "JSON: {wire}"
        );
    }
}

/// Valid controls: each must keep decoding.
#[test]
fn issue_369_valid_controls() {
    let mut a: ORSet<String> =
        serde_json::from_value(json!({"dots": {"x": [["a", 2]]}, "vv": {"a": 2}})).unwrap();
    let stale = a.clone();
    a.remove(&"x".into());
    a.merge(&stale);
    assert!(a.is_empty());
    let b: ORSet<String> = serde_json::from_value(json!({"vv": {"a": 2}})).unwrap();
    a.merge(&b);
    assert_eq!(a, b);
    let half: ORSet<String> = serde_json::from_value(json!({"dots": {"x": [["a", 2]]}})).unwrap();
    assert!(half.contains(&"x".into()));
    let legacy: ORSet<String> = serde_json::from_value(json!({
        "elements": {"x": ["6f9619ff-8b86-d011-b42d-00cf4fc964ff"]},
        "tombstones": []
    }))
    .unwrap();
    assert!(legacy.contains(&"x".into()));
}

fn join(mut a: ORSet<u8>, b: &ORSet<u8>) -> ORSet<u8> {
    a.merge(b);
    a
}

proptest! {
    /// 3 replicas forked from one root (never clones sharing an actor);
    /// add / remove / merge / JSON round-trip / MessagePack round-trip
    /// (through the `Crdt` envelope and `uni_crdt::decode` for the latter),
    /// laws checked after every step. The round-trips guard against the
    /// validating decoder refusing a reachable state.
    #[test]
    fn orset_reachable_histories(ops in prop::collection::vec((0usize..3, 0u8..5, 0u8..4), 0..80)) {
        let root = ORSet::new();
        let mut r = [root.fork(), root.fork(), root.fork()];
        for (i, op, e) in ops {
            match op {
                0 => {
                    r[i].add(e);
                }
                1 => r[i].remove(&e),
                2 => {
                    let b = r[(i + 1) % 3].clone();
                    r[i].merge(&b);
                }
                3 => {
                    r[i] = serde_json::from_value(serde_json::to_value(&r[i]).unwrap())
                        .expect("JSON round-trip of a reachable state");
                }
                _ => {
                    // The `Crdt` envelope carries ORSet<String>; map u8 elements
                    // through strings and back.
                    let s: ORSet<String> = serde_json::from_value(
                        serde_json::to_value(&r[i]).unwrap(),
                    ).unwrap();
                    let bytes = Crdt::ORSet(s).to_msgpack().unwrap();
                    let Crdt::ORSet(back) = decode(bytes.as_slice())
                        .expect("MessagePack round-trip of a reachable state")
                        .into_inner() else { unreachable!() };
                    r[i] = serde_json::from_value(serde_json::to_value(&back).unwrap()).unwrap();
                }
            }
            let [a, b, c] = &r;
            for s in [a, b, c] {
                prop_assert!(uni_crdt::Validate::validate(s).is_ok());
            }
            prop_assert_eq!(join(a.clone(), a), a.clone());
            prop_assert_eq!(join(a.clone(), b), join(b.clone(), a));
            prop_assert_eq!(join(join(a.clone(), b), c), join(a.clone(), &join(b.clone(), c)));
        }
    }
}
