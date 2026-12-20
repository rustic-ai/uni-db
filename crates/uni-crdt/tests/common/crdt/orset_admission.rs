// SPDX-License-Identifier: Apache-2.0
// Copyright 2024-2026 Dragonscale Team

//! ORSet decode admission table (#369 class), through BOTH JSON and
//! MessagePack, and through both the bare type and the `Crdt` envelope.
//!
//! | Payload                                   | Decision                      |
//! |-------------------------------------------|-------------------------------|
//! | all live dots covered by `vv`             | accept                        |
//! | dot counter above `vv[actor]`             | reject                        |
//! | dot counter 0                             | reject                        |
//! | one dot owned by two elements             | reject                        |
//! | live dot whose actor is absent from `vv`  | reject                        |
//! | `vv` covering removed dots                | accept                        |
//! | `vv` with no live dots                    | accept                        |
//! | empty dot bucket (`"x": []`)              | accept, normalized away       |
//! | zero `vv` entry                           | accept, normalized away       |
//! | missing `vv`                              | accept, recovered (warns)     |
//! | valid v1                                  | accept, upgraded              |
//! | mixed v1 + v2 fields                      | reject (typed)                |
//! | counter above `u64::MAX`                  | reject (does not parse)       |

use serde_json::{Value, json};
use uni_crdt::{Crdt, CrdtError, CrdtMerge, ORSet, decode};

fn x() -> String {
    "x".to_string()
}

/// Decodes `wire` (an ORSet `d` body) every way the system can: bare type via
/// JSON and MessagePack, and the `Crdt` envelope via `uni_crdt::decode` from
/// JSON, JSON text and MessagePack. All five must agree.
fn decode_all(wire: &Value) -> Result<ORSet<String>, Vec<String>> {
    let envelope = json!({"t": "os", "d": wire});
    let env_bytes = rmp_serde::to_vec_named(&envelope).expect("encodes");
    let bare_bytes = rmp_serde::to_vec_named(wire).expect("encodes");
    let env_text = envelope.to_string();

    let unwrap_os =
        |r: Result<uni_crdt::Validated<Crdt>, CrdtError>| -> Result<ORSet<String>, String> {
            match r.map(uni_crdt::Validated::into_inner) {
                Ok(Crdt::ORSet(s)) => Ok(s),
                Ok(other) => Err(format!("wrong variant {}", other.type_name())),
                Err(e) => Err(e.to_string()),
            }
        };
    let mut results: Vec<Result<ORSet<String>, String>> = vec![
        serde_json::from_value::<ORSet<String>>(wire.clone()).map_err(|e| e.to_string()),
        unwrap_os(decode(&envelope)),
        unwrap_os(decode(env_text.as_str())),
        unwrap_os(decode(env_bytes.as_slice())),
    ];
    // Bare MessagePack of a JSON-built v1 body carries its `Uuid` tags as
    // strings, while a typed MessagePack decode of the bare type wants 16-byte
    // arrays; stored v1 data always sits inside the `Crdt` envelope (covered
    // above), so the bare form is checked for v2 bodies only.
    if wire.get("elements").is_none() && wire.get("tombstones").is_none() {
        results
            .push(rmp_serde::from_slice::<ORSet<String>>(&bare_bytes).map_err(|e| e.to_string()));
    }
    let oks: Vec<&ORSet<String>> = results.iter().filter_map(|r| r.as_ref().ok()).collect();
    if oks.len() == results.len() {
        assert!(
            oks.iter().all(|s| *s == oks[0]),
            "decoders disagree on {wire}"
        );
        Ok(oks[0].clone())
    } else if oks.is_empty() {
        Err(results.into_iter().filter_map(Result::err).collect())
    } else {
        panic!("decoders disagree on acceptance of {wire}: {results:?}");
    }
}

fn assert_rejected(wire: Value, why: &str) {
    match decode_all(&wire) {
        Ok(s) => panic!("{why}: accepted {wire} as {s:?}"),
        Err(errs) => eprintln!("{why}: refused: {}", errs[0]),
    }
}

#[test]
fn admission_accepts_covered_dots() {
    let s =
        decode_all(&json!({"dots": {"x": [["a", 2]], "y": [["b", 1]]}, "vv": {"a": 2, "b": 1}}))
            .expect("accepted");
    assert!(s.contains(&x()));
}

#[test]
fn admission_rejects_dot_above_vv() {
    assert_rejected(
        json!({"dots": {"x": [["a", 2]]}, "vv": {"a": 1}}),
        "counter > vv",
    );
}

#[test]
fn admission_rejects_zero_counter() {
    assert_rejected(
        json!({"dots": {"x": [["a", 0]]}, "vv": {"a": 1}}),
        "counter 0",
    );
    assert_rejected(
        json!({"dots": {"x": [["a", 0]]}, "vv": {"a": 0}}),
        "counter 0, vv 0",
    );
}

#[test]
fn admission_rejects_dot_owned_by_two_elements() {
    assert_rejected(
        json!({"dots": {"x": [["a", 1]], "y": [["a", 1]]}, "vv": {"a": 1}}),
        "shared dot",
    );
}

#[test]
fn admission_rejects_actor_missing_from_vv() {
    assert_rejected(
        json!({"dots": {"x": [["a", 1]]}, "vv": {}}),
        "actor absent, empty vv",
    );
    assert_rejected(
        json!({"dots": {"x": [["a", 1]]}, "vv": {"b": 3}}),
        "actor absent",
    );
}

#[test]
fn admission_accepts_vv_covering_removed_dots() {
    let s =
        decode_all(&json!({"dots": {"x": [["a", 1]]}, "vv": {"a": 5, "b": 2}})).expect("accepted");
    assert!(s.contains(&x()));
}

#[test]
fn admission_accepts_vv_without_dots_and_it_absorbs() {
    let empty = decode_all(&json!({"vv": {"a": 2}})).expect("accepted");
    assert!(empty.is_empty());
    let mut stale = decode_all(&json!({"dots": {"x": [["a", 2]]}, "vv": {"a": 2}})).expect("ok");
    stale.merge(&empty);
    assert!(
        !stale.contains(&x()),
        "a dots-free vv records x's dot as observed-removed"
    );
    assert_eq!(stale, empty);
}

#[test]
fn admission_normalizes_empty_buckets_and_zero_vv_entries() {
    let s = decode_all(&json!({"dots": {"x": [], "y": [["a", 1]]}, "vv": {"a": 1, "z": 0}}))
        .expect("accepted");
    let canonical = decode_all(&json!({"dots": {"y": [["a", 1]]}, "vv": {"a": 1}})).expect("ok");
    assert_eq!(
        s, canonical,
        "empty bucket and zero vv entry carry no meaning"
    );
    let back = serde_json::to_value(&s).unwrap();
    assert!(back["dots"].get("x").is_none() && back["vv"].get("z").is_none());
}

#[test]
fn admission_recovers_missing_vv() {
    let s = decode_all(&json!({"dots": {"x": [["a", 2]]}})).expect("compat recovery");
    assert!(s.contains(&x()));
}

#[test]
fn admission_accepts_and_upgrades_v1() {
    let s = decode_all(&json!({
        "elements": {"x": ["6f9619ff-8b86-d011-b42d-00cf4fc964ff"],
                     "dead": ["7f9619ff-8b86-d011-b42d-00cf4fc964ff"]},
        "tombstones": ["7f9619ff-8b86-d011-b42d-00cf4fc964ff"]
    }))
    .expect("accepted");
    assert!(s.contains(&x()) && !s.contains(&"dead".to_string()) && s.len() == 1);
}

#[test]
fn admission_rejects_mixed_v1_v2_with_typed_error() {
    let wire = json!({
        "dots": {"x": [["a", 1]]}, "vv": {"a": 1},
        "elements": {"y": ["6f9619ff-8b86-d011-b42d-00cf4fc964ff"]}
    });
    assert_rejected(wire.clone(), "mixed v1/v2");
    let err = decode(&json!({"t": "os", "d": wire})).unwrap_err();
    assert!(
        matches!(err, CrdtError::Invalid(_)),
        "typed refusal, got {err:?}"
    );
}

#[test]
fn admission_rejects_counter_beyond_u64() {
    let text = r#"{"t":"os","d":{"dots":{"x":[["a",18446744073709551616]]},"vv":{"a":1}}}"#;
    assert!(matches!(decode(text), Err(CrdtError::Serialization(_))));
}

/// Invariant failures are `Invalid`; unparseable payloads are `Serialization`.
#[test]
fn admission_errors_are_typed() {
    let invalid = decode(&json!({"t": "os", "d": {"dots": {"x": [["a", 2]]}, "vv": {"a": 1}}}));
    assert!(matches!(invalid, Err(CrdtError::Invalid(_))), "{invalid:?}");
    let garbage = decode(&json!({"t": "os", "d": {"dots": 7}}));
    assert!(
        matches!(garbage, Err(CrdtError::Serialization(_))),
        "{garbage:?}"
    );
}

// --- external-review probes -------------------------------------------------

/// PROBE (reproduced on 5fcfeb3e8, fixed): the v1 upgrade minted a fresh
/// actor per decode, so two decodes of the SAME stored v1 bytes disagreed on
/// dot identity; a remove on one copy, merged with the other, resurrected x.
#[test]
fn v1_double_decode_remove_then_merge_stays_removed() {
    let v1 = json!({"elements": {"x": ["6f9619ff-8b86-d011-b42d-00cf4fc964ff"]}, "tombstones": []});
    for msgpack in [false, true] {
        let dec = || -> ORSet<String> {
            if msgpack {
                let bytes = rmp_serde::to_vec_named(&json!({"t": "os", "d": v1})).unwrap();
                match decode(bytes.as_slice()).unwrap().into_inner() {
                    Crdt::ORSet(s) => s,
                    other => panic!("expected ORSet, got {other:?}"),
                }
            } else {
                serde_json::from_value(v1.clone()).unwrap()
            }
        };
        let mut one = dec();
        let two = dec();
        assert_eq!(
            one, two,
            "two decodes of the same v1 bytes must be the same state"
        );
        one.remove(&x());
        one.merge(&two);
        assert!(!one.contains(&x()), "x resurrected (msgpack={msgpack})");
    }
}

/// v1 replicas that share a tag: a tombstone on one keeps the removal against
/// the other, which still holds the tag live.
#[test]
fn v1_tombstone_on_one_replica_removes_against_another() {
    let tag = "6f9619ff-8b86-d011-b42d-00cf4fc964ff";
    let live: ORSet<String> = serde_json::from_value(json!({"elements": {"x": [tag]}})).unwrap();
    let mut removed: ORSet<String> =
        serde_json::from_value(json!({"elements": {"x": [tag]}, "tombstones": [tag]})).unwrap();
    removed.merge(&live);
    assert!(!removed.contains(&x()));
}

/// PROBE: missing-vv recovery (#233 compat) is inherently lossy, and this
/// pins the documented limit. The recovered vv is derived from surviving
/// dots, so an actor whose every dot was removed is forgotten, and a stale
/// snapshot that still holds such a dot resurrects its element. When the
/// removing actor still has a surviving dot, the removal holds.
#[test]
fn missing_vv_recovery_limit() {
    // Removal holds: actor `a` still vouches through y's dot (a,2).
    let mut orig: ORSet<String> = ORSet::new();
    orig.add(x());
    let stale = orig.clone();
    orig.remove(&x());
    orig.add("y".to_string());
    let half = json!({"dots": serde_json::to_value(&orig).unwrap()["dots"].clone()});
    let mut rec: ORSet<String> = serde_json::from_value(half).unwrap();
    rec.merge(&stale);
    assert!(
        !rec.contains(&x()),
        "a surviving dot of the remover keeps the removal"
    );

    // Documented loss: x was added by replica A (actor a), y by replica B; A
    // removes x. Dropping vv forgets `a` entirely, so the stale A snapshot
    // brings x back.
    let mut a: ORSet<String> = ORSet::new();
    a.add(x());
    let stale_a = a.clone();
    let mut b = a.fork();
    b.add("y".to_string());
    a.merge(&b);
    a.remove(&x());
    let half = json!({"dots": serde_json::to_value(&a).unwrap()["dots"].clone()});
    let mut rec: ORSet<String> = serde_json::from_value(half).unwrap();
    rec.merge(&stale_a);
    assert!(
        rec.contains(&x()),
        "documented limit: missing-vv recovery forgets removals by actors with no surviving dot"
    );
    // With the vv present, the same merge keeps x removed.
    let mut full = a.clone();
    full.merge(&stale_a);
    assert!(!full.contains(&x()));
}
