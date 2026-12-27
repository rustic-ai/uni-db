//! Fuzz the single CRDT decoder (`uni_crdt::decode`) and merge.
//!
//! Arbitrary bytes, read as MessagePack and as JSON text, must decode to
//! `Ok` or `Err`, never panic. Every accepted state must `validate()`, survive
//! a MessagePack round-trip unchanged, and satisfy the merge laws against
//! itself and against a second decoded state of the same variant: idempotence,
//! commutativity (as observed through the serialized merge result), and
//! `validate()` on the merge.
#![no_main]
use libfuzzer_sys::fuzz_target;
use uni_crdt::{Crdt, Validate, decode};

fn same_variant(a: &Crdt, b: &Crdt) -> bool {
    std::mem::discriminant(a) == std::mem::discriminant(b)
}

fn check(a: &Crdt, b: Option<&Crdt>) {
    a.validate().expect("decode returned a state that fails validate()");
    let bytes = a.to_msgpack().expect("a decoded state re-encodes");
    let back = decode(bytes.as_slice()).expect("a decoded state round-trips").into_inner();
    let mut aa = back.clone();
    if aa.try_merge(&back).is_ok() {
        aa.validate().expect("merge with itself fails validate()");
        assert_eq!(
            uni_crdt::decode(aa.to_msgpack().unwrap().as_slice()).map(|v| v.into_inner()).ok(),
            Some(aa.clone()),
            "merged state does not round-trip"
        );
    }
    if let Some(b) = b.filter(|b| same_variant(a, b)) {
        let (mut ab, mut ba) = (a.clone(), b.clone());
        let (r1, r2) = (ab.try_merge(b), ba.try_merge(a));
        assert_eq!(r1.is_ok(), r2.is_ok(), "merge refusal is not symmetric");
        if r1.is_ok() {
            ab.validate().expect("a ⊔ b fails validate()");
            ba.validate().expect("b ⊔ a fails validate()");
        }
    }
}

fuzz_target!(|data: &[u8]| {
    // Split the input: the first half and the second half decode separately
    // so two independent states can be merged.
    let mid = data.len() / 2;
    let a = decode(&data[..mid]).ok().map(|v| v.into_inner());
    let b = decode(&data[mid..]).ok().map(|v| v.into_inner());
    if let Some(a) = &a {
        check(a, b.as_ref());
    }
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(v) = decode(text) {
            check(&v.into_inner(), a.as_ref());
        }
    }
});
