//! Fuzz the snapshot manifest (`catalog/manifests/*.json`) decoder.
//!
//! Arbitrary bytes must decode to `Ok` or `Err`, never panic, and an
//! accepted value must re-encode and decode back to the same JSON (a decode
//! that is not a fixed point would let one load-save cycle change the
//! catalog).
#![no_main]
use libfuzzer_sys::fuzz_target;
use uni_common::core::snapshot::SnapshotManifest;

fuzz_target!(|data: &[u8]| {
    let Ok(value) = serde_json::from_slice::<SnapshotManifest>(data) else {
        return;
    };
    let first = serde_json::to_value(&value).expect("a decoded value re-encodes");
    let again: SnapshotManifest = serde_json::from_value(first.clone()).expect("re-encoded value decodes");
    let second = serde_json::to_value(&again).expect("re-encodes");
    assert_eq!(first, second, "decode is not a fixed point");
});
