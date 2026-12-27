//! Fuzz the schema catalog (`catalog/schema.json`) decoder and its validation.
//!
//! Arbitrary bytes must decode to `Ok` or `Err`, never panic. For an accepted
//! catalog:
//! - decode is a fixed point (re-encode, decode, re-encode gives the same
//!   JSON), so one load-save cycle cannot change the catalog;
//! - the schemaless registry (validated on decode) never hands a held id to a
//!   new name;
//! - `Schema::validate_ids` either refuses the catalog or every label and
//!   declared edge type id names one entry, outside the schemaless id space.
#![no_main]
use libfuzzer_sys::fuzz_target;
use std::collections::HashSet;
use uni_common::core::schema::Schema;

fuzz_target!(|data: &[u8]| {
    let Ok(schema) = serde_json::from_slice::<Schema>(data) else {
        return;
    };
    let first = serde_json::to_value(&schema).expect("a decoded schema re-encodes");
    let again: Schema = serde_json::from_value(first.clone()).expect("re-encoded schema decodes");
    assert_eq!(first, serde_json::to_value(&again).unwrap(), "decode is not a fixed point");

    let mut registry = schema.schemaless_registry.clone();
    let held: HashSet<u32> = registry.all_type_ids().into_iter().collect();
    let name = "\u{0}fuzz-fresh-name";
    if !registry.contains(name) {
        let fresh = registry.get_or_assign_id(name);
        assert!(!held.contains(&fresh), "registry handed held id {fresh:#x} to a new name");
    }

    if schema.validate_ids().is_ok() {
        let label_ids: HashSet<u16> = schema.labels.values().map(|l| l.id).collect();
        assert_eq!(label_ids.len(), schema.labels.len(), "validated labels share an id");
        let type_ids: HashSet<u32> = schema.edge_types.values().map(|t| t.id).collect();
        assert_eq!(type_ids.len(), schema.edge_types.len(), "validated edge types share an id");
        assert!(schema.edge_types.values().all(|t| t.id & 0x8000_0000 == 0));
    }
});
