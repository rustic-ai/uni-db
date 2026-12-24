// Consolidated integration-test harness: all groups link into a single
// binary instead of one-binary-per-file, cutting link steps.
#![allow(dead_code, unused_imports)]

#[path = "it/conformance_wasm.rs"]
mod conformance_wasm;
#[path = "it/example_wasm_geo_e2e.rs"]
mod example_wasm_geo_e2e;
#[path = "it/example_wasm_net_e2e.rs"]
mod example_wasm_net_e2e;
#[path = "it/guest_error_codes.rs"]
mod guest_error_codes;
#[path = "it/instantiate_minimal_component.rs"]
mod instantiate_minimal_component;
#[path = "it/manifest_callout.rs"]
mod manifest_callout;
#[path = "it/optional_world_exports.rs"]
mod optional_world_exports;
#[path = "it/pooled_instance_isolation.rs"]
mod pooled_instance_isolation;
