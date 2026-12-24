// Consolidated integration-test binary: every test group links into one binary
// to minimize compile/link time. Each group's sources live under tests/common/<group>/.
//
// Feature-gated groups are gated here at the module level (previously each was a
// separate binary carrying a crate-level `#![cfg(...)]`):
//   - storage / fork_recovery require `lance-backend`
//   - ssi_occ_test requires `ssi`
// The auto-trait solver walks sqlparser's AST (reached through DataFusion's
// error type) when checking that a `tokio::spawn`ed future is `Send`. As of
// sqlparser 0.62 that graph is deep enough to blow the default limit --
// `overflow evaluating the requirement `Unique<ReplaceSelectElement>: Sync``.
// Same hoist, same value, as `crates/uni/tests/integration.rs`.
#![recursion_limit = "256"]

#[path = "common/bugs/mod.rs"]
mod bugs;
#[path = "common/cloud/mod.rs"]
mod cloud;
#[path = "common/cloud_integration_test.rs"]
mod cloud_integration_test;
#[path = "common/crdt/mod.rs"]
mod crdt;
#[path = "common/edge_crdt_replay_recovery.rs"]
mod edge_crdt_replay_recovery;
#[path = "common/layer_order.rs"]
mod layer_order;
// Failing storage-race regression repros. Gated on `failpoints` (the file
// itself carries `#![cfg(feature = "failpoints")]`) so the production seams it
// drives are compiled in.
// Crash consistency for the compaction path. Gated on `failpoints` (the file
// itself carries the attribute) so the seams it drives are compiled in.
#[cfg(feature = "failpoints")]
#[path = "common/compaction_resilience.rs"]
mod compaction_resilience;

#[cfg(feature = "failpoints")]
#[path = "common/flush_resilience.rs"]
mod flush_resilience;
// Property reads fail on a failed storage scan. Gated on `failpoints` (the
// file itself carries the attribute) so the injection seam is compiled in.
#[cfg(feature = "lance-backend")]
#[path = "common/fork_recovery/mod.rs"]
mod fork_recovery;
#[path = "common/property/mod.rs"]
mod property;
#[path = "common/property_cache_byte_budget.rs"]
mod property_cache_byte_budget;
#[cfg(feature = "failpoints")]
#[path = "common/property_scan_failure_resilience.rs"]
mod property_scan_failure_resilience;
#[path = "common/refused_write_leaves_no_trace.rs"]
mod refused_write_leaves_no_trace;
#[path = "common/ssi_occ_test.rs"]
mod ssi_occ_test;
// Content UIDs and stored key columns, pinned by value.
#[path = "common/stored_encodings.rs"]
mod stored_encodings;
#[cfg(feature = "lance-backend")]
#[path = "common/storage/mod.rs"]
mod storage;

// --- consolidated from former standalone binaries (see docs/test_layout.md) ---
#[path = "compaction_crdt_registry_dispatch.rs"]
mod compaction_crdt_registry_dispatch;
#[path = "l0_crdt_registry_dispatch.rs"]
mod l0_crdt_registry_dispatch;
#[path = "property_manager_registry_dispatch.rs"]
mod property_manager_registry_dispatch;
