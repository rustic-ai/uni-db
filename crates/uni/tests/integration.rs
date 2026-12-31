// Consolidated integration-test binary: every test group links into one binary
// to minimize compile/link time. Each group's sources live under tests/common/<group>/.
//
// `recursion_limit` is hoisted here (was a crate-level attr on the former `perf`
// shim); it applies harmlessly to the whole binary. The SSI suites are always
// compiled now (SSI is a runtime `UniConfig::ssi_enabled` toggle, default on);
// `ssi_default_semantics` opts out per-database to pin the legacy ssi-off path.
//
// NOTE: `reranker_integration` is intentionally NOT merged — CI builds it with
// `--no-default-features --features provider-onnx-dynamic`, a feature set under
// which the default-feature-requiring groups here would fail to compile. It
// remains a standalone binary (tests/reranker_integration.rs).
#![recursion_limit = "256"]
#![allow(dead_code, unused_imports, clippy::all)]

#[path = "common/adjacency_budget.rs"]
mod adjacency_budget;
// Inputs accepted and then ignored: each is now honoured or refused.
#[path = "common/accepted_inputs/mod.rs"]
mod accepted_inputs;
#[path = "common/algo/mod.rs"]
mod algo;
// API-path differential (K3): every query through every API path.
#[path = "common/api_paths/mod.rs"]
mod api_paths;
#[path = "common/bugs/mod.rs"]
mod bugs;
// Runs a test in a child process: hangs, stack overflows and memory exhaustion.
#[path = "common/child_run.rs"]
mod child_run;
#[path = "common/crdt/mod.rs"]
mod crdt;
// Order-insensitive row-bag comparator shared by the metamorphic oracles.
#[path = "common/cypher_path/mod.rs"]
mod cypher_path;
#[path = "common/cypher_read/mod.rs"]
mod cypher_read;
#[path = "common/cypher_write/mod.rs"]
mod cypher_write;
#[path = "common/diff/mod.rs"]
mod diff;
#[path = "common/e2e/mod.rs"]
mod e2e;
#[path = "common/fork/mod.rs"]
mod fork;
// Metamorphic query-correctness oracles (G2 / Track B): query generator +
// renderer (`querygen`) and the TLP/NoREC oracles + seed (`metamorphic`), plus
// the shared order-insensitive row-bag comparator (`diff`) they depend on.
// (`gen` is a reserved keyword in edition 2024, hence `querygen`.)
#[path = "common/emulator_smoke.rs"]
mod emulator_smoke;
// Inputs a caller controls that ran code, hung or aborted the process.
#[path = "common/hostile_input/mod.rs"]
mod hostile_input;
#[path = "common/hybrid_localstack_e2e.rs"]
mod hybrid_localstack_e2e;
#[path = "common/index/mod.rs"]
mod index;
#[path = "common/l0_snapshot_e2e.rs"]
mod l0_snapshot_e2e;
#[path = "common/locy/mod.rs"]
mod locy;
#[path = "common/metamorphic/mod.rs"]
mod metamorphic;
// What statements and databases cost in memory; installs the counting allocator.
#[path = "common/memory/mod.rs"]
mod memory;
#[path = "common/perf/mod.rs"]
mod perf;
#[path = "common/querygen/mod.rs"]
mod querygen;
#[path = "common/runtime/mod.rs"]
mod runtime;
#[path = "common/scratch_tx.rs"]
mod scratch_tx;
#[path = "common/session_tx/mod.rs"]
mod session_tx;
// Shared infra for the SSI release-readiness suite (metrics capture, reopen
// harness, conflict assertions, invariant oracles). Must precede the modules
// that use it.
#[path = "common/arch_entity_identity.rs"]
mod arch_entity_identity;
#[path = "common/arch_fail_open.rs"]
mod arch_fail_open;
#[path = "common/bulk_autoembed.rs"]
mod bulk_autoembed;
#[path = "common/bulk_dual_write_resilience.rs"]
mod bulk_dual_write_resilience;
#[path = "common/bulk_isolation_resilience.rs"]
mod bulk_isolation_resilience;
#[path = "common/compaction_resilience.rs"]
mod compaction_resilience;
#[path = "common/crash_harness.rs"]
mod crash_harness;
#[path = "common/dense_resilience.rs"]
mod dense_resilience;
// Fault-model state machine (K1): seeded ops, real crashes, model check.
#[path = "common/failed_lookup_resilience.rs"]
mod failed_lookup_resilience;
#[path = "common/fault_model/mod.rs"]
mod fault_model;
#[path = "common/first_flush_resilience.rs"]
mod first_flush_resilience;
#[path = "common/fixture_shape/mod.rs"]
mod fixture_shape;
#[path = "common/multivector_resilience.rs"]
mod multivector_resilience;
// Paths in statements and addresses, and copies of stores.
#[path = "common/paths.rs"]
mod paths;
#[path = "common/plan_shape/mod.rs"]
mod plan_shape;
#[path = "common/sparse_resilience.rs"]
mod sparse_resilience;
#[path = "common/ssi_edge_history.rs"]
mod ssi_edge_history;
#[path = "common/ssi_edge_pinning.rs"]
mod ssi_edge_pinning;
#[path = "common/ssi_for_update.rs"]
mod ssi_for_update;
#[path = "common/ssi_hermitage.rs"]
mod ssi_hermitage;
#[path = "common/ssi_invariants.rs"]
mod ssi_invariants;
#[path = "common/ssi_l1_pinning.rs"]
mod ssi_l1_pinning;
#[path = "common/ssi_occ_e2e.rs"]
mod ssi_occ_e2e;
#[path = "common/ssi_read_path_matrix.rs"]
mod ssi_read_path_matrix;
#[path = "common/ssi_resilience.rs"]
mod ssi_resilience;
#[path = "common/ssi_stress.rs"]
mod ssi_stress;
#[path = "common/ssi_support/mod.rs"]
mod ssi_support;
#[path = "common/ssi_telemetry.rs"]
mod ssi_telemetry;
#[path = "common/ssi_write_set_matrix.rs"]
mod ssi_write_set_matrix;
#[path = "common/teeth/mod.rs"]
mod teeth;
// Backward-compat suite: opens databases with `ssi_enabled = false` to pin the
// last-writer-wins contract regardless of the global default (now SSI-on).
#[path = "common/ssi_default_semantics.rs"]
mod ssi_default_semantics;
#[path = "common/storage/mod.rs"]
mod storage;
#[path = "common/vector_search/mod.rs"]
mod vector_search;

// Folded-in former standalone test binaries (each was its own link step):
#[path = "common/auth/mod.rs"]
mod auth;
#[path = "common/connectors/mod.rs"]
mod connectors;
#[path = "common/graph_algo/mod.rs"]
mod graph_algo;
#[path = "common/hooks/mod.rs"]
mod hooks;
#[path = "common/loaders/mod.rs"]
mod loaders;
#[path = "common/plugin/mod.rs"]
mod plugin;
#[path = "common/reload/mod.rs"]
mod reload;
#[path = "common/triggers/mod.rs"]
mod triggers;
// Real test module (was tests/plugin_trust.rs), moved under common/ so it
// compiles into this binary instead of its own.
#[path = "common/plugin_trust.rs"]
mod plugin_trust;

// Folded-in vector / sparse / multivector / auto-embed suites (each was formerly
// a standalone `tests/*.rs` binary with its own crate link step). Every file is
// self-contained and wrapped as its own `mod`, so their heavy top-level helper
// duplication (`const DIM`, `fn build_corpus`, `async fn setup`, module-local
// `macro_rules!`, …) stays module-scoped and cannot collide.
//
// `reranker_integration` is deliberately NOT here: CI rebuilds it with
// `--no-default-features --features provider-onnx-dynamic`, which is mutually
// exclusive with the default static `provider-onnx` this binary compiles under.
#[path = "common/autoembed_multimodel.rs"]
mod autoembed_multimodel;
#[path = "common/autoembed_parity.rs"]
mod autoembed_parity;
#[path = "common/bge_m3_hybrid_3way.rs"]
mod bge_m3_hybrid_3way;
// Gated on the (default-on) static ORT feature; all tests are `#[ignore]` (loads
// a ~2.1 GB model), so it compiles here but never runs without an explicit model.
#[cfg(feature = "provider-onnx")]
#[path = "common/bge_m3_real_onnx.rs"]
mod bge_m3_real_onnx;
#[path = "common/binary_vector_ddl_type.rs"]
mod binary_vector_ddl_type;
#[path = "common/dense_index.rs"]
mod dense_index;
#[path = "common/embedding_alias_capability.rs"]
mod embedding_alias_capability;
#[path = "common/hybrid_autoembed.rs"]
mod hybrid_autoembed;
#[path = "common/issue_132_consolidation_hang.rs"]
mod issue_132_consolidation_hang;
#[path = "common/issue_134_followups.rs"]
mod issue_134_followups;
#[path = "common/issue_134_projection_readamp.rs"]
mod issue_134_projection_readamp;
#[path = "common/issue_135_post_flush_traversal_props.rs"]
mod issue_135_post_flush_traversal_props;
#[path = "common/map_ddl_type.rs"]
mod map_ddl_type;
#[path = "common/multivec_autoembed.rs"]
mod multivec_autoembed;
#[path = "common/multivector_index.rs"]
mod multivector_index;
#[path = "common/multivector_l0.rs"]
mod multivector_l0;
#[path = "common/multivector_maxsim.rs"]
mod multivector_maxsim;
#[path = "common/multivector_muvera.rs"]
mod multivector_muvera;
#[path = "common/multivector_snapshot.rs"]
mod multivector_snapshot;
#[path = "common/nlp_analyze.rs"]
mod nlp_analyze;
#[path = "common/nlp_extract.rs"]
mod nlp_extract;
#[path = "common/nlp_resolve.rs"]
mod nlp_resolve;
#[path = "common/recovery_index_no_rebuild.rs"]
mod recovery_index_no_rebuild;
#[path = "common/schemaless_multihop_intermediate_props.rs"]
mod schemaless_multihop_intermediate_props;
#[path = "common/sparse_autoembed.rs"]
mod sparse_autoembed;
#[path = "common/sparse_ddl_type.rs"]
mod sparse_ddl_type;
#[path = "common/sparse_index.rs"]
mod sparse_index;
#[path = "common/sparse_scoring.rs"]
mod sparse_scoring;
#[path = "common/value_fidelity.rs"]
mod value_fidelity;
#[path = "common/vector_recall.rs"]
mod vector_recall;
#[path = "common/xervo_provider_registration.rs"]
mod xervo_provider_registration;

#[path = "common/review_regressions.rs"]
mod review_regressions;
// Writes reported done and then lost, or committed in part.
#[path = "common/lost_writes/mod.rs"]
mod lost_writes;
// UNIQUE, NODE KEY, EXISTS and CHECK give one verdict on every write path.
#[path = "common/constraint_keys/mod.rs"]
mod constraint_keys;
#[path = "common/value_semantics/mod.rs"]
mod value_semantics;
// A typed error crosses the executor, plugin-host and Locy boundaries as
// the same `UniError` variant.
#[path = "common/typed_error_boundaries.rs"]
mod typed_error_boundaries;
// `uni.system.statistics_refresh` refreshes the planner's row counts.
#[path = "common/statistics_refresh_job.rs"]
mod statistics_refresh_job;
// A catalog saved before `required_for_writes` warns once at open.
#[path = "common/not_null_unrecorded_catalog.rs"]
mod not_null_unrecorded_catalog;
