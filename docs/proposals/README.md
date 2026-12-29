# Proposals

Designs, plans, reviews and measurements, one file each. They are records: a file describes the code of its date, and
later code may differ. `docs/UNI_BLACK_BOOK.md` describes the code as it is.

Each file starts with its state. When a proposal ships, update that line and move its row here.

## Open, or open in part

| Document | State |
|---|---|
| [Proposal: Group Commit on the WAL Flush Seam](group_commit.md) | Not built. Its measurement decided against it on local storage; to be looked at again for a log on an object store. |
| [Proposal: text-to-graph extraction with kniv v7 (`uni.nlp.*`)](kniv_v7_nlp_extraction_2026_11_07.md) | Phases 1 to 3 and 2b shipped in 5.1.0. Phases 4 (a Locy operator) and 5 (extraction on write) are open. |
| [Constrained hypothetical queries for #317](locy_business_actions_317.md) | Proposed. Nothing is built; issue #317 is open. |
| [Proposal: correct, complete object-store support](object_store_support_2026_11_20.md) | Phases A to D and the backup of phase E shipped in 6.0.0. The rest of phase E is open. |
| [RFC: 7.0.0 storage and search fixes, and 8.0.0 on Lance 16](rfc_7_0_fixes_and_8_0_lance_16_2026_12_26.md) | Part I shipped in 7.0.0. Part II, Lance 16 for 8.0.0, is open. |
| [RFC: Close six defect classes in code, in the compiler and in the test framework](rfc_class_remediation_test_framework_2026_12_19.md) | Phases 1 to 4 shipped in 7.0.0. Phase 5, mutation testing, is not set up; #364 waits for DataFusion. |
| [First-class simulation — unifying the ephemeral-world substrate (2026-07-23)](simulation_first_class_2026-07-23.md) | Proposed. Only the scratch transaction it builds on (`Session::scratch`) shipped, in 3.2.0. |
| [Test Harness & Benchmark Strategy](test_harness_and_benchmarks_2026-08-11.md) | C1, C2, C4, B1 and B4 shipped, most in 4.0.0. Open: C3 (a general serializability checker), the text retrieval part of B3, and the comparison of B2 (LDBC) with reference answers. The performance gate B1 waits for a new baseline. |
| [Test Harness & Benchmarks — Phased Implementation Plan](test_harness_implementation_plan_2026-08-12.md) | Phases 1 to 10 and 13 were carried out by 4.0.0, phases 11 and 12 in part. The rest is in `test_harness_track_e_poa_2026-08-25.md`. |
| [Track E — Plan of Action](test_harness_track_e_poa_2026-08-25.md) | E0, E1, E2a and E5 are done (4.0.0). Of E3 (LDBC) the loader and the 14 queries exist; the comparison with reference answers, published figures, the graph algorithms and a nightly lane are open, as are E2b (text retrieval quality) and E4 (serializability checker). |

## Shipped

| Document | State |
|---|---|
| [Cleanup Audit — Sequenced Execution Plan](cleanup_sweep_2026-07-31.md) | Tiers 0 and 1 shipped in 3.2.0. Tiers 2 to 5 are not tracked here any more. "Uncommitted" below describes the day of writing. |
| [Uni codebase correctness review](codebase_review_2026_10_26.md) | The findings were fixed in 5.0.0; see `review_fixes_2026_10_26.md`. |
| [Columnar traversal hydration](columnar_traversal_hydration_2026-08-29.md) | Shipped in 4.0.0; issue #209 is closed. |
| [Finding silent wrong answers by class, not by customer report](correctness_class_harness_2026-09-28.md) | W1 to W6 shipped in 5.0.0. |
| [Documentation review against the code (2026-11-22, uni-db 6.0.0)](docs_review_2026_11_22.md) | The findings were fixed in 6.0.0. |
| [Documentation remediation — audit findings and sequenced execution plan](documentation_remediation_2026-08-06.md) | Shipped in 3.3.0. |
| [Documentation remediation — plan of action](documentation_remediation_plan_2026-08-07.md) | Shipped in 3.3.0. |
| [Documentation synchronization review — 2026-10-27](documentation_sync_2026_10_27.md) | Shipped in 5.0.0. |
| [Duplication / dead-code / simplification audit — 2026-07-30](dup_dead_simplify_audit_2026-07-30.md) | Partly carried out in 3.2.0 and 3.3.0; the rest was dropped or taken over by `cleanup_sweep_2026-07-31.md`. |
| [Proposal: Capability-based embedding alias model (fixes #129 + #130)](embedding_alias_capability_model.md) | Shipped in 2.5.0. |
| [Unifying the two entity encodings](entity_encoding_unification_2026-09-05.md) | Shipped in 4.0.0. Since 7.1.0 a map is an element only as the engine itself writes one. |
| [Fail-open remediation: the workspace remainder — plan — 2026-09-06](fail_open_workspace_remediation_2026-09-06.md) | Shipped in 4.0.0. |
| [Remaining follow-up triage — 2026-10-25](followup_triage_2026_10_25.md) | The corrections shipped in 5.0.0. Issue #317 is open. |
| [GraphCompute × uniscape stepped-dynamics — requirements analysis and design response](graphcompute_dynamics_requirements_response_2026-07-25.md) | Shipped in 3.2.0. Open: one output row for each node that a program creates (§50). |
| [`floor` and `mod` for the GraphCompute op vocabularies](graphcompute_floor_mod_2026-07-28.md) | Shipped in 3.2.0. |
| [GraphCompute Pluggability Gaps — Source Verification](graphcompute_pluggability_gaps_verification_2026-07-22.md) | The gaps it confirms were closed in 3.2.0. |
| [GraphCompute — a guest-authorable coarse-kernel graph API (2026-07-10)](graphcompute_plugin_api_2026-07-10.md) | Shipped in 3.0.0. |
| [GraphCompute — guest projection & property parity (2026-07-19)](graphcompute_projection_parity_2026-07-19.md) | Shipped in 3.2.0. |
| [Guest-authorable stateful graph compute — a holistic redesign (2026-07-20)](guest_stateful_compute_2026-07-20.md) | Shipped in 3.2.0. |
| [Index keys: scalar indexes for nested and opaque property types (2026-11-23)](index_keys_2026_11_23.md) | Shipped in 6.0.0. |
| [Index keys: implementation proposal (2026-11-23)](index_keys_implementation_2026_11_23.md) | Shipped in 6.0.0. |
| [#233 — the remaining work, triaged against source — 2026-09-06](issue_233_remaining_work_2026-09-06.md) | Carried out in 4.0.0. |
| [Issue #302: remove Locy's unconditional Candle dependency](issue_302_candle_dependency_2026_10_27.md) | Shipped in 5.0.0. |
| [Issue review: one-off or class? — 2026-09-01](issue_class_review_2026-09-01.md) | The classes were worked through in 4.0.0. |
| [Open-issue triage and reprioritization — 2026-09-03](issue_triage_2026-09-03.md) | Worked through in 4.0.0. "Unpushed" below describes the day of writing. |
| [Triage of issues #302–#317 (2026-10-23)](issue_triage_2026_10_23.md) | Worked through in 5.0.0. #317 is open. |
| [Follow-up: #310, #311 and #317](issues_310_311_317_followup.md) | #310 and #311 were fixed in 5.0.0. #317 is open. |
| [Lance 13 upgrade validation](lance_13_upgrade_2026_10_26.md) | Shipped in 5.0.0; replaced by Lance 14 in 5.2.0. |
| [Plan: upgrade Lance 13.0.0 to 14.0.2](lance_14_upgrade_2026_11_14.md) | Shipped in 5.2.0. |
| [Remediation plan for the LDBC SNB findings — 2026-08-27](ldbc_findings_remediation_2026-08-27.md) | Shipped in 4.0.0, except the comparison with a reference engine (track 0), which was not started. |
| [Remediation plan for the LDBC SNB SF1 readiness run — 2026-09-13](ldbc_findings_remediation_2026-09-13.md) | Tier 0 and the memory findings of tier 1 shipped in 4.0.0. The other items are not tracked here any more. |
| [Locy IS-reference binding: catch and close the #300 class](locy_binding_plan_issue_300.md) | Shipped in 5.0.0. |
| [Locy contract drift: one rule, several meanings](locy_contract_drift_class_2026-10-09.md) | Shipped in 5.0.0, L5 and L6 included. |
| [Issue #162 — recursive FOLD loses child multiplicity: analysis and fix scoping](locy_recursive_fold_consumer_2026-08-07.md) | Shipped in 3.3.0. |
| [`REQUIRE`: a definitional threshold for recursive Locy rules (#265)](locy_require_definitional_threshold.md) | Shipped in 4.0.0. |
| [Proposal: what the resolution program still pays for](locy_resolution_cost_2026_11_14.md) | Shipped in 5.2.0. |
| [Proposal: scoring a similarity pairing without per-pair overhead (#330)](locy_similarity_join_330.md) | Step 1 shipped in 5.2.0; the measurement closed the rest. Reading a vector index from a rule is issue #335, which is open. |
| [Design Proposal: Multi-vector (late-interaction / ColBERT) storage + MaxSim retrieval](multivector_colbert_maxsim.md) | Shipped in 2.3.0. |
| [Design Proposal: OGM `hybrid_search()` builder (dense + text + sparse)](ogm_hybrid_search.md) | Shipped in 2.5.0. |
| [Open issues plan (2026-10-17)](open_issues_plan_2026_10_17.md) | Shipped in 5.0.0. "Uncommitted" below describes the day of writing. |
| [Open items after PR #318 (2026-10-22)](open_items_2026_10_22.md) | Shipped in 5.0.0. "Uncommitted" below describes the day of writing. |
| [Cypher parser backtracking issue and repair status](parser_backtracking_2026_10_27.md) | Shipped in 5.0.0. |
| [Pattern-comprehension decorrelation: what landed, and why the rest is blocked](pattern_comprehension_decorrelation_2026-09-07.md) | The part described as landed shipped in 4.0.0. 7.0.0 plans correlated subqueries as joins where it can. |
| [Perf-class audit — measurements (2026-10-17)](perf_class_measurements_2026_10_17.md) | Measurements; the changes they led to shipped in 5.0.0. |
| [Uni performance review](performance_review_2026_10_26.md) | The findings were fixed in 5.0.0; see `review_fixes_2026_10_26.md`. |
| [Plugin Compute ABI — closing the third-party graph-compute gap](plugin_compute_abi_2026-07-13.md) | Phases 0 to 4 shipped in 3.0.1. |
| [uni-db Plugin Framework — Gaps Review (2026-07-07)](plugin_framework_gaps_2026-07-07.md) | Shipped in 3.0.0, except what §0.3 leaves open. |
| [Rust and Python public API parity review](python_api_parity_2026_10_27.md) | Shipped in 5.0.0. |
| [Systematic fix/enhancement plan: Python plugin ABI gaps (issue #150 and beyond)](python_plugin_abi_gaps_2026-07-16.md) | Shipped in 3.2.0. |
| [Uni review corrections](review_fixes_2026_10_26.md) | Shipped in 5.0.0. |
| [Uni correctness and performance triage](review_triage_2026_10_26.md) | The findings were fixed in 5.0.0; see `review_fixes_2026_10_26.md`. |
| [RFC: 7.0.2, the 29 reproduced bugs and the classes behind them](rfc_7_0_2_correctness_2026_12_28.md) | Carried out, as 7.1.0 (not released yet). What it leaves for 8.0.0 is open. |
| [Sparse Vectors (SPLADE / learned-sparse) — Storage, Indexing & Hybrid Retrieval](sparse_vectors_splade.md) | Shipped in 2.4.0, first published as 2.4.1. |
| [Test Harness Track — Plan of Action](test_harness_track_poa_2026-08-24.md) | Carried out in 4.0.0; what is left is in `test_harness_track_e_poa_2026-08-25.md`. |
| [Landing plan — `fix/unlabelled-source-narrowing`, 2026-09-14](unlabelled_source_branch_landing_2026-09-14.md) | Landed; shipped in 4.0.0. |
| [Vacuous-fixture test audit (#205)](vacuous_test_audit_2026-09-07.md) | Carried out in 4.0.0. |

## Research that led to no change

| Document | State |
|---|---|
| [bbtree applications in Uni: investigation and evaluation](bbtree_evaluation_2026_10_26.md) | Research, closed. bbtree was not adopted. |
| [bbtree follow-up: measured collection and L0 experiments](bbtree_followup_2026_10_26.md) | Research, closed. bbtree was not adopted; the crate is used by benchmarks only. |
| [L0 property index: BTreeMap versus bbtree](bbtree_l0_comparison_2026_10_26.md) | Research, closed. The L0 property index stays a `BTreeMap`. |
| [Column pruning — what is left, and whether a general pass is the answer](column_pruning_spike_2026-08-28.md) | Research, closed. It advised against a general pass in 4.0.0. 7.0.0 added a narrower one, which drops unread columns where rows are multiplied (`planner/required.rs`). |

## Raw output

The folders beside the documents hold the raw output of the measurements and test runs a document of the same name
cites.
