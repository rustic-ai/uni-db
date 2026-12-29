# RFC: 7.0.0 storage and search fixes, and 8.0.0 on Lance 16

> **State on 2026-12-29:** Part I shipped in 7.0.0. Part II, Lance 16 for 8.0.0, is open.

- **Date:** 2026-12-26
- **Baseline:** main `c6e3f2aec` (Lance 14.0.2, DataFusion 54.1, Arrow 58.4, object_store 0.13 and 0.14)
- **Target of part II:** Lance 16.0.0 (rc.3 today), DataFusion 55, Arrow 59

**Evidence marks.** **[M]** measured. **[R]** read in code. **[U]** unverified. Paths are under `crates/`. `manager.rs` and `index_manager.rs` are in `uni-store/src/storage/`; `lance.rs`, `lance_branch.rs` and `branched.rs` in `uni-store/src/backend/`. Sizes: S, M, L.

## 1. Summary

**7.0.0** stays on Lance 14 and fixes defects that lose data or give wrong answers today. **8.0.0** moves to Lance 16, takes Lance out of the public Rust API, and adds speed work that must meet a stated figure to ship.

| | 7.0.0 | Size | Effect today |
|---|---|---|---|
| F1 | Forks keep their files | M | Cleanup deletes files that forks read. Permanent loss |
| F2 | Damage check, moved and copied stores | M | "Not found", without a cause |
| F3 | Canonical local paths | S | Same store, two addresses |
| F4 | Text search finds every match | S | Edits, deletes and new labels hide matches, up to all of them |
| F5 | Vector index metric, build and status | M | Cosine ranked by L2; compaction of a label blocked |
| F6 | Nested forks from before 5.0.0 | S | Text and vector search fail |
| F7 | Multi-vector refine default | S | Matches missed |
| F8 | Small fixes | S | Random `drop_fork` errors; five languages refused |

Not in 7.0.0: section 11.

| 8.0.0 | Size | Section |
|---|---|---|
| Port to Lance 16 | M | 12 |
| Full-text ranking under Lance's new rule | M | 13 |
| Multi-vector defaults | S | 14 |
| Internals out of the Rust API; object_store 0.14 | M | 16 |
| Removals | S | 17 |
| Five speed items, each with a figure to meet | S to M | 18 |

Decisions needed: section 22.

### Why two releases

- Lance 15.0.0 gives wrong rows for some filtered Boolean text searches; 14.0.2 and 16 rc.3 do not [M]. Lance 16 is not final. A trial port to rc.3 passes our tests (section 12).
- Arrow and DataFusion types are in the plugin traits, so moving them breaks Rust callers.
- F1, F4 and F5 are in released versions and should not wait.

# Part I: 7.0.0

## 2. F1: forks keep their files

### 2.1 Defect

Lance branches (our forks) read files of the parent table. Lance 14 cleanup recognises them only if the base path stored in the branch equals the table's address **as text**. Open the store through a symlink, a relative path or `file://`, and cleanup deletes the files once they pass the retention time (7 days by default). 14 of the 15 changes of spelling tried lost the fork; a trailing slash is harmless [M]. Released versions are affected. The primary graph keeps its data; only forks lose files.

A second route needs no change of path: cleanup that runs after a branch is cloned and before it is recorded does not see it. Shown with Lance alone on 14.0.2, 15.0.0 and 16 rc.3 [M]; not reproduced in uni-db. **The upgrade does not close it.**

### 2.2 Pins

A **pin** is a Lance tag on main at the version a branch starts from, **named like the branch**. Cleanup keeps tagged versions whatever the spelling. The pin is made before the branch and removed after it.

With pins set by hand, forks and nested forks survived in all three spelling pairs tried; without them all were lost [M].

```rust
// uni_store::fork
/// The branch's own name; cut behind a hash if over MAX_REF, keeping `fork_{id}_`.
pub fn pin_name(branch: &str) -> Cow<'_, str>;

// backend/lance_branch.rs
/// Ok if the pin is already at `version`; RefConflict if at another.
async fn pin_fork_point(main: &Dataset, branch: &str, version: u64) -> Result<()>;

pub async fn create_branch(uri, branch, parent_version) {
    let mut main = open_for_refs(uri).await?;
    pin_fork_point(&main, branch, parent_version).await?;      // 1
    fail_point!("fork::branch-after-pin");
    main.create_branch(branch, parent_version, None).await?;   // 2
}
pub async fn delete_branch(uri, branch) {
    // 1 delete the branch; "no such branch" no longer returns early
    fail_point!("fork::branch-before-unpin");
    // 2 delete the pin; RefNotFound is success, any other failure an error
}
```

- All routes already go through these two functions: creation, first write, label migration, rollback, drop, cascade, recovery.
- `create_branch_from` (nested forks) makes no pin: the ancestor's pin covers its files on main [M].
- A pin at another version is never moved, since it could serve a live branch.
- User tags sit on the fork's branch, so `list_fork_tags`, `ForkTagged` and `untag_fork` do not see pins. `BACKUP` already leaves out `_refs/tags/fork_*`.

| Crash after | Left behind | Repaired by |
|---|---|---|
| Pin | Pending fork, pin | `rollback_branches` |
| Branch of a later table, unregistered | Branch, pin | Next write; if the fork is dropped first, 2.4 |
| Branch deleted | Tombstoned fork, pin | Recovery repeats `delete_branch` |

### 2.3 Cleanup hold

A cleanup already running may have listed the tags just before a pin is written.

```rust
// StorageBackend; no default body, so wrappers must forward it
fn hold_cleanup(&self) -> CleanupHold;   // released on drop
```

`create_fork_2pc` holds it from before `flush_and_capture_fork_point` until its branches exist, `ensure_branch_for_new` from before `current_version`. `optimize_table` skips cleanup meanwhile. Primary is not blocked. A running cleanup spares the published version and all later ones, so also the captured one [R].

### 2.4 Existing forks

```rust
// ForkRegistryFile; a missing file loads as true
#[serde(default)] pub fork_points_pinned: bool,

// uni_store::fork::recovery
pub async fn pin_fork_points(registry, tables: &[String], branching) -> PinReport;
```

At a writable open, if the flag is unset, for each table (16 at a time):

1. Pin every branch of main that has no pin, at its recorded parent version. If that version is gone, log it.
2. Delete a pin whose fork is not in the registry **and** that has no branch.
3. Keep a branch no registry entry names, with its pin, and log it: the registry may have been lost.
4. Set the flag through `ForkRegistryHandle`.

A failure leaves the flag unset and the open goes on under the guard (2.5). Every step can be repeated. Older releases drop the unknown field when they rewrite the registry, so the pass runs again after they made or dropped a fork.

**The open order must change.** Background compaction starts (`uni/src/api/mod.rs:3052`) before the fork registry is loaded (`:3912`). The registry load, `set_write_fence` and this pass move to just before `start_background_compaction`.

### 2.5 Guard

In `optimize_table`, before `cleanup_old_versions` (`lance.rs:1574`): if a branch of main has no pin and another base path than the table's address, skip cleanup and warn. Compaction still runs. A failed lookup is an error, not "none". The price is disk space until that fork is dropped.

### 2.6 Cost

| | [M], local disk |
|---|---|
| Pin | About 1 ms per table |
| First open, 40 tables with 5 forks each | 281 ms, once |
| Cleanup of one table, 100 forks | 57 ms (64 without pins) |
| Cleanup of one table, 500 forks | 1,481 ms (583 without pins) |
| Object stores | Unmeasured |

Pins hold no more disk than an intact fork does today.

## 3. F2: damage check, moved and copied stores

```rust
// uni_common::core::fork
pub enum ForkState { Sound, AtRisk, Damaged, Moved, Copied }
pub struct ForkTableCheck {
    pub table: String, pub state: ForkState, pub base: String, pub pinned: bool,
    pub missing_data: usize, pub missing_deletions: usize,
    pub missing_indexes: Vec<String>, pub example: Option<String>,
}
pub struct ForkCheck { pub name: String, pub state: ForkState, pub tables: Vec<ForkTableCheck> }

pub async fn check_forks(&self, name: Option<&str>) -> Result<Vec<ForkCheck>>;   // Uni
UniError::ForkDamaged { name: String, state: ForkState, tables: Vec<String>, missing: usize }
```

Python: `check_forks(name=None)` on `Database` and `AsyncDatabase`; `UniForkDamagedError` with the same fields. CLI: `uni fork check [NAME] --path P`, read-only, exit code 1 unless all are sound.

The inherited base path is compared with the table's directory by device and inode (Windows: canonical path; object stores: address):

| Base path | Files | Pin | State |
|---|---|---|---|
| Does not exist | - | - | Moved |
| Another directory | any | - | Copied: reads the other store |
| This one | missing | - | Damaged |
| This one, other text | there | no | At risk |
| This one | there | yes, or same text | Sound |

- **A damaged fork still opens** where it can, so its other tables can be saved. The check runs when opening a fork, or reading one, fails with a not-found error, and `ForkDamaged` replaces that error. For this, `lance.rs:755` must keep Lance's error as the source instead of its text.
- If `vertices` itself lacks a file the fork cannot open; today that is a `UniInternalError` [M].
- A copy fails nowhere, so each fork open compares the base path of `vertices` and warns.
- An index counts as missing only if it covers live fragments. It loses no rows; the message points to a rebuild.
- In 8 queries over missing files each gave an error, never a wrong answer [M]. Lost files cannot be rebuilt.

**Documentation** (`features/forks.md`): keep the path, or leave a symlink, or promote and drop forks before a move; copy with `BACKUP`; a bind mount at another path in a container counts as a move.

## 4. F3: canonical local paths

```rust
// uni_store::location
/// Absolute, symlinks resolved; only absolute if the result is not UTF-8.
pub fn real_dir(dir: &Path) -> Result<PathBuf>;
```

Used in `Uni::build` after `ensure_dir`, a hybrid store's local half included, and in `StoreLocation::resolve` for `Local` and `File`. A `file://` address stays a URL with a canonical path. Object stores do not change. `Uni::uri()` returns what the caller gave. This also repairs reads that fail when the process changes its working directory.

**It ships with F1 or not at all.** Alone it changes the address of every store opened through a symlink or a relative path, and so causes the loss for their forks.

Case-insensitive file systems [U] and bind mounts may keep two spellings; the pins cover them.

## 5. F4: text search finds every match

### 5.1 Defect

20 rows match. N higher-ranked rows are edited so that they no longer match, or deleted. Rows found, default settings, same on 6.0.0 and main [M]:

| N | Unflushed: top 1 / 10 / 20 | Flushed: top 1 / 10 / 20 |
|---|---|---|
| 5 | 0 / 5 / 15 | 1 / 10 / 20 |
| 100 | 0 / 0 / 0 | 0 / 0 / 20 |
| 300 | 0 / 0 / 0 | 0 / 0 / 0 |

It lasts until compaction removes the old rows. Flat vector and sparse search were right in the same test; other vector indexes, hybrid search and forks were not run.

**A second defect: a label not flushed yet.** If another label was flushed before it, matches are missing until its own first flush. Five short texts, four of them matches, same on 6.0.0 and main, with and without an index [M]:

| Search | Found before the flush | After |
|---|---|---|
| `graph database` | 3, all scored 0.5 | 4, ranked |
| `"graph database"` (phrase) | **0** | 2 |
| `graph!` | **0** | 4 |

Three causes [R]. The first two are in `fts_search_parsed`:

1. **Flushed.** The loop that widens the search past superseded rows stops at `8 * k` (`manager.rs:7293`).
2. **Unflushed.** `merge_l0_text_scores` removes flushed hits that an unflushed row overwrote or deleted, after the search was cut to `k`. Nothing widens.
3. **New label.** `ReadCutBackend` (`read_cut_view.rs:421`) scores such rows with `compute_text_relevance`, which splits at spaces and knows no phrases, `AND` or `-`.

### 5.2 Fix

Do what `vector_search` does (`manager.rs:6534`):

```rust
/// Vids whose flushed row an unflushed one hides from a search on `property`.
fn shadowed_vids(ctx: &QueryContext, label: &str, property: &str, filtered: bool) -> HashSet<Vid>;
```

- Extract it from `vector_search`; dense and text search both use it. The text path passes the source property of a derived column.
- Text search asks for `want = k + shadowed` and calls `search_latest_row_versions` (`:7512`), which widens without a cap until `want` rows are left or the backend has no more, and checks the deadline.
- `Reader::Unpublished` calls `score_documents`, as the other paths do. So does the trait's default body (`traits.rs:745`); `compute_text_relevance` is deleted.
- `full_text_search_with_unstored` returns scores of unflushed rows beside the hits; the closure keeps those of the last round. `search_latest_row_versions` stays the only widening loop.

Cost: nothing without edits. After an edit of n matching rows the search may read n more hits.

**Tests**, `uni/tests/common/vector_search/visible_rows.rs`: against a brute-force oracle, N of 0, 5, 100, 300 by k of 1, 10, 20, by edit, delete, relabel and filter, by flushed, unflushed and mixed, for every search kind (with 41 versions of one row among the cases), on primary and a fork. The rows of the first table above fail today. `bugs/fts_rank_survives_flush.rs` gets the second table, for a label flushed after another.

## 6. F5: vector index metric, build and status

### 6.1 Defects

| # | Defect | Evidence |
|---|---|---|
| a | An index that is not `Online` loses its metric, and search ranks by L2. Also **healthy** indexes during a background rebuild (39 of 39 searches), after a reopen on dimension 8 or 100, on forks, and in the threshold | [M] |
| b | `create_vector_index_inner` (`index_manager.rs:673`) fills in defaults after the build, so Lance gets 0 sub-vectors and refuses, from 256 rows on | [M] |
| c | Below 256 rows Lance accepts the 0 and the index is `Online`. **Once the table has grown, every compaction of the label fails** (100 rows, then 400 more) | [M] |
| d | `default_sub_vectors` gives 16 below dimension 128 even where 16 does not divide it. For 2, 8, 20, 50 and 100 the default index can never be built | [M] |
| e | The statement reports success; the failure is only logged (`index_manager.rs:991`) | [M] |

### 6.2 The declaration decides meaning, the status decides use

```rust
// uni-common/src/core/schema.rs; replaces vector_index_for_property and
// sparse_index_for_property, so that every call site has to choose
/// What was declared, whatever the artifact's state; an `Online` one first.
pub fn declared_vector_index(&self, label: &str, property: &str) -> Option<&VectorIndexConfig>;
pub fn declared_sparse_index(&self, label: &str, property: &str) -> Option<&SparseVectorIndexConfig>;
/// Only where the artifact must exist.
pub fn online_vector_index(&self, label: &str, property: &str) -> Option<&VectorIndexConfig>;
```

| Consumer | Uses |
|---|---|
| `manager.rs:6462` (dense), `:6732` (multi-vector) | declared |
| Score and threshold: `vector_knn.rs:675,755`; `search_procedures.rs:1632,1729,2373` | declared |
| Embedding model of a text query: `search_procedures.rs:986,1077,1136`; sparse IDF: `manager.rs:6868` | declared |
| MUVERA candidates: `search_procedures.rs:554`; plugin handle: `df_planner.rs:3425` | online |
| `resolve_source_type` (`similar_to.rs:172`) | no caller: delete |

Lance gets the metric with each search and scans exactly where no index has it [M].

### 6.3 Build

1. Resolve the defaults **before** the build. A stored value that does not divide the dimension is replaced.
2. `default_sub_vectors`: the smallest divisor of the dimension that is at least `min(dim, 16)` below 128, and `ceil(dim / 8)` from 128 on. 64 and 384 keep their value; 100 gives 20. All 14 dimensions tried build [M]. The unit test that pins 16 for 8, 127 and 1031 changes, since those cannot be built.
3. An explicit statement whose build fails records `Stale` and returns the error. Too few rows is not a failure.
4. `optimize_table` works index by index, returns `failed_indexes`, and always reaches `finish_commit`. One bad index no longer blocks the others or the record of a finished commit. `restore_label_indexes` goes on past a failure and returns the first error.

### 6.4 Existing stores

Answers are right at once, on read-only handles too. For speed, a writable open also rebuilds a `Stale` vector index with no artifact, and a PQ index that covers no fragment over at least 2^bits rows. If that fails the index becomes `Failed`, so later opens do not repeat it.

**Tests**, `vector_search/index_metric.rs`, all failing today: `metric_holds_in_every_status`, `default_index_over_existing_rows` (all kinds, dimensions 2 to 300, 5 to 300 rows, reopened), `small_index_does_not_block_compaction`, `stale_index_is_rebuilt_at_open`, and `failed_build_is_reported` in a `_resilience` module.

## 7. F6: nested forks from before 5.0.0

Lance 11 recorded the immediate parent as the place of an inherited index; the files are where it was built. Text and vector search on a fork of a fork fail with "Not found". Counts and property lookups are right.

**Fix: correct the entry**, one commit per table.

```rust
// ForkBranching (backend/branching.rs)
async fn repair_inherited_indexes(&self, table: &str, branch: &str) -> Result<IndexBaseRepair>;
pub struct IndexBaseRepair { pub repaired: Vec<String>, pub missing: Vec<String> }
```

1. For each index entry with a `base_id`, list its folder there. A failed listing is an error, not "empty".
2. If empty, look in the other base paths and the branch. Found nowhere: report it as missing (F2).
3. Commit `Operation::CreateIndex` with the right `base_id`, as `publish_on_branch` does.

It runs in `UniInner::at_fork`, on writable handles, for forks with a parent fork, before F2's check. On an error it warns and the fork opens. A read-only open writes nothing; its error says to open the fork once from a writable handle. A store written by 4.1.1 then answered both searches, in 2 to 24 ms per table [M]. Object stores: [U].

Rejected: rebuilding. It works, but forks already made below stay broken [M].

## 8. F7: default refine factor for multi-vector search

Only the single-vector path applies the default. `multivector_search` (`manager.rs:6718`) resolves `default_refine_factor(..).unwrap_or(12)` when the caller gave none and an index is declared, and clamps to 1,000 candidates, since each reads a whole document. An explicit value is kept.

Recall@10, hard synthetic corpus [M]: PQ 0.28 to 0.59, RQ 0.31 to 0.68, flat 0.30 to 0.67, for 28 to 42% more CPU. Long documents: [U]. `muvera_fde_candidates` ignores its default too and gets the same change with a recall test.

## 9. F8: small fixes

- **`drop_fork` in parallel** fails at random: 47 of 180 deletes in Lance [M]. A mutex per table in the backend's `delete_branch`; the pin is removed under it. Creation needs no lock.
- **Stop words** of Arabic, Greek, Romanian, Tamil and Turkish are refused though Lance has the lists. Delete `language_has_builtin_stop_words`.
- **Withdrawn library versions:** `serde`, `serde_core`, `serde_derive` to 1.0.230, `pin-project-lite` to 0.2.19.

## 10. Order, tests, release

1. F1 with F3 and F8's `drop_fork`, since they share `lance_branch.rs` and the open path. F5 beside it.
2. F6, then F2, which reports what F6 cannot repair.
3. F4, F7 and the rest of F8.
4. One common build, then the full local CI: workspace, TCK, failpoints, Python, LocalStack fork tests.

F1 and F5 both change `optimize_table`; one person merges them.

**Fork tests**, `uni/tests/common/fork/`: `fork_path_spelling` (all pairs, changed working directory, move and back; 14 pairs fail today), `fork_point_pins` (hidden, removed on drop and cascade, long names, unpinned store, orphans, missing version), `fork_point_pins_recovery` (failpoints), `fork_check` (five states; typed error from open, scan and stream), `fork_concurrent_drop`, and `inherited_index_base` in `uni-store`.

**What users notice:** a failed vector index build is now an error; cosine results change where L2 was used; `uni_common`'s two index lookups are renamed; the first writable open may take longer. All go into the release notes, with the advice to run `uni fork check`.

**New AGENTS.md rules:**

- `lance_branch::{create_branch, delete_branch}` alone make and delete branches off main; they pin first and unpin last.
- What was declared about an index is read with `declared_*`; status decides only whether an artifact is used.
- One failing index never stops the others, nor the record of a commit made.
- A search widens only through `search_latest_row_versions`, and asks for `k` plus the shadowed rows.

## 11. Left out of 7.0.0

| Problem | Why |
|---|---|
| A sparse-vector column with missing values can become unreadable after compaction (2 of 5 runs of one workload) | Data intact; Lance 15 and later read it. No read batch size is safe. A number before the two lists, or an empty vector for a missing one, avoids it in 4 of 4 seeds, but changes the stored layout for good. **Known issue** |
| Memory requests far above the data size (12.6 GB for a 6 MiB store) | A dictionary cap of 1 MiB still asks for 3.9 GB, makes some repeated text about 6 times larger and does nothing for old files. **Known issue**; fixed from Lance 15 on |
| Two commits to replace a fork's table | No caller reaches it with rows [R] |

# Part II: 8.0.0

All results in sections 12 to 15 come from a trial port to `16.0.0-rc.3`, made on main without the fixes of part I.

## 12. The port (M)

### 12.1 Result

| Check on 16 rc.3 [M] | Result |
|---|---|
| CI clippy, format, 14 static guards | Clean |
| Workspace tests | 11,021 of 11,022. One timed out beside another build; alone it passes in 35 s |
| openCypher TCK, Locy TCK, both modes each | 3,928 of 3,928; 581 of 581 |
| Failpoints | 369 of 369 |
| S3 emulator, S3 and Azure smoke, forks included | 48 of 48 |
| Python: `uni-db`, `uni-pydantic`, stubs | 1,736 and 482 pass, 20 skipped |
| Ignored fork tests, with both soaks | 11 of 12. `second_handle_observes_fork_created_elsewhere` asserts behaviour we decided not to support |
| `cargo deny` | Refuses only the git source |

Not run: 16.0.0 final, real cloud stores, macOS, Windows, loom, miri, fuzz, the instruction-count gate.

### 12.2 Steps

One commit: no smaller step both compiles and ranks correctly. No stored format changes, no migration, no new crash point.

| # | Change | Note |
|---|---|---|
| 1 | `lance`, `lance-index`, `lance-linalg` 16.0.0; new direct dependency `lance-datafusion-exec`; DataFusion 55.3, Arrow 59.3; `rust-version = "1.98"` | From crates.io only |
| 2 | Lock files: root, `fuzz`, examples. `object_store` needs `--precise 0.14.3`; cargo does not lift a locked 0.14.2 | |
| 3 | `ExecutionPlan::apply_expressions` on 39 operators | Six hold expressions: GraphScan, GraphShortestPath, OptionalFilter, SubqueryJoin, LocyGenerate, GraphProcedureCall. A wrong "none" compiles silently: add a guard |
| 4 | `GroupsAccumulator`: `merge_batch` without filter, `convert_to_state` required (`df_udfs.rs`, `float_cmp.rs`) | `convert_to_state` has no test: add one |
| 5 | `PhysicalPlanningContext` in 14 calls; `replace_children` for the deprecated `with_new_children` in 7 | Mechanical |
| 6 | `enable_migration_aggregate = false` in `datafusion_session_config` | 12.3 |
| 7 | Full-text ranking | 13 |
| 8 | `attach_scan_stats` counts an index as used by `SCALAR_INDEX_EVALUATIONS_METRIC` | 16 reports no load for an index already in memory, so `index_scans` read 0 |
| 9 | Multi-vector defaults | 14; not in the trial |
| 10 | Four tests use a binary literal as "cannot be pushed down". It now can; use a duration | |

### 12.3 DataFusion's new aggregation streams

DataFusion alone [M]:

| | 54.1 | 55.3 default | 55.3, option off |
|---|---|---|---|
| Aggregate that cannot spill, 57 memory limits: reports its own error | 57 | 34 | 57 |
| `DISTINCT` and `sum`, 100k groups: lowest limit that answers | 0.5 MB | 1.25 MB | 0.5 MB |
| The same with a text key | 0.5 MB | 2.25 MB | 0.5 MB |

No wrong result in any run. The option will be removed upstream [R], so this is a bridge: report the lost error with the reproduction, and test again at each DataFusion release.

### 12.4 Why not 15.0.0 first

`alpha AND w1` with a filter returned 1 row of 7 through uni-db, and `alpha -w1` returned 4 or 49 rows of 43 [M]. 14.0.2 and 16 rc.3 are right. The test `fts_groups_with_mixed_filter` guards it.

## 13. Full-text ranking (M)

From 15 on, Lance scores words and phrases on the whole column, unindexed rows included, whatever the filter. `lance_fts.rs` scores unflushed rows and must follow the same rule, or the order changes at a flush. Groups (`AND`, `OR`, `NOT`) keep the older rule, in Lance too.

```rust
// backend/types.rs; replaces (u64, String)
pub struct UnstoredDoc { pub id: u64, pub text: String, pub admitted: bool }
```

| Rule | Without it |
|---|---|
| Rows the filter refuses reach the backend with `admitted: false`: counted for words and phrases, not for groups, never returned | Scores move at a flush (0.859 to 0.835) |
| The whole-column rule needs posting format V2 in every segment | 0.570 becomes 1.254 at a flush on a V1 index |
| Hits are keyed by `_rowaddr` | Every search with unflushed rows fails |
| Equal scores are ordered by row address | Open order |

V1 is common: uni-db 2.3 to 3.4 wrote it. A store from the released 3.4.0 kept its scores across flushes on 16 [M].

**Cost of a filtered search**, 100,000 indexed rows of short text, wall ms (CPU ms) [M]:

| Unindexed rows | Filter admits | 14.0.2 | 16 |
|---|---|---|---|
| 0 | all / 0.1% | 6.5 (15) / 4.9 (13) | 7.4 (14) / 5.0 (11) |
| 10,000 | all / 0.1% | 30 (105) / 7 (19) | 16 (48) / 15 (44) |
| 100,000 | all / 0.1% | 175 (949) / 13 (42) | 50 (420) / 47 (421) |

Every unindexed row is now read, whatever the filter. Extending the index once a number of rows are unindexed would bound this. Proposed: 10,000, after measuring the cost of the extension.

`lance_fts.rs` copies Lance's private planning rules and must be read again at every Lance update. A public call for "score with these extra documents" would remove it: ask upstream.

## 14. Multi-vector defaults (S)

The search in Lance 15 and 16 finds fewer true matches at the settings we pass. 20,000 documents of 30 vectors, 256 partitions, recall@10, Lance alone [M]:

| Index | Setting | 14.0.2 | 16 |
|---|---|---|---|
| PQ | none (today) | 0.935 | **0.810** |
| PQ | refine 12 | 0.992 | 0.963 |
| PQ | refine 12, nprobes 64 | 0.992 | 0.995 |
| Flat | none / refine 12 / both | 0.962 / 0.998 / 0.997 | 0.860 / 0.987 / 0.997 |
| RQ | none / refine 12 / both | 0.972 / 0.998 / 0.998 | 0.890 / 0.990 / 0.998 |

F7 brings refine 12 in 7.0.0. 8.0.0 adds `nprobes = max(20, partitions / 4)` where the caller gave none. On 16 both together cost less CPU than refine 12 alone does on 14 for PQ (90 against 150 ms), and more for RQ (113 against 98).

A quarter of the partitions rests on one partition count. **Ships when** recall@10 is at least 0.95 against exact MaxSim through uni-db, for the three kinds, at three partition counts and on one real corpus.

## 15. Compatibility

**Stores, both ways** [M]. One build made a store with eight index kinds, forks, a tag, JSON and undeclared labels. Then both wrote in turns: add, change, delete, new property, fork, compaction, rebuild. After every turn both builds gave the same answers to 16 queries, on primary and on a fork, whichever began.

So 14 could still open a store 16 had written. New test: no table we write carries a feature flag of bit 18 or higher, since 14 refuses those. The release notes promise nothing beyond what that test holds.

**What users notice:**

| Change | Who | |
|---|---|---|
| Scores and order of text searches change where rows are unindexed | Text search | Behaviour |
| An index from 2.3 to 3.x keeps the older ranking until rebuilt | Text search | Behaviour |
| Text search speed, section 13 | Text search | Both ways |
| Internals hidden, Arrow 59, DataFusion 55, Rust 1.98 | Rust and plugin users | Breaking |
| `index_scans` counts indexes already in memory | Metrics | Fix |
| **Python module grows from 266 to 365 MB**, compressed (about the wheel) from 104 to 141 MB; `dist` profile, linked with mold | Python | Regression |

The growth is Lance's own code, 42 to 128 MB [M]. It was measured in the `release` profile; the published `dist` profile is unmeasured. Report it upstream before the release.

**Forks:** pins, cleanup hold and the pass at open stay. The guard of 2.5 can go, since 15 and later compare paths correctly. Azure addresses of the form `az://account/container` are unverified for forks on 16.

### 15.1 Why the Python module grows

Measured on the `dist` profile with symbols kept (`lance-eval/size/`). Machine code grows from 206 to 290 MB.

- **Repeated copies, about 52 of the 83 MB.** Lance's async functions are compiled again in each of our crates that reaches them: `uni-store`, `uni-query`, `uni-bulk`, `uni-plugin-host`, `uni-db` and the binding. The commit path (41 kB) and the vector index open path (83 kB) are in the module 7 times each. Copies that differ only in the crate they were compiled for take 17 MB on Lance 14 and 69 MB on Lance 16.
- **Lance itself, most of the rest.** Its own copy grows from 26 to 40 MB, above all index building for each pair of index type and quantizer.

Folding identical functions at link time does not help: `--icf=safe` is already on for local builds, and `--icf=all` saves 1%. The copies call each other, so they are not byte-identical.

Candidate, not tested: put the calls into Lance behind functions of `uni-store` that return a boxed `dyn Future`, so that only `uni-store` compiles them. The most it can save is the 69 MB of copies before compression. Test it on the trial port first; the same change would shrink the module on Lance 14, by at most 17 MB.

## 16. Rust API and object_store (M)

`uni_db` re-exports whole engine crates, so every Lance update is a breaking change.

| Item | Decision |
|---|---|
| `uni_db::{store, query_crate, algo_crate, storage, runtime, query, algo}` | Behind the feature `internals`, without promise |
| `uni_db::{common, core}` | Stay |
| Functions returning a Lance `Dataset` or `Fragment` | `pub(crate)`, or `internals` where tests call them |
| Other engine crates | Published as now; documented as internal, no semver promise |
| Plugin traits | Keep Arrow and DataFusion types: wrapping them would copy about 40 signatures |
| `uni_plugin::{call, convert, handles, metered, adapters, adapter_common}` | `#[doc(hidden)]` |

```rust
// uni-plugin/src/lib.rs
/// The Arrow and DataFusion this release is built with. Use these, not your own dependency.
pub use arrow;
pub use datafusion;
```

**Contract for plugin authors:**

1. A new Arrow or DataFusion major comes only with a uni-db major.
2. A Lance or object_store update is not breaking.
3. A plugin built on another version fails to compile, never at run time.
4. WebAssembly, Extism, Rhai and Python plugins are unaffected.

A guard, rule `public-types`, refuses Lance and object_store types in `pub` items of `uni`, `uni-common`, `uni-plugin`, `uni-bulk` and `uni-fork`. Our own tests get the feature from a self dev-dependency without a version, which publishing strips.

**object_store 0.14:** change the workspace version and delete the alias (`uni-store/Cargo.toml:14,78`, `lance_directory.rs:48`). Add the client keys `read_timeout` and `disable_system_certificates` to `PUBLIC` in `location.rs`. The two `deny.toml` exceptions for `quick-xml` go with 0.13.

## 17. Removals (S)

- `lance_refs.rs`, the three `open_for_refs` and their guard rule: fixed in `lance-io` 15. The `Café` end-to-end tests stay.
- `rollback_table(table, target, expected)` uses Lance's `restore_from(expected)`. A commit made between the judgement and the rollback is now a conflict error; today it is overwritten [R]. Callers: `manager.rs:1717`, `snapshot/restore.rs:202`, `uni-bulk/src/flush_intent.rs:971`.

## 18. Speed

None of these is built. Each ships only if it meets its figure; otherwise it is left out. None changes the stored format.

| | Change | Size | Ships if |
|---|---|---|---|
| 18.1 | Search without the `_deleted` prefilter | S | p50 without dead rows 1.8 times faster; no cell over 1.3 times slower; recall down by at most 0.005 |
| 18.2 | Compaction target of 256k rows | S | Bytes written down 25%; scans at most 5% slower |
| 18.3 | No rewrite of an unchanged label | S | A pass over an unchanged store writes under 1 MB, in a quarter of the time |
| 18.4 | Scalar indexes on fork reads | S | A point read on a 100k-row fork takes at most twice primary's p50 |
| 18.5 | `ORDER BY .. LIMIT` with late fetch | M | 300k rows, k = 10: 2 times faster; no cell over 5% slower |

### 18.1 Search without the `_deleted` prefilter

Every search reads the whole `_deleted` column first. Tombstones have no vector or text, and superseded rows are dropped afterwards anyway.

```rust
// manager.rs; replaces search_latest_row_versions
async fn search_visible_rows<F, Fut>(&self, table: &str, want: usize, user: FilterExpr,
    hwm: Option<u64>, ctx: Option<&QueryContext>, search: F) -> Result<Vec<RecordBatch>>;
```

1. Search with the caller's filter only.
2. Drop rows that are deleted, superseded or not visible. If `want` are left, or none was dropped, done.
3. Otherwise search once more with the full filter, then double the fetch until `want` are left or the table is exhausted.

A batch without `_deleted` or `_version` becomes an error. Lance alone, today against this [M]: vectors, 1M rows, 16.9 against 4.2 ms; text, 300k rows, 5.0 against 1.24 ms. A bitmap index on `_deleted` was slower (6.7 ms), needs upkeep and keeps the `_version` filter.

### 18.2 and 18.3 Compaction

`target_rows_per_fragment` becomes 256 × 1024. Label tables gain only with 18.3, because `compact_vertices` (`compaction.rs:164`) rewrites each on every full pass: 27.5 MB, then 10.8 MB, for an unchanged store of 50,000 rows [M]. With 18.3 it first reads `_vid`, `_version` and `_deleted` under the table lock, and keeps the table if there is nothing to merge.

Lance's binary copy is not used: it keeps each flush's small pages, and scans took 46 ms against 15 [M].

### 18.4 Scalar indexes on fork reads

Remove `use_scalar_index(false)` (`lance.rs:360`, `lance_branch.rs:313, 381`). Needs F6. A read-only handle cannot repair, so it keeps the flag for a table whose inherited index is unreadable.

### 18.5 `ORDER BY .. LIMIT` with late fetch

A physical pass, last in `finish_physical` (`df_planner.rs:1247`). The scan reads only sort and filter columns; a new `LateFetchExec` above the sort reads the rest for the k winners.

- **Applies to** a sort with a fetch over one labelled scan, if a deferred column is text, a list or a vector and `4k < rows`. Any other plan stays as it is.
- **A commit between the two reads** could mix two versions of a row. The fetch therefore reads the sort and filter columns again. If one differs, or a row is gone, the original plan runs instead; nothing was returned yet.
- Sort order, NULLs, unflushed rows, pins, forks and conflict detection go through the same code as today.

Lance 16's ordered index scan is not used: it orders stored versions below our merge.

## 19. Order and gates

1. Start on the release candidate, in a branch: sections 12 to 14, 16, 17.
2. Then 18.1; 18.2 with 18.3; 18.4; 18.5.
3. When 16.0.0 is on crates.io: read Lance's planner rules again, repeat 12.1, and add the instruction-count gate, loom, miri, fuzz and the wheels.
4. Merge only then.

**New tests:** filtered groups; unflushed scores against Lance's, for no index, V1 and V2; first flush of a later label; feature flags; stores both ways; multi-vector recall; `an_unchanged_label_is_not_rewritten`; late fetch on and off, and with a commit between the reads; all searches against the brute-force oracle of F4.

**AGENTS.md:** drop the `open_for_refs` rule. Add: unflushed text goes to the backend with its filter verdict; `search_visible_rows` replaces `search_latest_row_versions` in the F4 rule; `public-types`; late fetch. Correct "Phase 5a", which says that fork reads use scalar indexes; they do only from 18.4 on.

## 20. Later, and not planned

| Later | Why not now |
|---|---|
| Vector search for many rows as one batch | 33 to 1.3 ms per query in Lance, but L |
| N-gram index for `CONTAINS` | 55 times faster on rare short text, 1.3 to 2.6 otherwise; L |
| Zone map on `_version`; index rows at flush | 4 to 12 times; needs its own design |
| Fill derived columns with `add_columns` | Unmeasured |
| 5-bit RQ with refine 3 | Index 32% smaller at equal recall |

Not planned: file format 2.2 (single-row reads 1.5 times slower), stable row ids (wrong answers with mixed versions), Transaction V2, retention policies, external index plugins, covering fields, clustering, FM and bloom indexes.

#364 stays open: it needs DataFusion 56, which needs Arrow 60. Under the contract of section 16 that is a 9.0.0.

## 21. Risks

| Risk | Answer |
|---|---|
| F1 changes how forks are made, dropped and recovered | Failpoint tests at every step; pin before branch |
| Forks already damaged cannot be repaired | F2 names them; release notes say so |
| 16.0.0 is late, or differs from rc.3 | The work waits in the branch; 7.0.0 does not depend on it |
| Lance 15 was slower at fetching rows: 1,000 by id 22%, vector search 8 to 10%. Unmeasured on 16 | The performance gate decides |
| Cloud: only emulators were run. Google storage never | Stated in the release notes |

## 22. Decisions needed

| # | Question | Proposed |
|---|---|---|
| 1 | Start the 7.0.0 fixes, F1 to F8? | **Decided: yes** |
| 2 | May a failed vector index build be an error? Scripts that ran past it will stop | **Decided: yes** |
| 3 | May the first writable open rebuild vector indexes that were never built? It can take long on large tables | **Decided: yes** |
| 4 | Is 1.5 s of cleanup per table acceptable with 500 forks? | Yes |
| 5 | Should uni-db rewrite the paths inside a moved store? | No: report it. A wrong guess would tie forks to another store |
| 6 | Start 8.0.0 on the release candidate, in a branch? | Yes, after 7.0.0 |
| 7 | Hide `uni_db::store` and `uni_db::query` without a deprecation release? | Yes, 8.0.0 is breaking anyway |
| 8 | Is a wheel larger by a third acceptable, if Lance does not shrink? | Yes, if the change in 15.1 does not remove most of it |
| 9 | Extend text indexes by themselves after 10,000 unindexed rows? | Measure first |
