# RFC: Close six defect classes in code, in the compiler and in the test framework

> **State on 2026-12-29:** Phases 1 to 4 shipped in 7.0.0. Phase 5, mutation testing, is not set up; #364 waits for DataFusion.

- **Date:** 2026-12-19
- **Baseline:** `984c1b691`
- **Issues:** #360 #361 #362 #363 #364 #365 #366 #367 #368 #369, plus the 14 further class members confirmed while verifying them (§2).

## 1. Summary

The ten issues filed on 2026-12-19 all reproduce at `984c1b691`. Nine of them are instances of six classes: the same wrong pattern written at many sites. Auditing those classes confirmed 14 further members, and some of them are worse than the issues as filed:

- a write executed through the read-only API;
- `COUNT {}` / `EXISTS {}` returning 0 / false over a populated label;
- a `CALL {}` cache that skips writes;
- a DDL that returned `Err` and is persisted anyway;
- a CRDT payload a client can write that defeats later removes.

The existing suite (TCK 3925/3926, SQLancer-style metamorphic, the Locy oracle, 58 failpoints, the crash harness, the plan-shape gate) missed every one of them, for a reason specific to each class (§3).

This RFC covers four things for each class:

1. **Code:** fix the class at its root, not at the reported site (§4).
2. **Compiler:** make the incomplete form fail to compile, or fail a static guard (§5).
3. **Test framework:** add the generator or oracle that searches the dimension where the class lives (§6).
4. **Acceptance:** list the repro tests that must turn green (§8).

## 2. Evidence

**Statuses used below:**
- **C (confirmed):** a test that asserts the correct behaviour fails at `984c1b691`.
- **K (candidate):** found by reading the code, not yet probed. Code-read candidates were wrong in 2 of 7 cases during the audit, so every K is probed before it is fixed.

### K1: error paths undo the drain, not the effects

| Member | Status | Measured |
|---|---|---|
| #366 primary WAL: put/serialize failure calls `restore_unflushed` (`wal.rs:34`, `:682`, `:707`) | C | Live reads give `[1,3]`; a crash and reopen give `[1,2,3]`. A retry gives `[1,2,2]`. |
| Fork WAL (same `WriteAheadLog`, `fork/wal.rs:59`) | C | Live reads give `[1,3]`; a **graceful** shutdown and reopen give `[1,2,3]`. No crash is needed. |
| `uni.schema.createLabel` changes the live catalog before failing (`ddl_procedures.rs:~213-245`) | C | The call returns `Err`. Even so, `label_exists` is true, and the label survives an unrelated commit and a reopen. |
| Same function: the fsync branch drops the batch while the put branch restores it (`wal.rs:719-754`) | C (code) | The two failure branches follow different policies. |
| Other `ddl_procedures` sites; Cypher DDL (`executor/write.rs` ~990-1451); `SchemaBuilder::apply` with failure points at `:505/:515/:543/:553` | K | |
| `put_with_timeout` timed out but the object landed (`wal.rs:698`, `store_utils.rs:33`) | K | A duplicate is possible with no later commit. |
| `merge_take` fails after the WAL is durable (`writer.rs:2387`) | K | A durable commit is reported as `Err`: the inverse of #366. |
| Schemaless edge-type interning during a rolled-back tx (`schema.rs:~1507`) | K | Leaves an orphan name. |

### K2: plan walkers that cover only some variants

About 20 of the 32 walkers over `LogicalPlan` and the AST end in a wildcard arm. `LogicalPlan` has about 72 variants.

| Member | Status | Measured |
|---|---|---|
| `check_read_only` (`uni-query/src/lib.rs:197`) misses `Clause::Foreach` | C | `Session::query` refuses `SET` but applies `FOREACH (… \| SET …)`. The write survives a flush. |
| `plan_contains_writes` (`df_graph/apply.rs:476`) misses Traverse and other variants | C | With 3 identical outer rows, `CALL { CREATE … MATCH … }` returns 3 rows but creates 1 node. |
| `collect_index_usage` / `collect_scanned_labels` / `collect_index_suggestions` (#362) | C | Index usage is missing under DISTINCT, SET, REMOVE, DELETE, UNWIND; the estimate falls back to 100. |
| FOREACH-body MERGE runs as CREATE, `on_match: _` (`executor/read.rs:3626`) | C | `FOREACH (x IN [1,1] \| MERGE (:N {k:x}))` creates 2 nodes (expected 1). ON MATCH is ignored. |
| `is_procedure_call` (`apply.rs:460`), `has_mutation_clause` (`expr_compiler.rs:4359`), `rewrite_for_fork_fusion` | K | |
| Pushdown gate/rewriter pairs that must stay in sync by hand (`is_scan_all_for`, `is_traverse_target`, `rewrite_target_reachable`, …) | K | Comments in the code record earlier dropped-predicate bugs. |
| `tx.query` authorization uses the same `validate_read_only_with` (`transaction.rs:704`) | K | A FOREACH write would be authorized as `"read"`. |

The child maps disagree with each other:
- `children()` (`planner.rs:2738`) ends in `_ => Vec::new()`.
- `input_mut` (`:2695`) ends in `_ => None`.
- `plan_children` (`executor/read.rs:1434`) is exhaustive.
- uni-cypher has no AST visitor at all.

### K3: planners and executors built from scratch lose configuration

Only 2 of the 19 non-test `QueryPlanner::new` sites are fully configured. 3 of the 15 executor setups have gaps that change answers.

| Member | Status | Measured |
|---|---|---|
| Expression-subquery planners without the plugin registry (`expr_compiler.rs:3505/4185`, `df_planner.rs:5733`, `read.rs:1808/2229/2253`) | C | `MATCH (n:CatLabel)` counts 3; `COUNT {…}` returns 0 and `EXISTS {…}` returns false. |
| `prepared.rs:190/312` and `profile_ast_internal` (`impl_query.rs:937`) built without params | C | `prepare("… LIMIT $k")` and `.profile()` both fail with "not a constant integer". `fetch_all` returns 2 rows. |
| Locy executors without `set_l0_manager` (`impl_locy.rs:1162/1970`) | C | On a read-only open with rows only in the WAL, Cypher counts 4 and Locy sees 1. |
| `Executor::profile` planner without cardinality or vouching (`core.rs:1296`, #365) | C | The estimate is 100 where the cardinality cache holds 32. |
| Procedure-host executor without `set_config` (`procedure_host.rs:474`) | C for config loss; strict-schema bypass not reproduced | `strict_schema` is enforced at a lower layer. The file sandbox has not been probed. |
| `base_planner` without `replacement_scans`; Locy planners without the registry | K | |

### K4: narrow-shape optimizations that fall back silently

| Member | Status | Measured |
|---|---|---|
| Subqueries planned once per outer row: `EXISTS {}` with a relationship (#360), `COUNT {}`, `COLLECT {}`, `CALL { WITH … }`, braces `EXISTS` | C | 17 plans at 16 rows; 129 at 128 rows. The pattern-predicate form and pattern comprehensions plan once. |
| No TopK under `SKIP` (#361), `WITH … ORDER BY … LIMIT` (a second, pushdown-free copy of limit planning at `df_planner.rs:2002`), or `DISTINCT … LIMIT` | C | The sort handles 4096 rows instead of skip+fetch. With SKIP, peak memory is 11.0 MB against 0.61 MB. |
| The DISTINCT plan puts the sort below a hash aggregate (Limit → Aggregate → Projection → Sort) | **C: silent wrong answer** | 50k rows, `max_query_memory` 12 MiB: `RETURN DISTINCT i.seq%7 AS g, i.seq AS k ORDER BY k DESC LIMIT 10` returns `[0,7,14,…]` (group-key order) instead of `[49999,…]`. `ORDER BY -k` returns the rows ascending. No error and no warning. When memory runs out, the `Single`-mode hash aggregate spills and merges back in group-key order (`row_hash.rs:545-594`). It keeps input order only in `Sorted` mode (`aggregates/mod.rs:1573`). Correct when memory is unlimited, which is the only setting existing tests use. Test: `q4_distinct_order_by_survives_aggregate`. |
| `ExplainOutput.warnings` is hard-coded empty (`planner.rs:11697`); `NoIndexForFilter` / `IndexUnavailable` are never constructed | C (code) | There are 22 silent `Ok(None)` declines across the `try_*` rewrites. |
| The `subquery_executions` counter misses the per-row path | C | It reads 0 for every per-row case. |

### K5: metrics that cannot say "unmeasured"

| Member | Status | Measured |
|---|---|---|
| 7 of 34 custom operators have no `metrics()` (#363 plus `OptionalSourceRowIdExec`, `PowerStepExec`, `GraphGatherStepExec`, `LocyGenerateExec`, `LocyModelInvokeExec`); `collect_plan_metrics_inner` maps `None` to 0 (`core.rs:1257-1272`) | C | 0 rows reported where 24 and 2560 passed through. |
| Parent operators time their children: `OptionalFilterExec` (`optional_filter.rs:716`); `GraphApplyExec` hides its input (`apply.rs:205`) | C | Operator times sum to 107 ms against 85 ms of wall time. |
| `LocyFold/BestBy/Priority`, `VidLookupJoin`, `PropertyLookupJoin`, mutation operators: timer held across `collect_accounted` | K | |
| #364: DataFusion 54.1's single-batch `SortExec` drops its timer before the deferred sort runs | C (upstream) | Reproduces with DataFusion alone: 0.001 ms reported against 44.7 ms of work. |

### K6a: a local update does not move up the merge order

| Member | Status | Measured |
|---|---|---|
| VCRegister (#368): a single value carries a joined clock (`vc_register.rs:77-100`); on equal clocks the receiver wins (`:72`) | C | 60 associativity violations and 88 delivery-order disagreements in 2000 trials. |
| LWWRegister / LWWMap: `set` accepts `ts >= current` (`lww_register.rs:24`) while merge breaks ties by bytes | C | The replica's own earlier snapshot undoes its later write (ancestor-absorption violations: 314 and 164). |

### K6b: decoders that check syntax only

| Member | Status | Measured |
|---|---|---|
| ORSet v2 decode arm (`orset.rs:238-245`, #369) | C, **client-triggerable** | A Cypher `CREATE` stores a crafted payload. A later legitimate remove + `SET` leaves `x` present in storage. |
| ORSet: a zero-counter dot is dropped by merging with an empty set | C | |
| Rga: key/id mismatch accepted; `insert(Some(unknown))` through the public API makes `len()` and `to_vec()` disagree | C | |
| VectorClock: a `{a:0}` entry compares as concurrent with `{}` | C | Low impact. |
| GCounter sum overflow; `merge_via_registry` output variant; Rga cycles (reachable only via the plugin provider) | K | |
| Beyond CRDTs: fork overlay ids restored verbatim (`schema.rs:1728`); `load_schema` / `replace_schema` unchecked; `SchemalessEdgeTypeRegistry` id reuse; lost-pointer recovery takes `.last()` of an unsorted listing (`api/mod.rs:2302`) | K | |
| `try_as_crdt` (`l0.rs:57`) is documented as the single decode entry point, but 13 decode sites exist and 6 bypass it (`l0.rs:628`, `arrow_convert.rs:800/2526`, `columnar_scan.rs:497`, `value_codec.rs:212/216`, `compaction.rs:1177`) | C (code) | |

### One-off

- **#367:** a keyed MERGE with no ON MATCH reads properties twice. The fix is a one-line gate at `write.rs:2522`.

### Unrelated

- The grammar rejects `UNION` inside `CALL {}`, which openCypher allows.

## 3. Why the existing suite missed each class

| Class | Existing infrastructure | Blind spot |
|---|---|---|
| K1 | 58 failpoints, crash harness in 14 files | Each test asserts what the *failing* operation returns. None runs "fail → unrelated success → crash/reopen". On primary, a graceful shutdown erases the evidence. |
| K2 | TLP / NoREC / dqp over `querygen` | `querygen` emits only read-only single-node or one-hop `MATCH`. It has no writes, FOREACH, `CALL {}`, subqueries, or duplicate outer rows. |
| K3 | Metamorphic oracles | Each oracle compares variants of a query **on the same API path**. A defect the whole path shares (prepare, profile, Locy) cancels out. |
| K4 | Perf gate, plan-shape gate | The perf gate runs fixed queries at fixed sizes. The plan-shape gate proves an operator appears, not that the plan scales. |
| K5 | Plan-shape gate | It proves an operator executes, not that its PROFILE numbers are true. |
| K6 | `merge_properties.rs`, 4 fuzz targets | Generators build each replica independently, so no replica pair shares history and no replica is ever merged with its own past. VCRegister and Rga have no law tests. Fuzzing covers parsers and codecs only. |
| All | none | Nothing measures whether a test would notice a wrong line. |

## 4. Code: fix each class at its root

### 4.1 K1: a failed operation has no effect

**WAL: the commit span is the unit of failure.**

Commits are serialized under `flush_lock` (`writer.rs:1984-2001`). One flush therefore carries one commit, together with any plain `append` mutations (trigger actions) buffered since the last flush and, today, any restored failed batch.

- **Typed buffer.** Replace `restore_unflushed` with a buffer that knows who owns each entry:

  ```rust
  enum WalEntry { Commit { span: CommitSpan, txn: TxnId }, Append(Mutation) }
  ```

  `flush_inner` returns a `#[must_use] FlushOutcome`:
  - `Durable { lsn }`;
  - `Rejected { requeue: Vec<Mutation> }`, which carries only the plain-`append` entries. Those are already applied to main L0 (`l0.rs:928/1163/1337/1459`), so they must reach the WAL eventually.
  - The failing commit's span is **dropped**, never requeued.
- **One policy for all three failures.** The put, serialize and fsync branches all go through the same `FlushOutcome::Rejected` path.
- **Ambiguous put.** `put_with_timeout` can time out after the object actually landed. Name segments deterministically by LSN, so a retry overwrites the same object. Make replay deduplicate by `(lsn, CommitSpan)` as defence in depth. If a timed-out put is later found durable, the commit is reported as durable (the K1 inverse), not as `Err`.
- **Once the WAL is durable, the commit is committed.** A `merge_take` failure after the commit point must not return `Err`. Trip the fence, and let the handle re-derive L0 from the WAL.
- **Forward compatibility.** `docs/proposals/group_commit.md` (not implemented) would put several commits in one segment. With typed entries, a rejected group batch fails exactly the commits it contains and requeues only plain appends.
- **Forks.** Forks inherit all of this, because they use the same type.

**Catalog: build every change on a draft, publish only on success.**

`SchemaManager` holds `RwLock<Arc<Schema>>` and mutates in place via `Arc::make_mut` (`schema.rs:2122…`). Add one API:

```rust
impl SchemaManager {
    /// Clone, mutate, validate, widen storage, save (CAS), then swap.
    /// The live schema is untouched unless every step succeeds.
    pub async fn transact<R>(
        &self,
        f: impl FnOnce(&mut SchemaDraft) -> Result<R>,
        widen: impl AsyncFnOnce(&SchemaDelta) -> Result<()>,
    ) -> Result<R>;
}
```

- The draft keeps the "storage first, catalog second" rule from AGENTS.md: storage is widened from the draft's delta before the swap.
- The 25 public mutators (`add_label` … `drop_edge_type`) become methods on `SchemaDraft`. On `SchemaManager` itself they become `pub(crate)`, or are removed.
- Every DDL path goes through `transact`: `SchemaBuilder::apply`, the `uni.schema.*` procedures and the Cypher DDL executor.
- **Schemaless interning inside a transaction** records names in a tx-local overlay that is published at commit. An abort drops it.

### 4.2 K2: one exhaustive traversal

- **`LogicalPlan`:**
  - `children()`, `children_mut()` and a new `map_children(self, f)` match every variant explicitly, with no wildcard (§5.1). `Foreach.body`, `Apply`, `SubqueryCall`, the `QuantifiedPattern` sub-plans, `FusedIndexScanWrapped` and `LocyProgram` strata are each an explicit arm.
  - Delete `plan_children` (`read.rs:1434`) and `input_mut`, and route `map_input` callers through `map_children`.
- **Port every walker** to these primitives:
  - `plan_contains_writes`, `is_procedure_call`;
  - the three EXPLAIN collectors and `collect_temporal_suggestions`;
  - `rewrite_for_fork_fusion`, `resolve_endpoints_node`, `blank_unwind_sources`, `bind_outer_row_in_place`.

  A walker that intentionally stops at some node expresses that with an explicit arm and a comment, never with `_ =>`.
- **AST:**
  - Add `uni_cypher::visit::{Visitor, walk_*}`, plus `Clause::is_write()` and `Expr::contains_write()` with exhaustive matches.
  - Implement `check_read_only`, `has_mutation_clause`, `validate_read_only_with` (authz) and the session authz walker (`session.rs:2209`) on top of them. One walker then serves read-only checks, authorization and Locy authorization.
- **Pushdown:** fuse each gate/rewriter pair into one function returning `Option<LogicalPlan>`, where `None` means not applicable. That removes the separate reachability predicate that has to be kept in step by hand.
- **FOREACH-body MERGE** runs through the real MERGE executor (`execute_merge_row_*`), honouring ON MATCH and ON CREATE and seeing earlier iterations' writes.
- **#367:** gate the pre-SET read on `on_match.is_some_and(|s| !s.items.is_empty())`, and make the planner emit `None` for empty ON MATCH / ON CREATE lists at all three sites (`planner.rs:4432`, `:5238`, the FOREACH body).

### 4.3 K3: one configuration, inherited everywhere

```rust
/// Everything planning depends on. No Default: every field is chosen at the one construction site.
pub struct PlannerEnv {
    schema: Arc<Schema>,
    plugin_registry: Arc<PluginRegistry>,
    params: ParamBinding,          // Bound(map) | Deferred (prepare)
    cardinality: Option<Arc<CardinalityCache>>,
    index_keys_vouched: bool,
    replacement_scans: bool,
    fork: Option<ForkPlanningScope>,
}
impl PlannerEnv {
    pub fn planner(&self) -> QueryPlanner;               // the only constructor
}
impl QueryPlanner {
    pub fn child(&self) -> QueryPlanner;                 // nested / subquery planners
}
```

- **Planner construction.** `QueryPlanner::new` becomes private. The API builds `PlannerEnv` once per statement, replacing `base_planner` (`impl_query.rs:760`) and the "eight places a plan is built" (`impl_query.rs:~822`).
  - Subquery planners in `expr_compiler`, `df_planner` and the `read.rs` fallbacks call `parent.child()`.
  - Locy planners and `LocyPlanBuilder` take the env.
  - `PreparedQuery` stores it.
- **Plan-time folding of `LIMIT`/`SKIP`.** Folding at `planner.rs:4024` stays, but:
  - a missing parameter returns `UniError::ParameterMissing`, not a syntax error (`planner.rs:1279`);
  - under `ParamBinding::Deferred`, `LogicalPlan::Limit` holds a `CountExpr::{Const(usize), Param(String)}` that is resolved when the physical plan is built at execute time.
  - `note_folded_limit_skip` keeps the plan cache keyed correctly.
- **PROFILE.** It receives the API's env, or its already computed `ExplainOutput`, instead of building a planner in `Executor::profile`.
- **Executors.** Add `Executor::child(&parent)`, which inherits config, the L0 manager, custom functions, registries, the xervo runtime and the memory pool. `apply_session_executor_state` (`impl_query.rs:735`) becomes its implementation. `procedure_host.rs:474` and `impl_locy.rs:1162/1970` call it.

### 4.4 K4: optimization as passes over the finished plan, and every decline is reported

- **Fetch pushdown.** Move it into one post-planning pass over the physical plan, run after `insert_deadline_guards` (`df_planner.rs:1109`). The pass:
  - walks `GlobalLimitExec{skip, fetch}` down through operators that keep row order and do not drop rows (projection, coalesce, deadline guard, read-set recording);
  - sets `fetch = skip.checked_add(fetch)` on the first `SortExec` or scan it reaches;
  - keeps the offset limit on top.

  Delete the early return in `plan_limit` (`:7559`) and the pushdown-free copy at `:2002`.
- **DISTINCT … ORDER BY.** Plan the sort **above** the aggregate (DISTINCT, then ORDER BY, then LIMIT). The current placement relies on hash-aggregate emission order, which spill breaks (§2 K4, confirmed). This is a correctness fix and **lands in P2**, ahead of the rest of K4. Moving the sort also lets this shape take the TopK pushdown. Add a regression set that runs ORDER BY tests under a low `max_query_memory`, so the spill paths are exercised.
- **Subquery decorrelation.** A logical pass rewrites one-hop anchored bodies:
  - `EXISTS` / `NOT EXISTS` → semi-join / anti-join;
  - `COUNT {}` → left join plus a count per outer key;
  - `COLLECT {}` → left join plus a collect per outer key;
  - correlated `CALL { WITH … }` → the same, where the body is a pattern plus an aggregate.

  Edge filters, endpoint labels and tx visibility stay on the joined side. It reuses the pattern-predicate path, which already plans once.
- **Report every decline.**
  - Each `try_*` returns `Rewrite::Applied(plan) | Rewrite::Declined(reason)` instead of `Ok(None)`.
  - Reasons go to a `PlanDiagnostics` sink that feeds `ExplainOutput.warnings` (no longer hard-coded) and a `rewrites_declined{reason}` counter.
  - Construct `NoIndexForFilter` and `IndexUnavailable` where they apply.
  - `subquery_executions` counts every per-row execution.

### 4.5 K5: metrics report "unmeasured" and time only the operator's own work

- **Unmeasured is explicit.** `OperatorStats { actual_rows: Option<u64>, time_ms: Option<f64> }`, and `collect_plan_metrics_inner` never maps `None` to 0. This is a breaking change for the Python `ProfileOutput`, so the binding stub is updated too.
- **Shared wrapper.** A `MeteredStream` wraps `BaselineMetrics` and times only the operator's own processing: the clock starts after `input.poll_next` returns. All custom operators use it, including `storage_table_provider`.
- **Fix the measured offenders.** `OptionalFilterExec` stops timing its child. `GraphApplyExec` reports its input as a child.
- **`time_ms`** is documented as compute time.
- **#364** is reported upstream to DataFusion with the DataFusion-only repro (`issue_364_datafusion_sortexec_elapsed_compute`).

### 4.6 K6: CRDTs

**K6a: every update moves up the merge order.**

- **VCRegister becomes a multi-value register.**
  - State: an antichain of `(value, VectorClock)` entries, none dominated by another.
  - A write supersedes every entry it has observed.
  - Merge is the union, keeping only entries no other entry dominates.
  - A read picks deterministically (max by encoded bytes) but can expose all values.
  - Associativity holds by construction.
  - Wire tag `vr` v2. A v1 payload decodes as a single-entry antichain.
- **LWWRegister / LWWMap.** A local `set` with `ts <= current.ts` is stamped `current.ts + 1` (a hybrid-logical-clock bump), so a write always ranks above the state it replaced, under the same `(ts, bytes)` order that merge uses. A remote state still merges by `(ts, bytes)`.

**K6b: decode, then validate, at one entry point.**

- Add `trait Validate { fn validate(&self) -> Result<(), CrdtInvariant>; }` for every type. Wire types decode through `#[serde(try_from = "…Wire")]`.
- Invariants:
  - **ORSet:** every dot has counter ≥ 1 and ≤ `vv[actor]`, and each dot belongs to one element.
  - **VectorClock / VCRegister:** zero entries are normalized away.
  - **Rga:** each key equals `node.id`; every `origin_left` resolves; no cycles. `insert(Some(unknown))` returns `Err`.
  - **GCounter:** checked sums.
  - **Registry dispatch:** the output variant equals the input variant.
- One decoder, `uni_crdt::decode(&Value | &[u8]) -> Result<Validated<Crdt>>`, replaces all 13 decode sites, including the 6 that bypass `try_as_crdt`.
  - On the write path (Cypher, merge-on-write) an invalid payload is rejected.
  - On read paths, stored invalid state surfaces as a typed error under `CrdtDecodeMode::Strict`, and is quarantined (logged, value unchanged) under `Lenient`.
  - `merge` takes `&Validated<Self>`.
- Catalog-side candidates (fork overlay ids, `load_schema`, the schemaless registry, snapshot listing order) are probed first (§7 P3). Confirmed ones get the same treatment: decode, validate, then publish.

## 5. Compiler and static enforcement

### 5.1 Lints at the sites that must be exhaustive

Denying `clippy::wildcard_enum_match_arm` across the whole workspace is too noisy. Scope it to the functions whose completeness defines a class:

```rust
#[deny(clippy::wildcard_enum_match_arm)]
pub fn children(&self) -> Vec<&LogicalPlan> { match self { /* all 72 arms */ } }
```

Apply it to:
- `children`, `children_mut`, `map_children`;
- `Clause::is_write`, `Expr::contains_write`, and the `Visitor` `walk_*` functions;
- `WalEntry` handling, the `FlushOutcome` consumers, and the `Crdt` dispatch macro;
- `OperatorStats` construction.

A new `LogicalPlan` or `Clause` variant then fails to compile until each of these decides how to handle it.

Add a `[workspace.lints]` table (none exists today) carrying `clippy::wildcard_enum_match_arm = "allow"` as the default, so the per-function `deny` stands out.

### 5.2 Visibility makes the wrong construction impossible

| Item | Change |
|---|---|
| `QueryPlanner::new` | Private. The only constructors are `PlannerEnv::planner()` and `QueryPlanner::child()`. |
| `Executor::new` | `pub(crate)` inside the factory. Elsewhere only `Executor::child`. |
| `SchemaManager` mutators | Move to `SchemaDraft`. The live manager exposes `transact` and reads only. |
| `Wal::restore_unflushed` | Deleted. `FlushOutcome` is `#[must_use]`. |
| CRDT wire types | `pub(crate)`. Only `decode` produces a `Validated<Crdt>`. |
| `PlannerEnv` | No `Default`. It is built from a full struct literal, as the storage views are. |

### 5.3 A static guard for Rust source patterns

`scripts/ci/static_guards.py` runs subprocess checks; none of them scan Rust source today. Add `scripts/ci/check_source_patterns.py` to the `GUARDS` list. Each rule has an allowlist where every entry carries a reason:

- `QueryPlanner::new(` and `Executor::new(` only in the factory files.
- `serde_json::from_value::<Crdt>`, `Crdt::from_msgpack` and `rmp_serde::from_slice::<Crdt>` only inside `uni_crdt::decode`.
- `Arc::make_mut` on the live schema only inside `SchemaManager::transact`.
- `impl ExecutionPlan for` in a file that does not use `MeteredStream`, or does not implement `metrics()`.
- Every `fail_point!("name")` in non-test code appears in the generated failpoint registry used by §6.1.

The guard ships with a negative control, as the existing guards do: a fixture that must trip each rule.

## 6. Test framework

### 6.1 Fault-model state machine (K1)

**Location:** `crates/uni/tests/common/fault_model/`. It is a new driver; `dqp/stateful.rs` is a single-transition, read-only driver.

- **Operations:** `Create`, `Set`, `Delete`, `Merge`, `Ddl(CreateLabel | AddProperty | CreateIndex …)`, `ForkCreate`, `ForkWrite`, `Flush`, `Compact`, `ArmFailpoint(name, action, once)`, `IoFault(WalDirAsFile | …)`, `Crash` (child process via `crash_harness`), `Shutdown`, `Reopen(ReadWrite | ReadOnly)`, `Query`.
- **Model:** an in-memory map of labels to rows, plus the declared schema and the fork set. An operation is applied to the model **only if the engine returned `Ok`**.
- **Invariant, checked after every `Reopen` and every `Query`:**
  - engine state equals model state;
  - `Err` means no effect, ever;
  - `Ok` means durable across `Crash`;
  - a `ReadOnly` reopen sees the same data as a `ReadWrite` reopen.
- **Failpoint coverage.**
  - The failpoint names come from a generated registry (§5.3), so every new failpoint enters the search space automatically.
  - Each run records which failpoints fired. A nightly check fails if any registered failpoint has gone 7 days without firing.
- **Replay.** Failures replay by `(seed, step)`, as `replay_stateful` does today.
- **CI.**
  - PR: fixed seeds, about 200 steps.
  - Nightly: long random runs.
- **Day-one regressions:** the existing `issue_366_*` and `issue_366_class_*` tests become fixed seeds.

### 6.2 API-path differential (K3)

**Location:** `crates/uni/tests/common/api_paths/`.

- **Run every query through every path.** Run each case through `Session::query`, `tx.query` (+commit / +rollback), `prepare` + `execute`, `profile` (rows), `explain` then query, a pinned snapshot at the current version, a fork with no changes, a `read_only()` reopen after a flush, a `read_only()` reopen after a crash with WAL-only rows, and (for read-only MATCH bodies) a Locy rule `… YIELD`.
- **Oracle:** every path returns the same row multiset, or the same error class.
  - A path that legitimately differs declares it in a per-path table with a reason, for example "read-only rejects writes".
  - Writes run on an isolated copy per path, and the resulting graphs are compared.
- **Corpus:**
  - the TCK scenario queries (3925, with parameters);
  - the `querygen` output;
  - the K3 repros.
- **What it catches:** every member in §2 K3, in a form any new construction site will hit.

### 6.3 Context-matrix generator (K2)

Extend `querygen` with a write and context layer: `querygen/context.rs`.

- **Clauses:** `CREATE`, `MERGE` (+ON MATCH/ON CREATE), `SET`, `REMOVE`, `DELETE`, `CALL` procedures, and catalog / schemaless / declared labels.
- **Contexts:** top level, `FOREACH` body, `CALL {}` (correlated and uncorrelated), `EXISTS` / `COUNT` / `COLLECT` bodies, a `UNION` branch, under `UNWIND` **with duplicate rows**, and after a `WITH` pipeline.
- **Oracles:**
  1. **Unrolling equivalence.** `FOREACH (x IN L | W)` ≡ `UNWIND L AS x W`, per row. `CALL { W }` over k duplicate rows ≡ k executions of `W`. A subquery over label L ≡ the same `MATCH` at top level.
  2. **Read-only classification.** For every generated statement, `check_read_only` and authorization agree with "the statement changed the graph", measured by diffing the graph.
  3. **Reference-engine differential** (nightly). Run a reference openCypher engine as a separate container process, with the same generated statement and graph, and compare the results. No source from that engine enters the repo.

### 6.4 Plan-scaling and metrics-honesty gates (K4, K5)

**Plan scaling** (`plan_shape/scaling.rs`):
- Each registered query shape runs at N and 8N. It asserts:
  - `physical_plans` is constant;
  - the `SortExec` row count is at most skip+fetch whenever LIMIT is present;
  - peak memory grows at most 3x;
  - `rewrites_declined` contains no reason missing from the shape's expected list.
- The shape list starts from the `audit_f1_*` probes and is ratcheted like `MAX_UNPROVEN`: shapes can be added, never removed.

**Metrics honesty** (an extension of the plan-shape gate):
- For each `Proven` operator, the proof test's PROFILE must show:
  - `actual_rows.is_some()`;
  - for pass-through operators, rows out equal to the child's rows out;
  - a root row count equal to the result's row count;
  - the sum of operator times at most wall time × (1 + ε).
- The `plan_ops` helper (`plan_shape/mod.rs:50`) already collects `runtime_stats`, so this adds assertions there.

### 6.5 CRDT law harness and decoder fuzzing (K6)

**Shared-history law harness.** Replace the independent generators in `merge_properties.rs` with a generic `LawHarness<T>`:
- 3 replicas forked from a shared base;
- valid API operations interleaved with random state deliveries;
- equal-timestamp collisions for the LWW types.

Laws checked, for **all 8 types**:
- commutativity, associativity, idempotence;
- all delivery orders agree;
- **ancestor absorption** (`x ⊔ past(x) == x`);
- `validate()` holds for every reachable state.

The class-audit tests in `uni-crdt/tests/common/crdt/shared_history_laws.rs` are its first instance.

**Fuzz targets** (added to `fuzz/`):
- `crdt_decode_merge`: arbitrary bytes → `decode` → if `Ok`, merge with a valid state and assert the laws and `validate()`.
- `schema_catalog_load`, `snapshot_manifest_decode`, `fork_registry_decode`: decode → validate → each invariant holds or decode fails.

These join `fuzz-smoke` (PR) and `fuzz` (nightly).

### 6.6 Mutation testing on the class-defining modules

Run `cargo-mutants` nightly, scoped to:
- `runtime/wal.rs`;
- the writer commit path;
- `SchemaManager` and `SchemaDraft`;
- `uni_cypher::visit` and `Clause::is_write`;
- `LogicalPlan::children*`;
- `collect_plan_metrics_inner` and `MeteredStream`;
- `uni-crdt`.

Surviving mutants are recorded in a baseline file that may only shrink, the same ratchet as `MAX_UNPROVEN`. A surviving mutant in these modules is a line no test protects, the case §3 names in its "All" row.

## 7. Plan

Each phase lands its code fix, compiler enforcement and framework piece together, and turns its repro tests green (§8).

| Phase | Scope | Contents |
|---|---|---|
| **P1: durability (K1)** | 4.1, 5.2 (WAL, schema), 6.1 | Typed WAL buffer + `FlushOutcome`; LSN-named segments and replay dedupe; `merge_take`-after-durable fix; `SchemaManager::transact` + `SchemaDraft`; port all DDL paths; tx-local schemaless interning. Probe the K1 candidates first. Fault-model driver with the failpoint registry guard. |
| **P2: query correctness (K2, K3)** | 4.2, 4.3, 5.1, 5.2, 5.3, 6.2, 6.3 | Exhaustive `children*` / `map_children`, delete `plan_children` and `input_mut`; `uni_cypher::visit` + `Clause::is_write`, port read-only, authz and Locy-authz walkers; FOREACH-body MERGE through the real executor; #367; **DISTINCT/ORDER BY sort placement (§4.4, moved from P4)** plus ORDER BY tests under a low memory limit; `PlannerEnv` + `child()`, `Executor::child`; `CountExpr` deferral and `ParameterMissing`; probe the authz candidate. API-path differential; context-matrix generator. |
| **P3: CRDT and decoders (K6)** | 4.6, 5.2, 5.3, 6.5 | VCRegister antichain (wire `vr` v2); LWW HLC bump; `Validate` + `Validated<Crdt>` + the single `decode`; port the 13 sites; probe and fix the catalog-side candidates. Shared-history `LawHarness`; 4 fuzz targets. |
| **P4: optimizer and metrics (K4, K5)** | 4.4, 4.5, 6.4 | Physical fetch-pushdown pass, delete the duplicate limit planning; decorrelation pass for EXISTS / COUNT / COLLECT / CALL; `Rewrite::Declined` + `PlanDiagnostics` → `ExplainOutput.warnings`; `Option` metrics, `MeteredStream`, the `OptionalFilterExec` / `GraphApplyExec` fixes; #364 upstream. Scaling gate; metrics-honesty gate. |
| **P5: mutation ratchet** | 6.6 | `cargo-mutants` baseline over the modules hardened in P1–P4. |

**Ordering.** P1 first, because K1 makes a failed write durable. P2 next, because it holds the silent wrong answers and the read-only bypass. P3 and P4 are independent of each other and can run in parallel once P2's `PlannerEnv` exists: the P4 decorrelation work plans subqueries through `child()`.

**Docs.** `docs/UNI_BLACK_BOOK.md` gets the K1 invariant ("a failed operation has no effect"), the `PlannerEnv` contract and the CRDT validation rule. `website/docs/` gets the changed user-visible behaviour: `ParameterMissing`, populated EXPLAIN warnings, `Option` profile fields, the VCRegister read semantics and the LWW timestamp bump.

## 8. Acceptance

The repro tests written during verification assert the correct behaviour and fail today. Each phase is done when its tests pass and the framework piece it adds runs clean over its nightly seed budget.

| Phase | Tests that must turn green |
|---|---|
| P1 | `issue_366_*` (4), `issue_366_class_*` (2) |
| P2 | `issue_362_*`, `issue_365_*`, `issue_362_365_class_*` (9 failing: read-only FOREACH, FOREACH MERGE ×2, `CALL {}` cache, prepare/profile `$k`, Locy L0, catalog-label subqueries), `issue_367_*`, `q4_distinct_order_by_survives_aggregate` |
| P3 | `issue_368_*` (2), `issue_369_*` (4), `class_audit_*` (5), `crdt_wire_payload_from_cypher_*` |
| P4 | `issue_360_*`, `issue_361_*`, `issue_363_*`, `issue_364_full_sort_*`, `audit_f1_*` (2), `audit_m1_m2_*` |

The tests were written in three verification worktrees. They move into `crates/*/tests/common/bugs/` (and `uni-crdt` unit tests) with the phase that fixes them.

## 9. Compatibility

| Change | Effect |
|---|---|
| VCRegister wire `vr` v2 | v1 still decodes. Writers emit v2 only after the format bump, so old readers refuse v2 with a typed error. |
| LWW HLC bump | A local `set` at an equal or older timestamp now wins with `ts+1` instead of tie-breaking by bytes. |
| CRDT validation | Payloads accepted today may be refused on write. Stored invalid state errors under `Strict` and is quarantined under `Lenient`. |
| `OperatorStats` fields become `Option` | Breaking for Rust and Python PROFILE consumers. |
| `ExplainOutput.warnings` populated | Additive. |
| `LIMIT $k` without params | The error changes from `SyntaxError` to `ParameterMissing`. `prepare` now succeeds. |
| FOREACH writes through `Session::query` | Now refused, matching plain `SET`. |
| FOREACH-body MERGE | Now merges; it previously created duplicates. |

## 10. Open questions

1. **K1, plain appends.** Are trigger-action `append` mutations always applied to main L0 before the flush that carries them? The requeue design assumes they are (`l0.rs:928/1163/1337/1459`).
2. **K1, ambiguous put.** Is a HEAD-after-timeout probe acceptable on every object store backend, or do LSN-named segments plus replay dedupe suffice on their own?
3. **K3, plan cache.** For `CountExpr::Param`, does the cache key on the folded value (today's behaviour via `note_folded_limit_skip`) or on the parameter's name?
4. ~~**K4, DISTINCT order.**~~ **Resolved:** no. A spill re-sorts by group key, and the wrong order was measured. The fix moved to P2 (§4.4).
5. **K6, VCRegister reads.** Should the multi-value read expose every concurrent value in Cypher (as a list), or keep a single deterministic value with a separate accessor?
6. **K6, LWW timestamps.** Some callers rely on exact user-supplied timestamps. Should the HLC bump be configurable?
