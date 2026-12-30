# Forks

Named, durable, isolated branches of the graph: writable, nestable, with lifecycle admin (TTL, tags, budget, cancellation, pin), fork-local indexes, diff and promote. Rust signatures: `rust-api.md` (Fork API).

## Quick start

```rust
let session = db.session();
let fork = session.fork("scenario_1").await?;
// or .new_().await for must-create

let tx = fork.tx().await?;
tx.execute("CREATE (:Person {name: 'Bob-on-fork'})").await?;
tx.commit().await?;
// Lands on the fork's branches; primary is unchanged.
```

## API

| Method | What it does |
|---|---|
| `Session::fork(name)` | Open or create a fork. `.await` opens-or-creates; `.new_().await` errors with `ForkAlreadyExists` if the name is taken. |
| `Session::is_forked()` | `true` when this session was returned by `fork`. |
| `Session::fork_schema()` | Fork-local schema mutation builder. Mirrors `db.schema()`. Adds labels and edge types to the fork's overlay only — primary is unaffected. Required under `strict_schema: true` to introduce fork-only labels. Errors with `InvalidArgument` on a non-forked session. |
| `Uni::list_forks()` | Active forks known to this handle (returns `Vec<ForkInfo>`, no `Result`). The registry is cached per handle: a fork created through a different `Uni` handle on the same store is silently missing until you reopen. |
| `Uni::fork_info(name)` | Metadata for a single fork. |
| `Uni::check_forks(name)` | Whether one fork (`Some`) or every fork (`None`) finds the files it inherited: `Sound`, `AtRisk`, `Copied`, `Moved` or `Damaged`, with the tables concerned. Opens no fork, changes nothing. CLI: `uni fork check [NAME] --path P`, exit code 0 only if all are sound. |
| `Uni::drop_fork(name)` | Full 2PC drop. Errors with `ForkInUse` while sessions are alive, `ForkInflightTx` while a transaction is open on the fork, `ForkHasChildren` while nested children exist, `ForkTagged { name, tags }` while the fork has tags (nothing is tombstoned). |
| `Uni::drop_fork_cascade(name)` | Drop the fork and every descendant. Pre-validates the whole subtree (every node must satisfy the `ForkInUse`/`ForkInflightTx` checks and have no tags); errors with `ForkSubtreeInUse` or `ForkTagged` before tombstoning anything. Drops deepest-first; crash mid-cascade resumes via tombstone recovery. |
| `Session::flush()` | Flush the session's writer to L1. On a forked session this flushes the fork's L0 to its Lance branches. Fork creation auto-flushes the parent session's L0 (primary or fork), but `Session::flush()` is the explicit knob when you need it. |
| `Session::fork(name).ttl(Duration)` | Set a wall-clock TTL on the fork; the background sweeper drops it via cascade once expired. Has no effect when the fork already exists. |
| `Uni::tag_fork(name, tag)` | Flush the fork, then tag its branches with a Lance tag pinned to the current version. Tagged refs are GC-exempt. A fork with no branched datasets errors with `ForkLifecycle { stage: "tag" }`. A tagged fork cannot be dropped (`ForkTagged`): untag it first. |
| `Uni::untag_fork(name, tag)` | Removes this fork's tag only. Idempotent — missing tags are no-ops. |
| `Uni::list_fork_tags(name)` | Returns the unique tag names on this fork's branches; another fork's tag of the same name is not listed. |
| `Session::pin_to_version(snapshot_id)` / `pin_to_timestamp(ts)` / `refresh()` | Also works on forked sessions: Pinned forked sessions read through the fork's branches at the pinned version; writes return `ReadOnly`. Also the cheap **read-only** rollout primitive — see "Cheaper alternatives" below. |
| `Session::scratch()` | Open an ephemeral, write-isolated transaction — the cheap **write** rollout primitive. Behaves like `tx()` (`execute`, `query` with read-your-writes incl. edge traversal, `rollback`, drop) but `commit()` is refused, so writes are always discarded. See "Cheaper alternatives" below. |

## Errors

`UniError::Fork*`: `ForkNotFound`, `ForkAlreadyExists`, `ForkNameInvalid { reason }` (empty, too long or control characters), `ForkInUse { name, holder_count }`, `ForkInflightTx { name }`, `ForkHasChildren { name, children }`, `ForkTagged { name, tags }`, `ForkDamaged { name, state, tables, missing }`, `ForkSubtreeInUse { blockers }`, `ForkBudgetExceeded { current, max }`, `ForkCorruptRegistry`, `ForkLifecycle { name, stage, source }`.

**A fork depends on the store's path.** It reads the files of the tables it was made from at the path the store had then. Keep the path, or leave a symbolic link at the old one, or promote and drop the forks before a move; a bind mount at another path in a container counts as a move. Copy a store with `BACKUP` (forks are left out), not with a file tool. `ForkDamaged` says that files are not there and why; lost files cannot be rebuilt, and the primary graph and the fork's other tables still read.

Related: `PendingFlushTimeout { name }` (drop refused: the fork's async flushes did not drain within `UniConfig::drop_fork_drain_timeout`) and `RestoreBlockedByForks { forks }` (`restore_snapshot` refused while any fork exists, since a restore does not rewind fork branches; drop them first). `ALTER ... RENAME PROPERTY` / `DROP PROPERTY` is refused while any fork exists too (`PropertyChangeBlocked { entity, property, change, blockers }`).

## Cheaper alternatives: pinned reads and scratch writes

A full fork creates a Lance branch, a registry 2PC entry, and a per-fork WAL (~10ms) — the right cost when you want to **keep** or **promote** results, but overkill for throwaway per-iteration speculation (an MCTS rollout, a what-if scan). Two lighter primitives cover those cases at roughly **~1ms** each, with no branch, no registry, no WAL, and without advancing the global `id_allocator.json`:

| Need | Use | What it gives you |
|---|---|---|
| Read-only rollout / what-if scan | `session.pin_to_version(snapshot_id)` | An in-memory pin to a read snapshot. Reads route as normal; writes return `ReadOnly`. `refresh()` releases the pin. |
| Mutating rollout (write, read-your-writes, discard) | `session.scratch()` | An ephemeral write-isolated transaction over a pinned read base with an in-memory id allocator. |
| Keep / promote the result | a real `fork(name)` | Durable branch you can diff, tag, promote, or drop. |

```rust
// Read-only speculation: pin, scan, refresh — no fork.
let mut s = db.session();
s.pin_to_version(&snapshot_id).await?;
let hits = s.query("MATCH (n:Node) WHERE n.score > 0.9 RETURN n").await?;
s.refresh().await?; // release the pin

// Mutating speculation: scratch tx, read-your-writes, discard on drop.
let scratch = session.scratch().await?;
scratch.execute("CREATE (:Move {ply: 1})-[:LEADS_TO]->(:Move {ply: 2})").await?;
let seen = scratch.query("MATCH (a:Move)-[:LEADS_TO]->(b:Move) RETURN b.ply").await?;
// scratch.commit() would return an error — the writes are always thrown away.
drop(scratch); // rolls back; the global id allocator is untouched
```

`scratch()` sees its own writes — including edges it just created via traversal — but the writes never leave the process, so thousands of open-write-discard rollouts stay affordable. Reach for `scratch()` for **mutating** rollouts, `pin_to_version` for **read-only** ones, and a real fork only when you need to promote or retain the results.

## What sibling sessions on the same fork see

Two `session.fork("x")` calls on the same name resolve to the same `UniInner`. A commit on session A is immediately visible to session B's reads — no flush required. The cache is `Weak<UniInner>` so it never extends a session's lifetime.

## What writes through a fork actually do

- The fork's writer flushes through `BranchedBackend` to the fork's Lance branches.
- Datasets that exist on primary at fork-point (main `vertices`/`edges` plus per-label / per-edge-type tables) are branched eagerly.
- Datasets that don't exist yet are materialized on-the-fly: an empty parent commit on `main` (so primary stays untouched) plus a branch with the actual data. The dataset → branch mapping is persisted into the fork's registry entry, so a restart recovers the same view.
- Per-fork `IdAllocator` (`catalog/forks/{fork_id}/id_allocator.json`) is bootstrapped from primary's HWM — so VID/EID streams don't collide with primary.
- Per-fork WAL lives at `wal_forks/{fork_id}/` (NOT `wal/forks/...`).

## Operational signals

- `uni_fork_l1_flushes{fork=...}` gauge — per-fork flush count.
- `tracing::warn!` once per writer when the count crosses `UniConfig::fork_fragment_warn_threshold` (default 256). Forks are not compacted; drop-and-recreate to bound fragment growth.

## Strict-schema mode

When the database is built with `UniConfig { strict_schema: true, .. }`,
unknown labels and edge types are rejected upfront. To introduce a
fork-only label or edge type, declare it through `Session::fork_schema()`:

```rust
forked
    .fork_schema()
    .label("OnlyOnFork")
    .edge_type("ONLY_ON_FORK", &["Item"], &["Item"])
    .apply()
    .await?;
```

Subsequent writes from any session sharing the fork
see the addition immediately; primary's strict-schema view is
unchanged. The overlay is persisted to
`catalog/fork_schemas/{fork_id}.json` so a restart preserves it.

## Nested forks

```rust
let a = session.fork("scenario_a").await?;
let tx = a.tx().await?;
tx.execute("CREATE (:Person {name: 'A-only'})").await?;
tx.commit().await?;

// Fork the fork. Parent is inferred from the receiver session.
let b = a.fork("scenario_b").await?;
let names: Vec<String> = b
    .query("MATCH (p:Person) RETURN p.name")
    .await?
    .rows()
    .iter()
    .filter_map(|r| r.get::<String>("p.name").ok())
    .collect();
// `names` contains primary's rows + A's writes (snapshot at b's creation).
```

Parent-inference rule: `session.fork(name)` always parents the new fork on the *receiver* session. If the receiver is a primary session, the new fork is a child of primary; if the receiver is a forked session, the new fork is a child of that fork. There is no API to override the parent.

Read resolution: a leaf-fork read chains through `base_paths` from the leaf's branch up through every ancestor branch to main. Lance handles this transparently; the depth cost is one extra commit lookup per level (a perf sanity test asserts depth-5 within 5× depth-1 latency).

Drop semantics:
- `drop_fork(parent)` errors with `ForkHasChildren` while any descendant exists.
- `drop_fork_cascade(root)` removes the whole subtree. Pre-validates every node for `ForkInUse`/`ForkInflightTx` before tombstoning; on any blocker errors with `ForkSubtreeInUse` *and no branch is deleted*.

## Lifecycle admin

**TTL.** `session.fork("ephemeral").ttl(Duration::from_secs(3600)).await?` stamps a wall-clock expiry on the fork. The background sweeper polls every `UniConfig::fork_sweeper_interval` (default 60s) and drops expired forks via `drop_fork_cascade`. `UniConfig::fork_default_ttl` is the fallback when the builder doesn't specify one. Set `UniConfig::disable_fork_sweeper = true` in tests that race against TTL.

**Budget.** `UniConfig::max_forks: Option<usize>` caps total fork count (Active + Pending + Tombstoned). Hitting the cap surfaces `ForkBudgetExceeded { current, max }`. Tombstoned forks count because they still hold branch state on disk until recovery completes.

**Tags.** `db.tag_fork(name, "audit-2026-q1").await?` flushes the fork, then creates one Lance tag per branched dataset, named `fork_{fork_id}_{tag}_{dataset}`, pinned to the branch's current version. Tags are GC-exempt. Tags belong to their fork: two forks can use the same tag name, and `list_fork_tags` / `untag_fork` see only the fork's own (tags written by earlier releases as `fork_{tag}_{dataset}` are still read). A tagged branch cannot be deleted, so `drop_fork` / `drop_fork_cascade` refuse a tagged fork with `ForkTagged { name, tags }` before tombstoning anything: untag first. `db.untag_fork(name, tag)` is idempotent.

**Cancellation.** Forked sessions hold `parent_token.child_token()`. Cancelling a parent session cascades to every descendant; cancelling a child does not affect the parent. `Session::cancel()` cancels the currently-held token and replaces it with a fresh one — tests asserting propagation must capture token clones BEFORE calling cancel.

**Pin on forked sessions.** `Session::pin_to_version`, `pin_to_timestamp`, `refresh`, `is_pinned` all work on forked sessions. The pinned manager preserves `fork_scope` so reads still route through the fork's branches at the pinned version; writes return `UniError::ReadOnly` while pinned.

## Python

The full fork surface is bound to Python through both sync (`Uni` /
`Session`) and async (`AsyncUni` / `AsyncSession`) facades. Builders
chain synchronously; only the terminal `.build()` / `.apply()` is
awaitable on the async side.

```python
import uni_db
from datetime import timedelta

db = uni_db.Uni.builder().max_forks(100).build()
db.schema().label("Person").property("name", "string").apply()

primary = db.session()
fork = primary.fork("scenario").ttl(timedelta(hours=1)).build()
tx = fork.tx()
tx.execute("CREATE (:Person {name: 'fork-only'})")
tx.commit()
db.tag_fork("scenario", "audit-2026-q1")    # flushes the fork, then pins it
print(db.list_fork_tags("scenario"))       # ['audit-2026-q1']
db.untag_fork("scenario", "audit-2026-q1")  # a tagged fork cannot be dropped
del fork
db.drop_fork("scenario")

# Async equivalent:
# fork = await primary.fork("scenario").ttl(timedelta(hours=1)).build()
```

Typed exceptions carry payload attributes:

<!-- doc-run: setup
parent = primary.fork("a").build()
children = [parent.fork(name).build() for name in ("b", "c")]
-->
```python
try:
    db.drop_fork("a")
except uni_db.UniForkHasChildrenError as e:
    print(e.children)             # ['b', 'c']
except uni_db.UniForkTaggedError as e:
    print(e.name, e.tags)         # 'a' ['audit-2026-q1']
except uni_db.UniForkInUseError as e:
    print(e.holder_count)         # 1
except uni_db.UniForkBudgetExceededError as e:
    print(e.current, e.max)       # 100 100
```

Types returned (attributes are read-only):

| Type | Attributes and methods |
|---|---|
| `ForkBuilder` (from `session.fork(name)`) | `.new_()` (must not exist), `.ttl(timedelta)`, `.build()` -> `Session` |
| `ForkInfo` (`list_forks()`, `fork_info(name)`) | `id: ForkId`, `name`, `parent_fork_id: ForkId \| None`, `parent_snapshot_id`, `created_at: datetime`, `ttl_expires_at: datetime \| None`, `schema_version_at_creation`, `datasets: dict[str, str]`, `status: ForkStatus` |
| `ForkId` | `str(id)`, `ForkId.parse(text)` |
| `ForkStatus` | `Pending`, `Active`, `Tombstoned`, `Unknown`; compare with `==` (not an `enum.Enum`) |
| `ForkCheck` (`check_forks(name=None)`) | `name`, `state` (`"sound"`, `"at_risk"`, `"copied"`, `"moved"`, `"damaged"`; the worst of its tables), `tables: list[ForkTableCheck]` |
| `ForkTableCheck` | `table`, `state`, `base`, `pinned`, `missing_data`, `missing_deletions`, `missing_indexes: list[str]`, `example: str \| None` |
| `ForkDiff` (`diff_forks`, `diff_fork_primary`) | `vertices: VertexDiff`, `edges: EdgeDiff`, `is_empty()`, `total_rows()`, `invert()` |
| `VertexDiff` / `EdgeDiff` | `added`, `deleted` (lists of `DiffVertex` / `DiffEdge`), `changed` (list of `VertexPropertyChange` / `EdgePropertyChange`), `is_empty()`, `total_rows()` |
| `DiffVertex` | `label`, `uid`, `vid: int \| None`, `properties` |
| `DiffEdge` | `edge_type`, `edge_uid`, `src_uid`, `dst_uid`, `properties` |
| `VertexPropertyChange` | `label`, `uid`, `after_uid`, `ext_id: str \| None`, `vid: int \| None`, `changes: list[PropertyChange]` |
| `EdgePropertyChange` | `edge_type`, `eid`, `src_uid`, `dst_uid`, `after_src_uid`, `after_dst_uid`, `changes: list[PropertyChange]` |
| `PropertyChange` | `key`, `before`, `after` |
| `PromotePattern` | `PromotePattern.label(name, where_clause=None)` (the vertex is `n`), `PromotePattern.edge_type(name, where_clause=None)` (the edge is `r`); `kind` |
| `PromoteOptions` | `PromoteOptions(upsert=False, delete_promotion=False, on_conflict=ConflictPolicy.Skip)`, for `promote_from_fork_with_options(name, patterns, options)` |
| `ConflictPolicy` | `Skip`, `Overwrite` |
| `PromoteReport` | `vertices_inserted`, `vertices_updated`, `vertices_skipped_no_op`, `vertices_deleted`, `vertices_skipped_no_ext_id_for_delete`, `vertices_conflicting`, `vertices_skipped_uid_conflict`, `edges_inserted`, `edges_skipped`, `edges_skipped_duplicate`, `edges_skipped_no_endpoint`, `per_pattern_inserted: list[int]` |

See `bindings/uni-db/examples/fork_quickstart.py` and
`bindings/uni-db/examples/fork_audit.py` for runnable demos. Full
reference at `website/docs/reference/python-api.md`.

## Fork-local index fusion

Once a fork accumulates ~10k rows on a label whose column primary has
indexed, the background builder schedules a fork-local `ScalarBtree`
build automatically. After the build registers, the planner rewrites
`MATCH (n:L {col: $x})` queries on the fork from `Scan` to
`FusedIndexScan { kind: BtreeUnion }` — visible in
`session.query_with(...).explain().await?.plan_text`.

For deterministic builds (tests, power users) call
`Session::build_fork_local_index(label, column, kind)` (errors with
`InvalidArgument` on a non-forked session). `ForkLocalIndexKind` is not
re-exported at the crate root: import it as
`uni_db::store::fork::ForkLocalIndexKind`. Kinds: `ScalarBtree`,
`Sorted`, `VidUid`, `Vector`, `FullText`, `Sparse` (the enum is
`#[non_exhaustive]`). The background builder only builds `ScalarBtree`
on its own.

```rust
use uni_db::store::fork::ForkLocalIndexKind;

let fork = session.fork("scenario_1").await?;
fork.build_fork_local_index("Person", "name", ForkLocalIndexKind::ScalarBtree).await?;
```

## Vector, full-text and sparse fork-local fusion

`Vector` and `FullText` kinds build per-fork Lance native indexes
that `BranchedBackend::vector_search` and `full_text_search` route
through automatically. `CALL uni.vector.query(...)` and
`CALL uni.fts.query(...)` on a forked session return fused results
across primary-inherited and fork-local rows via Lance's
`base_paths` chain. `Sparse` switches `uni.sparse.query` on a fork to a
fused operator (a brute-force branch scan re-scored by sparse dot
product). Recall scaffold lives at
`crates/uni/tests/common/fork/fork_index_recall_bench.rs` (`#[ignore]`'d).

## Diff & promote

`db.diff_fork_primary(name)` and `db.diff_forks(a, b)` return a
`ForkDiff { vertices, edges }` describing the structural delta
between two views. Identity is **content UID**, not VID — two
unrelated forks that happened to roll the same VIDs still pair
correctly. The vertex UID hashes label, `ext_id` and properties;
the edge key includes properties, so an edited row has a new UID;
the diff pairs it back into `changed` (per-property `before`/`after`)
by `(label, ext_id)` always, and — when one side is the other's
ancestor (primary vs a fork, or a fork vs its descendant) — by the
VID / EID the descendant inherited. Ids never pair across unrelated
forks; there an edit without `ext_id` is one delete plus one add.
`diff(a, b).invert() == diff(b, a)` by construction.

`db.promote_from_fork(name, &[PromotePattern])` flushes the fork,
scans it per pattern, skips rows primary already holds (vertices by
content UID, edges by content edge UID, which hashes both endpoint
UIDs, the type and every property, so parallel edges with different
property bags both promote), and bulk-inserts on primary inside one
transaction: a failure in any pattern rolls back the whole call. Mix vertex and edge patterns in
one call — endpoints inserted by an earlier vertex pattern become
visible to a subsequent edge pattern via an in-memory cache.

```rust
use uni_db::PromotePattern;

let report = db.promote_from_fork(
    "staging",
    &[
        PromotePattern::label("Person"),
        PromotePattern::edge_type("KNOWS").where_clause("r.since > 2020"),
    ],
).await?;
```

Python:

<!-- doc-run: setup
from uni_db import DataType

db.schema().edge_type("KNOWS", ["Person"], ["Person"]).property("since", DataType.INT64()).apply()
staging = primary.fork("staging").build()
with staging.tx() as tx:
    tx.execute("CREATE (:Person {name: 'Ada'})-[:KNOWS {since: 2024}]->(:Person {name: 'Bo'})")
    tx.commit()
-->
```python
report = db.promote_from_fork(
    "staging",
    [
        uni_db.PromotePattern.label("Person"),
        uni_db.PromotePattern.edge_type("KNOWS", where_clause="r.since > 2020"),
    ],
)
```

Edge endpoints must already exist on primary by UID (or be
promoted in the same call); otherwise the edge surfaces in
`PromoteReport.edges_skipped_no_endpoint`. Duplicates count in
`edges_skipped_duplicate`.

**Target gate.** Before the transaction opens, every pattern's label or
edge type must be declared on primary, or undeclared on both sides
(schemaless: promoted schemalessly). A label / edge type the fork
declared through `fork_schema()` but primary lacks is refused with
`UniError::LabelNotFound` / `EdgeTypeNotFound`; declare it on primary
first (`db.schema().label(...).apply()`). A read-only handle gets
`UniError::ReadOnly`, and an unknown fork name `ForkNotFound`.

**Options.** `promote_from_fork` is insert-only.
`promote_from_fork_with_options(name, &patterns, &options)` takes a
`PromoteOptions` (re-exported from `uni_db`, `#[non_exhaustive]`, so use
the constructors):

| Constructor | Behaviour |
|---|---|
| `PromoteOptions::insert_only()` / `default()` | Same as `promote_from_fork`. |
| `PromoteOptions::with_upsert()` | A fork edit to a vertex primary already holds, matched by `(label, ext_id)`, is applied in place (`vertices_updated`) instead of inserting a twin. Rows without `ext_id` keep insert-or-skip. |
| `PromoteOptions::with_merge()` | Upsert plus delete-promotion (primary rows present at the fork point and deleted on the fork are deleted from primary, `ext_id`-keyed; rows without `ext_id` are reported, never deleted) and conflict detection against the fork-point baseline. `.on_conflict(ConflictPolicy::Skip)` (default: keep primary's value, count `vertices_conflicting`) or `ConflictPolicy::Overwrite`. |

```rust
use uni_db::{ConflictPolicy, PromoteOptions, PromotePattern};

let report = db.promote_from_fork_with_options(
    "staging",
    &[PromotePattern::label("Person")],
    &PromoteOptions::with_merge().on_conflict(ConflictPolicy::Overwrite),
).await?;
println!("{} updated, {} deleted", report.vertices_updated, report.vertices_deleted);
```

Still out of scope:
- Property additions through `fork_schema()` (label/edge-type
  only for now; `SchemaDelta::added_properties` is reserved for
  a follow-up).
- Locy `FORK { … }` syntax — explicitly excluded by the spec.
- Hypothesis persistence (ASSUME snapshots).
