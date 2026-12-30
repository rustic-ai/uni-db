---
title: Forks
status: ga
---

# Forks

Forks are **named, durable, isolated branches** of the graph. A fork lets a session reason about an alternate version of the database — for "what if" analyses, regulatory scenarios, write-audit-publish workflows, or simply for an inspectable counterfactual that survives across restarts.

Forks are a sibling of [snapshots](snapshots-time-travel.md). Where a snapshot is a read-only point-in-time view, a fork is a *named*, *durable*, *writable* parallel timeline.

A dataset absent when a fork is created stays absent in that fork even if
primary later populates it. The fork's first write to that dataset starts from
its own empty view. Vector search uses the configured distance metric on both
primary and fork data.

## Status

Forks are **shipped and GA** in both Rust and Python. The full surface is available: writable and nestable forks; lifecycle controls (TTL, budget, Lance tags, parent→child cancellation, pin/refresh on forked sessions); and diff + promotion for write-audit-publish workflows. The Python bindings (`Session.fork`/`fork_schema`, `Uni.list_forks`/`check_forks`/`drop_fork`/`drop_fork_cascade`/`tag_fork`/`diff_fork_primary`/`promote_from_fork`/`promote_from_fork_with_options`) mirror the Rust API.

Fork-local indexes and index fusion are **shipped** in Rust and Python sync/async sessions (see [Fork-local indexes](#fork-local-indexes)). Forks are **not compacted**: long-lived heavy-write forks should be `drop_fork`-and-recreate (or promoted) to bound fragment accumulation (see [Operational signals](#operational-signals)).

## Quick start

```rust
use uni_db::Uni;

let db = Uni::in_memory().build().await?;
db.schema()
    .label("Person")
    .property("name", uni_db::DataType::String)
    .apply()
    .await?;

let session = db.session();
let tx = session.tx().await?;
tx.execute("CREATE (:Person {name: 'Alice'})").await?;
tx.commit().await?;

// Take a fork at the current state.
let scenario = session.fork("scenario_1").await?;

// Write through the fork — lands on the fork's branch only.
let tx = scenario.tx().await?;
tx.execute("CREATE (:Person {name: 'Bob-on-fork'})").await?;
tx.commit().await?;

// Primary sees only Alice; fork sees Alice + Bob-on-fork.
assert_eq!(
    session.query("MATCH (p:Person) RETURN p.name").await?.rows().len(),
    1
);
assert_eq!(
    scenario.query("MATCH (p:Person) RETURN p.name").await?.rows().len(),
    2
);
```

## API

### Session-level

| Method | Description |
|---|---|
| `Session::fork(name)` | Open or create a fork. Returns a `ForkBuilder`; `.await` for open-or-create. |
| `ForkBuilder::new_()` | Require a fresh fork. Errors with `ForkAlreadyExists` if the name is taken. |
| `Session::is_forked()` | `true` when this session was returned by `fork`. |

### Database-level admin

| Method | Description |
|---|---|
| `Uni::list_forks()` | All Active forks. |
| `Uni::fork_info(name)` | Metadata for a single fork. |
| `Uni::check_forks(name)` | Check that one fork, or with `None` every fork, finds the files it inherited. Opens no fork and changes nothing. See [Moving and copying a store](#moving-and-copying-a-store). |
| `Uni::drop_fork(name)` | Full 2PC drop. Errors with `ForkHasChildren` while nested children exist, and with `ForkTagged` while the fork has tags (nothing is tombstoned; untag first). Waits up to `UniConfig::drop_fork_drain_timeout` (default `10s`) for released sessions to drain before failing with `ForkInUse`. |
| `Uni::drop_fork_cascade(name)` | Drop the fork and every descendant; pre-validates the subtree for live sessions / open transactions and tags, and surfaces `ForkSubtreeInUse` or `ForkTagged` on any blocker before tombstoning anything. |
| `Uni::diff_fork_primary(name)` | Structural diff `diff(primary, fork)` returning a `ForkDiff` of added, deleted and changed vertices and edges. Rows pair by content UID; an edited row pairs into `changed` by `(label, ext_id)` or by the id the fork inherited. See [Diff](#diff). |
| `Uni::diff_forks(a, b)` | Structural diff between two named forks. `diff(a, b).invert() == diff(b, a)`. Ids pair only when one fork is the other's ancestor. |
| `Uni::promote_from_fork(name, &[PromotePattern])` | Scan the fork per pattern, dedup by content UID, insert matches on primary in one transaction. Mix vertex and edge patterns in one call. |
| `Uni::promote_from_fork_with_options(name, &[PromotePattern], &PromoteOptions)` | Promote with explicit merge options: `ext_id`-keyed upsert, delete-promotion, and a `ConflictPolicy`. See [Promote options](#promote-options). |
| `Session::flush()` | Flush the session's writer to L1. On a forked session this flushes the fork's L0 to its Lance branches. Fork creation auto-flushes the parent (primary or a parent fork) first, so most users never call this directly. |

### Fork-local schema additions

`Session::fork_schema()` mirrors `db.schema()` but lands new labels and edge types in the fork's persisted overlay (`catalog/fork_schemas/{fork_id}.json`) and the fork's in-memory `SchemaManager`. Primary's `catalog/schema.json` is **never** touched.

```rust
let forked = session.fork("scenario_1").await?;
forked
    .fork_schema()
    .label("OnlyOnFork")
    .edge_type("ONLY_ON_FORK", &["Item"], &["Item"])
    .apply()
    .await?;

// Strict-schema mode now lets the fork CREATE new fork-only entities:
let tx = forked.tx().await?;
tx.execute("CREATE (:OnlyOnFork)").await?;
tx.commit().await?;
```

Required only under `UniConfig { strict_schema: true, .. }`. In schemaless mode (the default) `BranchedBackend` materializes the dataset+branch on the fly without a schema entry; calling `fork_schema()` is harmless but unnecessary.

`apply()` errors with `UniError::InvalidArgument` on a non-forked session.

### Errors

Fork-related errors are mostly `UniError::Fork*` variants. Most map to a dedicated Python exception (a subclass of `UniError`):

| Rust variant | Fields | Python exception | Raised when |
|---|---|---|---|
| `ForkNotFound` | `name` | `UniForkNotFoundError` | The named fork does not exist. |
| `ForkAlreadyExists` | `name` | `UniForkAlreadyExistsError` | `ForkBuilder::new_()` on a name that is taken. |
| `ForkNameInvalid` | `reason` | `UniForkNameInvalidError` (a `UniInvalidArgumentError`) | The fork name is empty, all whitespace, too long, or contains control characters. |
| `ForkInUse` | `name`, `holder_count` | `UniForkInUseError` | `drop_fork` while sessions still hold the fork after `drop_fork_drain_timeout`. |
| `ForkInflightTx` | `name` | `UniForkInflightTxError` | `drop_fork` while a `Transaction` is still open on the fork. |
| `ForkHasChildren` | `name`, `children` | `UniForkHasChildrenError` | `drop_fork` while nested children exist — drop them first or use `drop_fork_cascade`. |
| `ForkSubtreeInUse` | `blockers` | `UniForkSubtreeInUseError` | `drop_fork_cascade` blocked by live sessions / open transactions in the subtree. No branch is deleted. |
| `ForkTagged` | `name`, `tags` | `UniForkTaggedError` | `drop_fork` (or `drop_fork_cascade`, naming the first tagged fork of the subtree) on a fork that has tags. Nothing is tombstoned; `untag_fork` each tag, then drop. |
| `ForkDamaged` | `name`, `state`, `tables`, `missing` | `UniForkDamagedError` | Opening or reading a fork needs files that are not where it looks for them. `state` says why: files were lost (`damaged`), or the store was `moved` or `copied`. See [Moving and copying a store](#moving-and-copying-a-store). |
| `ForkBudgetExceeded` | `current`, `max` | `UniForkBudgetExceededError` | Fork creation would exceed `UniConfig::max_forks`. |
| `PendingFlushTimeout` | `name` | `UniTimeoutError` | `drop_fork` could not drain pending async flushes within `UniConfig::drop_fork_drain_timeout` (default `10s`). |
| `ForkCorruptRegistry` | `message` | `UniForkCorruptRegistryError` | The on-disk fork registry failed to parse or validate. |
| `ForkLifecycle` | `name`, `stage`, `source` | `UniForkLifecycleError` | A create, open, drop, schema-overlay, tag, untag or list-tags step failed at the named `stage` (for example `create_branch`, `tombstoned_open`, `delete_branch`, `overlay_persist`, `tag`). `tag_fork` also raises it (stage `tag`) for a fork that has branched no datasets, which has nothing to tag. |
| `RestoreBlockedByForks` | `forks` | `UniRestoreBlockedByForksError` | `restore_snapshot` while any fork exists; drop them first. |
| `PropertyChangeBlocked` | `entity`, `property`, `change`, `blockers` | `UniPropertyChangeBlockedError` | `ALTER ... RENAME PROPERTY` or `DROP PROPERTY` while any fork exists (`blockers` names them, and whatever else is in the way): a fork keeps the property names it was created with. Drop the forks first. |
| `ReadOnly` | `operation` | `UniReadOnlyError` | Fork create, drop, tag or promote on a read-only handle, a flush of a read-only handle's fork, or a write on a pinned forked session. |

`ForkInflightTx` fires when `drop_fork` is called while at least one `Transaction` is alive on the fork — commit or roll back first, then retry. `forked.tx()` is fully writable; there is no read-only-fork restriction.

## Nested forks

`session.fork(name)` always parents the new fork on the *receiver* session — primary if the receiver is a primary session, the receiver's fork otherwise.

```rust
let primary = db.session();
let a = primary.fork("scenario_a").await?;
let tx = a.tx().await?;
tx.execute("CREATE (:Person {name: 'A-only'})").await?;
tx.commit().await?;

// Fork the fork. b's parent is a.
let b = a.fork("scenario_b").await?;
let tx = b.tx().await?;
tx.execute("CREATE (:Person {name: 'B-only'})").await?;
tx.commit().await?;

// b sees primary's rows + a's writes (snapshot at b's creation) + its own.
// a sees primary's rows + its own — not b's writes.
// primary sees only its own rows.
```

**Read resolution.** A leaf-fork read chains through Lance `base_paths` from the leaf's branch up through every ancestor branch to main. Lance handles this transparently — the depth cost is one extra commit lookup per level. Read latency through a depth-5 fork chain stays within a small constant factor of a depth-1 fork on the same query. All query types resolve through a nested fork — plain `MATCH`, filtered scans, vector ANN, and full-text search alike. (Branch scans use sequential predicate filtering rather than scalar-index pushdown, which is negligible for fork-sized datasets; vector/FTS and filtered reads over a fork-of-a-fork are supported.)

**Snapshot isolation at every level.** Writes on an ancestor *after* a descendant was created stay invisible to the descendant. Writes on a descendant never leak up. Sibling forks under the same parent are mutually isolated.

**Drop semantics.** `drop_fork(name)` errors with `ForkHasChildren` while any descendant exists, listing the immediate children. `drop_fork_cascade(name)` walks the subtree, pre-validates every node for live sessions and open transactions, and only then drops deepest-first via the single-fork path. A crash mid-cascade resumes through the existing tombstone recovery — partial cascade state is safe.

**Non-goals.** Hypothesis persistence (ASSUME-style snapshots) is *not* part of forks. Re-parenting a fork is not supported and not planned.

## Promotion and diff

Promotion and diff close the write-audit-publish loop. Identity is **content-addressed UID** for vertices (`SHA3-256(label, ext_id, properties)`) and an edge UID over `(src_uid, dst_uid, edge_type, properties)` for edges — so siblings off a shared parent, or two unrelated forks that happened to roll the same VIDs, compare correctly.

Promote's dedup finds primary rows whether or not primary has flushed them: UIDs the flushed UID index does not resolve are looked up again by a content scan of the label on primary.

### Diff

```rust
let diff = db.diff_fork_primary("audit").await?;
println!(
    "{} added, {} deleted",
    diff.vertices.added.len(),
    diff.vertices.deleted.len(),
);
for v in &diff.vertices.added {
    println!("+ ({} uid={}) {:?}", v.label, v.uid, v.properties);
}
```

Because the UID folds in the properties, an edited vertex or edge has a different UID on each side. The diff pairs the before and after rows back into one `changed` entry, with a `PropertyChange { key, before, after }` per differing property:

- **By `(label, ext_id)`, always.** An added and a deleted vertex with the same label and `ext_id` are one vertex edited, whatever the two views are.
- **By id, under shared lineage only.** When one side is the other's ancestor — primary against any fork (`diff_fork_primary`), or a fork against a descendant on its parent chain (`diff_forks`) — the descendant's rows with ids it inherited at its fork point are the ancestor's rows, so an added and a deleted vertex with the same inherited VID pair, and edges likewise by EID into `edges.changed`. An edge whose properties are unchanged but whose endpoint was edited is not reported: the endpoint's own entry in `vertices.changed` says it.

Ids never pair between unrelated views (sibling forks, or forks of different parents): each side allocates ids on its own, so an equal id says nothing. There an edit to a vertex without an `ext_id`, and any edge edit, still appears as one `deleted` plus one `added` row. Forks created before 7.0.0 recorded no fork-point id marks and pair by `(label, ext_id)` only.

`VertexPropertyChange` carries `uid` (before) and `after_uid`, plus `ext_id` and `vid` when they are the same on both sides; `EdgePropertyChange` carries the `eid`, the before endpoint UIDs and the `after_*` ones.

`ForkDiff::invert()` swaps `added` ↔ `deleted` and before ↔ after in every change, so `diff(a, b).invert() == diff(b, a)` by construction.

### Promote

`promote_from_fork` only inserts. A vertex the fork **edited** has another content UID than the one on primary, so it is inserted as a second vertex beside the original, and the copy has no `ext_id`, which the original holds. To bring edits back, give the vertices an `ext_id` and promote with [`PromoteOptions::with_upsert()`](#promote-options), which updates the original in place.

```rust
use uni_db::PromotePattern;

let report = db.promote_from_fork(
    "publish_q2",
    &[
        PromotePattern::label("Person"),
        PromotePattern::label("Document").where_clause("n.status = 'final'"),
        PromotePattern::edge_type("AUTHORED_BY"),
    ],
).await?;

println!(
    "inserted: {} vertices, {} edges; skipped {} UID conflicts, {} dup edges, {} orphan edges",
    report.vertices_inserted,
    report.edges_inserted,
    report.vertices_skipped_uid_conflict,
    report.edges_skipped_duplicate,
    report.edges_skipped_no_endpoint,
);
```

All inserts run inside a single primary transaction that commits at the end — partial-failure semantics are atomic across patterns. Edge endpoints must already exist on primary, or be inserted or updated in the same call by a vertex pattern; otherwise the edge is counted in `edges_skipped_no_endpoint` and skipped. An edge that primary already has between the same two vertices, with the same type and properties, is counted in `edges_skipped_duplicate`, so the same promote can run again.

!!! note "Auto-embedded labels"
    Promote matches vertices by content UID. Releases before 5.1.0 registered
    vertices of an auto-embedded label under a UID their stored row did not
    hash to, so promote inserts a second copy of each one the fork inherited
    and skips edges to it. A vertex flushed by such a release keeps the old
    entry until it is written again.

A promote inserts, updates, skips or deletes each row according to what primary
already holds. When a lookup of that fails, the promote stops: it returns
`UniError::ForkLifecycle` with stage `promote_lookup` (Python
`UniForkLifecycleError`, `err.stage == "promote_lookup"`), whose source is the
failure, and primary is left exactly as it was. Run the same promote again once
the cause is gone.

### Promote options

`promote_from_fork` is insert-only. `promote_from_fork_with_options` takes a
`PromoteOptions`:

| Constructor / field | Effect |
|---|---|
| `PromoteOptions::insert_only()` (default) | Same as `promote_from_fork`. |
| `PromoteOptions::with_upsert()` / `upsert` | A fork edit to a vertex that exists on primary, matched by `(label, ext_id)`, is applied in place instead of inserting a twin. Vertices without an `ext_id` keep the content-UID insert-or-skip behaviour. |
| `PromoteOptions::with_merge()` / `delete_promotion` | Upsert plus delete-promotion: primary vertices present at the fork point but removed on the fork are deleted from primary (`ext_id`-keyed; rows without an `ext_id` are reported, never deleted). Builds a fork-point baseline. |
| `.on_conflict(ConflictPolicy)` | For a vertex edited on both primary and the fork since the fork point: `ConflictPolicy::Skip` (default) leaves primary's value, `ConflictPolicy::Overwrite` applies the fork's. |

```rust
use uni_db::{ConflictPolicy, PromoteOptions, PromotePattern};

let report = db
    .promote_from_fork_with_options(
        "publish_q2",
        &[PromotePattern::label("Person")],
        &PromoteOptions::with_merge().on_conflict(ConflictPolicy::Overwrite),
    )
    .await?;
```

`PromoteReport` fields:

| Field | Meaning |
|---|---|
| `vertices_inserted` | Vertices inserted on primary. |
| `vertices_updated` | Existing primary vertices updated in place (upsert). |
| `vertices_skipped_no_op` | Fork rows matching a primary vertex by `(label, ext_id)` with identical properties. |
| `vertices_skipped_uid_conflict` | Fork rows skipped because primary already has the same UID. |
| `vertices_deleted` | Primary vertices removed by delete-promotion. |
| `vertices_skipped_no_ext_id_for_delete` | Removed fork-point rows without an `ext_id`; reported, not deleted. |
| `vertices_conflicting` | Vertices edited on both sides since the fork point, resolved per `on_conflict`. |
| `edges_inserted` | Edges inserted on primary. |
| `edges_skipped_duplicate` | Fork edges skipped because primary already has an identical edge: same type, same endpoints and same properties. |
| `edges_skipped_no_endpoint` | Fork edges skipped because an endpoint is not on primary. |
| `edges_skipped` | Edges touching a promoted vertex that no edge pattern in the call promoted. |
| `per_pattern_inserted` | Rows inserted per pattern, by position. |

In Python, `uni_db.PromoteOptions(upsert=..., delete_promotion=..., on_conflict=uni_db.ConflictPolicy.Skip)`
is passed to `db.promote_from_fork_with_options(name, patterns, options)`.

### Python

The same surface is available via `uni_db` in Python, sync and async.

!!! note "Async parity"
    Every `Uni` / `Session` fork method has an `AsyncUni` / `AsyncSession` twin with the same
    name and signature — `await db.diff_fork_primary(...)`, `await db.promote_from_fork(...)`,
    `await db.list_forks()`, `await session.fork(name).ttl(td).build()`, and so on.

=== "Python (sync)"

    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    db.schema() \
        .label("Person").property("name", "string").done() \
        .edge_type("KNOWS", ["Person"], ["Person"]).property("since", "int64").done() \
        .apply()
    session = db.session()
    with session.tx() as tx:
        tx.execute("CREATE (:Person {ext_id: 'p1', name: 'Alice'}), (:Person {ext_id: 'p2', name: 'Bob'})")
        tx.commit()

    # Two changes on a fork: a new person whom Alice knows, and another name for Bob.
    audit = session.fork("audit").build()
    with audit.tx() as tx:
        tx.execute("""
            MATCH (a:Person {name: 'Alice'})
            CREATE (a)-[:KNOWS {since: 2024}]->(:Person {ext_id: 'p3', name: 'Carol'})
        """)
        tx.execute("MATCH (b:Person {name: 'Bob'}) SET b.name = 'Robert'")
        tx.commit()

    diff = db.diff_fork_primary("audit")
    print(diff)
    for v in diff.vertices.added:
        print(v.label, v.uid, v.properties)
    for c in diff.vertices.changed:  # edited rows, paired by ext_id or inherited vid
        print(c.label, c.ext_id, [(p.key, p.before, p.after) for p in c.changes])

    # with upsert, since the fork edited a person who is on primary too
    report = db.promote_from_fork_with_options(
        "audit",
        [
            uni_db.PromotePattern.label("Person"),
            uni_db.PromotePattern.edge_type("KNOWS", where_clause="r.since > 2020"),
        ],
        uni_db.PromoteOptions(upsert=True),
    )
    print(report)
    ```

=== "Python (async)"

    <!-- doc-run: skip reason="the async twin of the block before, on the same database" -->
    ```python
    import uni_db

    db = await uni_db.AsyncUni.open("./my_db")  # with the fork made as above

    diff = await db.diff_fork_primary("audit")
    for v in diff.vertices.added:
        print(v.label, v.uid, v.properties)

    report = await db.promote_from_fork_with_options(
        "audit",
        [
            uni_db.PromotePattern.label("Person"),
            uni_db.PromotePattern.edge_type("KNOWS", where_clause="r.since > 2020"),
        ],
        uni_db.PromoteOptions(upsert=True),
    )
    print(report)
    ```

### Non-goals

- Schema migration during promote — a label / edge type the fork *declared* (`fork_schema()`) must be registered on primary before promote, or the call errors with `LabelNotFound` / `EdgeTypeNotFound`. Labels and edge types declared on neither side (schemaless) need no registration: diff covers them and promote inserts them schemalessly, as a `CREATE` on primary would.

## Cheaper alternatives for throwaway rollouts

A named, durable fork is the right tool when you want to **keep** or **promote** the result. For per-iteration speculation you intend to *discard* — a search or planning loop that opens a scenario, writes into it, reads it back, and throws it away — a full fork (~10 ms of Lance branch + registry + WAL work) is overkill. Two lighter primitives cost ~1 ms:

- **`Session::scratch()`** — a write-isolated, transient "fork" for speculation that **mutates**. It returns a transaction with a private L0 over a pinned base and an in-memory id allocator, giving read-your-writes (including edge traversal). Its `commit()` is **refused** — all writes are discarded on drop — and it never advances the global id allocator, so thousands of open-write-discard rollouts stay affordable. See [Scratch transactions](transactions-consistency.md#scratch-transactions-throwaway-write-isolation).
- **`Session::pin_to_version(snapshot_id)`** — the fork-free **read-only** snapshot: an in-memory pin, no Lance branch / registry / WAL. Prefer it over creating-and-dropping a fork per read-only iteration.

Reach for a real fork only when the result must survive — to diff, promote, tag, or keep across restarts.

| Rollout need | Use |
|---|---|
| Speculate with writes, then discard | `Session::scratch()` (~1 ms) |
| Read-only snapshot iteration | `Session::pin_to_version` (~1 ms) |
| Keep / diff / promote / tag the result | A real fork (`session.fork(name)`) |

## Snapshot vs Fork

| | Snapshot | Fork |
|---|---|---|
| Identity | Generated UUID; optional name | Name (user-chosen) |
| Mutable | No | Yes |
| Survives restart | Yes | Yes |
| Used for | Time-travel reads | What-if scenarios, audit, sandbox |
| API | `session.pin_to_version` | `session.fork(name)` |

## Storage layout

A fork is one Lance branch per dataset (vertex, edge-delta, adjacency). Reads chain to the parent via Lance's `base_paths` resolution. Primary writes after the fork-point are invisible to the fork; fork writes never appear on primary.

At fork creation, every dataset that exists on disk gets branched: the main label-agnostic `vertices` and `edges` tables, every `vertices_{label}`, and every `deltas_{type}_{fwd,bwd}` and `adjacency_{type}_{fwd,bwd}`. Datasets that don't exist yet (e.g. a label with no rows at fork-point, or a brand-new fork-only label) get materialized on-the-fly the first time the fork's writer touches them, with the parent commit on `main` left empty so primary's view stays untouched. The dynamic dataset → branch mapping is persisted into the fork's registry entry, so a restart recovers the same view.

A property that primary declares after the fork was created applies to the fork from its next open: values the fork already has for it are converted. If the fork has a value that the type cannot hold, the property stays undeclared on the fork.

On disk:

- `catalog/fork_registry.json` — the registry of all forks.
- `catalog/fork_schemas/{fork_id}.json` — per-fork schema overlay: the labels and edge types declared by `fork_schema()`, plus the names of the schemaless edge types the fork has written (recorded after each fork commit and after the fork's WAL replay, so a reopened fork keeps identifying them by name).
- `catalog/fork_tombstones/{fork_id}.json` — durable drop intent, removed on completion.
- `catalog/forks/{fork_id}/id_allocator.json` — per-fork VID/EID allocator, bootstrapped from primary's HWM at fork creation.
- `wal_forks/{fork_id}/` — per-fork WAL stream. Replayed in `at_fork`; primary's recovery never reads it.

## Moving and copying a store

A fork does not copy the tables it is made from. It reads their files at the path the store had when the fork was made, so a fork depends on that path:

- **Keep the path** of a store that has forks. If it must change, leave a symbolic link at the old path, or [promote](#promote) what you need and drop the forks before the move.
- **A bind mount at another path counts as a move.** Mount the store in a container at the path it has outside.
- **Copy a store with [`BACKUP`](../guides/cypher-querying.md#backup)**, which makes a store of its own, without the forks. After a copy made with a file tool, the forks of the copy still read the files of the original, and break when those are cleaned up. Opening such a fork logs a warning.
- **Lost files cannot be rebuilt.** The primary graph and the other tables of the fork still read, so save from the fork what you can.

`Uni::check_forks` compares the recorded path with the store's and looks for every file a fork reads:

```rust
for fork in db.check_forks(None).await? {
    println!("{}: {}", fork.name, fork.state);
}
```

```python
for fork in db.check_forks():
    print(fork.name, fork.state, [t.table for t in fork.tables if t.state != "sound"])
```

```bash
uni fork check --path ./storage    # exits with 0 only if every fork is sound
```

| State | Meaning | What to do |
|---|---|---|
| `Sound` | Every file is there. | Nothing. |
| `AtRisk` | Every file is there, but the fork was made under another spelling of the store's path and nothing keeps its files from being cleaned up. | Promote what you need and make the fork again. |
| `Copied` | The files are those of another store: this one is a copy. | Drop the fork here, or keep the original as it is. |
| `Moved` | The recorded path does not exist. | Move the store back, or leave a symbolic link at the old path. |
| `Damaged` | Files are missing from the store. | Save the tables that still read, then drop the fork. |

A fork has the worst state of its tables, in the order above. Each table also names one missing file, and the indexes without files. A missing index loses no rows, and only searches that use it fail: open the fork once from a writable handle, which corrects the indexes of a nested fork made by a release before 5.0.0, or build the index again.

A damaged fork opens where it can. A read that needs a missing file, or the open if the `vertices` table lacks one, fails with `ForkDamaged` and never answers without the rows.

## Concurrency and isolation

- **Fork creation does not block primary.** Reads and writes on primary continue at full throughput while a fork is being created.
- **Different forks proceed in parallel.** Same-name open-or-create serializes via a per-name async mutex.
- **Same-name fork sessions share a writer.** Two `session.fork("x")` calls on the same name resolve to the same `UniInner` (cached as `Weak<UniInner>` so the cache never extends a session's lifetime). A commit on session A is immediately visible to session B's reads — no flush required.
- **Multiple sessions can hold the same fork.** A holder count is tracked and `drop_fork` refuses with `ForkInUse` while sessions are alive, or with `ForkInflightTx` when an open transaction has yet to commit or roll back.
- **Compaction keeps what forks read.** The version of each primary table that a fork starts from is pinned until the fork is dropped, by whichever path the store is opened. Pins are internal: `list_fork_tags` does not show them and they do not block a drop. They keep old files of primary on disk, so drop forks you no longer need. Creating a fork and compaction may run at the same time; compaction then leaves the cleanup of old versions to its next run.
- **Forks can be dropped in parallel**, from one database handle.

!!! warning "Forks isolate data, not code"
    A fork isolates graph data and schema. Database-level plugin registrations are
    shared with forks; session-level registrations are scoped to that session and
    shadow instance entries. A fork is not a code-execution or privilege sandbox:
    loader permissions and capabilities still govern plugin execution.

## Fork-local indexes

A fork accumulates its writes on its own Lance branches, so a query on a forked session has to consult both the parent's indexes and the fork-local rows. A **fork-local index** builds a secondary index over just the fork's branch and **fuses** it with the parent index at query time — keeping point lookups, range scans, vector ANN, and full-text search fast on a fork without rebuilding any of primary's indexes.

!!! note "Python sync and async support"
    `fork.build_fork_local_index("Person", "email", "scalar_btree")` is also
    available in Python; await it on `AsyncSession`. Supported kind strings are
    `scalar_btree`, `sorted`, `vid_uid`, `vector`, `full_text`, and `sparse`.

```rust
use uni_db::store::fork::ForkLocalIndexKind;

let fork = session.fork("scenario").await?;
// ... writes on the fork ...
fork.build_fork_local_index("Person", "email", ForkLocalIndexKind::ScalarBtree).await?;
```

`build_fork_local_index(label, column, kind)` flushes the fork's pending L0 writes, then builds the index over the fork's branch. It errors with `UniError::InvalidArgument` on a non-forked session.

`ForkLocalIndexKind` selects what is built and how it fuses with the parent:

| Kind | Fuses via | Use for |
|---|---|---|
| `ScalarBtree` | `BtreeUnion` | Equality / `IN` point lookups on a scalar column. |
| `Sorted` | `SortedKWayMerge` | Range scans and `ORDER BY`. |
| `VidUid` | `VidUidForkFirst` | VID / UID identity lookups (fork-first, falls back to primary). |
| `Vector` | `AnnRerank` | Vector ANN search (top-k merge + rerank). |
| `FullText` | `Bm25Rrf` | BM25 full-text search (reciprocal-rank fusion). |
| `Sparse` | `SparseDot` | Learned-sparse `uni.sparse.query` (a branch scan re-scored by sparse dot product; the kind is a planner marker, no index file is written). |

The postings of inverted and sparse indexes belong to primary. On a fork, `uni.sparse.query` and an `ANY(x IN n.list WHERE x IN [..])` filter read all of the fork's nodes of the label, inherited ones included, so their cost grows with the label and not with the number of hits.

**Automatic building.** A background builder also creates fork-local indexes once a fork's per-label row count crosses a threshold, so most workloads never call the API directly:

| `UniConfig` field | Default | Purpose |
|---|---|---|
| `fork_index_build_threshold` | `10_000` | Per-fork, per-label row count that triggers an auto-build. |
| `fork_index_builder_interval` | `30s` | Background builder poll interval. |
| `disable_fork_index_builder` | `false` | Skip spawning the builder (e.g. in tests). |

**Seeing fusion in a plan.** When a fork-local index is used, `explain()` shows it in one of two node forms. A label scan with an equality filter on a `VidUid` or `ScalarBtree` column, or a sort on a `Sorted` column, becomes a `FusedIndexScan` node whose `FusionKind` is `VidUidForkFirst`, `BtreeUnion` or `SortedKWayMerge`. The lossy kinds (`Vector`, `FullText`, `Sparse`) appear only as a `FusedIndexScanWrapped` node around the original vector, full-text or sparse call, with kind `AnnRerank`, `Bm25Rrf` or `SparseDot`; the wrap is purely for observability, and runtime behaviour is identical. A `uni.search` call whose properties map has a `sparse` key is labelled `SparseRrf`, independent of fork-local indexes.

## Lifecycle admin

**TTL.** Stamp a wall-clock expiry on the fork; a background sweeper reaps expired forks via `drop_fork_cascade`.

```rust
let fork = session
    .fork("ephemeral")
    .ttl(std::time::Duration::from_secs(3600))
    .await?;
```

`UniConfig::fork_default_ttl` is the fallback when the builder doesn't specify a TTL. The sweeper polls every `UniConfig::fork_sweeper_interval` (default 60s); set `UniConfig::disable_fork_sweeper = true` in tests that race against TTL.

**Budget.** Cap total fork count to bound operational footprint:

```rust
let cfg = UniConfig { max_forks: Some(100), ..UniConfig::default() };
```

Hitting the cap surfaces `ForkBudgetExceeded { current, max }`. Counts include `Active + Pending + Tombstoned` so create/drop churn cannot slip past while tombstones await recovery.

**Tags.** Pin a Lance tag to the fork's branch tip per dataset. `tag_fork` flushes the fork first, so rows still buffered in its L0 are in the tagged versions; a fork that has branched nothing yet (no writes, and no data on its parent) has nothing to tag and fails with `ForkLifecycle { stage: "tag" }`. Tagged versions are GC-exempt: they survive Lance compaction, and later fork writes do not move the tag.

A tag pins its branch, and a tagged branch cannot be deleted, so **a tagged fork cannot be dropped**: `drop_fork` refuses it with `ForkTagged { name, tags }` before tombstoning anything, and `drop_fork_cascade` checks every fork in the subtree the same way. Untag the fork, then drop it.

```rust
db.tag_fork("audit-fork", "2026-q1-close").await?;
let tags = db.list_fork_tags("audit-fork").await?;
db.untag_fork("audit-fork", "2026-q1-close").await?;  // idempotent
db.drop_fork("audit-fork").await?;
```

Tags belong to their fork: two forks can each carry a tag of the same name, `list_fork_tags` lists only the fork's own (the tags on its branches), and `untag_fork` removes only the fork's own. The on-disk Lance tag is `fork_{fork_id}_{tag}_{dataset}`; tags written before 7.0.0 as `fork_{tag}_{dataset}` are still listed, block a drop and are removed by `untag_fork`. `list_fork_tags` returns the deduplicated user-visible tag names. A tag name has ASCII letters, digits, `.`, `-` and `_`; 64 bytes always fit, and more where the names of the labels leave room.

**Cancellation.** Forked sessions inherit a child cancellation token from their parent. Cancelling a parent cascades to every descendant; cancelling a child does not affect the parent. Each level is independent of its siblings:

```rust
let primary = db.session();
let a = primary.fork("a").await?;
let b = a.fork("b").await?;
let b_token = b.cancellation_token();  // capture BEFORE cancelling
primary.cancel();
assert!(b_token.is_cancelled());        // cascade reached the grandchild
```

`Session::cancel()` cancels the currently-held token and replaces it with a fresh one — capture token clones before calling cancel if you want to observe propagation in tests.

**Pin on forked sessions.** Pin a forked session to a snapshot the same way as a primary session. Reads route through the fork's branches at the pinned version; writes return `UniError::ReadOnly` while pinned. `refresh()` unpins.

## Operational signals

- `uni_fork_l1_flushes{fork=...}` — gauge incremented on every successful fork flush. A proxy for fragment growth on the fork's branches.
- `tracing::warn!` fires once per writer when the per-fork flush count crosses `UniConfig::fork_fragment_warn_threshold` (default 256). Forks are not compacted, so long-lived heavy-write forks should be `drop_fork`-and-recreate (or promoted) to bound fragment accumulation.

## Crash recovery

Recovery runs in `Uni::open` before any session is exposed.

- **Pending fork** (create crashed before completion) → rolled back. Branches force-deleted via the missing-branch-tolerant `lance_branch::delete_branch` wrapper.
- **Tombstoned fork** (drop crashed mid-2PC) → completed. Branches deleted, registry entry removed, tombstone + overlay files cleaned. If a branch cannot be deleted — a tag added to it while the fork was Tombstoned blocks the delete — the fork stays Tombstoned, with a warning naming the blocking tags, and the next open retries once they are removed.

- **Forks of releases before 7.0.0** → pinned. Those releases kept the files of a fork only as long as the store was opened by the path it had when the fork was made. The first writable open pins every existing fork, once, and logs a fork whose starting version is already gone. If a fork cannot be pinned, the open goes on, and compaction leaves old versions of that table on disk, with a warning, while the fork might need them.

Recovery is idempotent — running it twice is a no-op the second time.

## See also

- [Snapshots & time travel](snapshots-time-travel.md) — the read-only, point-in-time sibling of forks.
- Example notebooks — `bindings/uni-db/examples/forks.ipynb` (Python, sync), `bindings/uni-db/examples/forks_async.ipynb` (Python, async), `examples/rust/forks.ipynb` (Rust).
- Example programs — `crates/uni/examples/fork_promote.rs` (write-audit-publish), `crates/uni/examples/fork_nested.rs` (nested forks), `crates/uni/examples/fork_rule_developer.rs` (rule development on a fork).
