# RFC: 7.0.2, the 29 reproduced bugs and the classes behind them

> **State on 2026-12-29:** Carried out, and to be released as 7.1.0, not as 7.0.2 as planned here (not released yet). What it leaves for 8.0.0 is open.

- **Date:** 2026-12-28
- **Baseline:** 7.0.1 (main `017e19e34`)
- **Target:** 7.0.2. No breaking change of the Rust or Python API, no new store format.

**Evidence marks.** **[M]** measured on the released 7.0.1 Python package, with a control that is right. **[M2]** the same, and confirmed by a second run. **[R]** read in code. **[U]** unverified. Paths are under `crates/` unless they start with `bindings/`. Line numbers are those of 7.0.1. Sizes: S up to 60 lines, M up to 300, L more, without tests; all are estimates.

## 1. Summary

For each bug the wrong pattern was written down as something that can be searched for, and searched in all crates and bindings. Suspicious siblings were run on the released package.

| Verdict | Bugs | Meaning |
|---|---|---|
| Class | 20, in 15 classes | One cause with several effects; one change fixes them and stops new ones |
| Pattern | 4 | The same mistake in independent places |
| One-off | 5 | Searched, no other broken site |

- The search found more bugs of the same causes, many of them silent. Most are fixed by the same change (sections 3 and 4); section 5 has the rest.
- **Most urgent: C1.** After a relabel together with a property write, a statement on the old label can delete or overwrite a living vertex [M2].
- Nearly all are old. Where 6.0.0 was run it is mostly wrong as well; known exceptions are in section 10.
- Three kinds of damage in existing stores can be repaired when 7.0.2 opens them (section 6). Most of the others can't be detected.
- Several wrong answers become errors (section 7). Decisions needed: section 11.

## 2. Verdict for each of the 29

| Bug | What happens | Verdict | Section |
|---|---|---|---|
| store-runtime-1 | Relabel with a property write: the old label is back after the flush | Class | C1 |
| store-storage-2 | A fork removes entries from primary's list and sparse indexes | Class | C2 |
| api-foundation-4 | A damaged declarations file panics the open | Class | C3 |
| store-storage-1 | A label `staging` or `X_staging` loses its table | One-off | O1 |
| store-runtime-4 | A torn last log segment blocks the open one crash later | One-off | O2 |
| planner-2 | `OR` with a pattern comprehension is filtered too early | Class | C4 |
| planner-3, 4, 5 | Quantified patterns: end labels, undeclared type, unnamed node | Class (one) | C5 |
| planner-1 | A named path ends after its variable-length part | Class | C6 |
| planner-12 | `LIMIT` with `rand()` is drawn once | One-off | O3 |
| executor-2 | `MERGE` of an unnamed relationship: one row where two match | One-off | O4 |
| api-foundation-1 | A user's map comes back as null | Class | C7 |
| operators-1, 2 | `reduce` over null; a value that is no list counts as an empty list | Class (one) | C8 |
| executor-4 | `CREATE` drops a parameter that is not a map | Pattern | P1 |
| locy-2 | `$param` is missing in `DERIVE` | Class | C9 |
| locy-1 | Rows of every clause go through every `DERIVE` head | Pattern | P2 |
| locy-3 | A relationship property in a `DERIVE` head fails | One-off | O5 |
| plugins-1 | Built-in jobs are accepted and fail at every run | Class | C10 |
| plugins-3 | Algorithms cut their answer silently | Class | C11 |
| plugins-7 | A huge interval panics | Class | C12 |
| plugins-16 | Wrong scores on parallel edges and self-loops | Class | C13 |
| plugins-12 | `pagerank` and `pageRank` differ | Pattern | P3 |
| plugins-15 | `bidirectionalDijkstra` panics without edges | Pattern | P4 |
| bindings-1, 2, 3 | OGM: changes lost, entities stored twice | Class (one) | C14 |
| bindings-4 | `Session.cancel()` fails from another thread | Class | C15 |

### What the classes have in common

1. **A rule has a second copy, and the copy lacks a part of it.** C2, C5, C8, C9, C14, P3, P4.
2. **A part is taken for the whole, and nobody is told.** C1, C4, C7, C11, P1, P2.
3. **A value from the user or from storage is trusted.** C3, C10, C12.

AGENTS.md already states the rule for many of them ("honoured completely or refused", "a failed lookup is an error"). The source checks cover only some of the places where it applies. So each class gets a guard as well as a fix (section 8).

## 3. The classes

### C1. The flush works out old state behind a filter meant for something else

**Cause.** `uni-store/src/runtime/writer.rs:8147` (`overwrite_only`) works out which labels a vertex left only if the vertex has no property row in the buffer. A vertex that also got a property write in the same flush window keeps its live row in the old label's table.

**Population.** 14 places derive old state at flush, 2 are broken [R], both reproduced [M]. A matrix of 664 scenarios and 44 questions: right before the flush; 210 scenarios return extra rows after it, in scans, expansion and every search kind.

| Vertex moved from `Old` to `New` with a property write, then | Expected | 7.0.1 |
|---|---|---|
| `MATCH (v:Old) DETACH DELETE v` | nothing deleted | the living `New` vertex is deleted [M2] |
| `MATCH (v:Old) SET v.x = 99` | nothing matched | the vertex becomes `Old` again and loses `New` [M2] |
| `MERGE (:Old {..})` | 1 created | 0 created [M] |

The second broken place: a label-only change after a flush makes `created_at()` and `updated_at()` null [M].

**Fix (S).**
1. Take every relabelled, undeleted vertex, with no condition on properties. One batched label lookup; each stored label it no longer has gets a tombstone at the vertex's write version.
2. Keep the re-read of properties for vertices without a property row, and carry the stored times along.

Rejected: hiding stale rows at read time. It costs every scan and leaves the indexes wrong. Existing stores: repair R1.

**Tests.** `bugs/relabel_reads.rs` with property writes in all orders; a `Relabel` operation in the fault model, which has none today; an invariant check: the live rows of a label table are the vertices whose main row has that label.

### C2. A fork writes files that are not branched

**Cause.** The postings of inverted and sparse indexes are one dataset for the whole store. The flush (`writer.rs` 8550-8576) and four functions in `index_manager.rs` write them without asking whether the writer is a fork.

**Population.** 11 kinds of shared structure, 3 broken: inverted postings, sparse postings, and the rebuild queue `index_rebuild_state.json`. Flush, compaction, `VACUUM` and bulk load on a fork all harm primary. Full-text, vector, scalar and edge answers stay right [M].

| Case | Expected on primary | 7.0.1 |
|---|---|---|
| Fork updates 2 of 5 vertices | 5 found | 3 [M] |
| `VACUUM` on a fork nobody wrote to, after primary added 3 | 8 | 5 [M2] |
| Fork takes over primary's pending rebuild | 60,005 | 5 in 2 of 4 runs [M] |

**Fix (M).**
1. A fork never writes postings. The four functions return at once on a fork. Forks don't read postings, so they lose nothing.
2. Index managers are made only by `StorageManager`. The two flags must be separate: `forked` (no postings) is always set; `refuse_rewrites` is not set for a fork's bulk load, which needs the rewrite to fill MUVERA columns.
3. `sparse_search` scans whenever the session is a fork, not only when the table has a branch.
4. Each fork gets its own queue file under `catalog/forks/{id}/`.

Rejected: postings per fork; a new layout that only gives forks speed. Existing stores: repair R2.

**Tests.** New `fork/fork_shared_indexes.rs`: every write route by every index kind, literal ids expected on primary, fork and sibling, and after a reopen. The queue case is ordered with a pause point.

### C3. The open trusts stored data

**Cause.** `uni/src/api/mod.rs:2987` wraps the loading of the user's declarations in an `expect` that was written for built-ins only.

**Population.** 61 `expect`/`unwrap` sites on the open path and 1,898 opens with altered JSON: 2 places panic, the other being C12. Of 34 kinds of damaged file, 8 are refused without naming the file, and 4 are lost silently [M].

**Correction to the review:** no declaration written by 6.0.0 or 7.0.0 was found that fails to load. The panic needs a damaged file today.

**Fix (M).**
1. Return an error that names the file; never overwrite it. An empty declarations file is damage too.
2. A declaration that no longer parses becomes inactive with a warning, as triggers do now.
3. A read-only open writes nothing. Today it can rewrite `declared_plugins.json` [M].
4. One helper names the file in every parse error of the open path.
5. `list_snapshots()` skips an unreadable older manifest with a warning.
6. Sync the manifest before `latest` is written [R]. Costs one directory sync per flush: measure.

**Tests.** Damage every small file of a store that uses all features, open, commit, crash, open. The test lists the directory, so a new file kind is covered without editing it. It would have found O2 as well.

### C4. An incomplete list of names is used as complete

**Cause.** `Expr::free_variables()` returns the names and a flag `complete`. For subqueries and pattern comprehensions the flag is false. Callers take only the names.

**Population.** 30 sites drop the flag: 9 silently wrong, all reproduced; 4 refuse valid queries; 2 unsure; 15 safe.

| Case | Expected | 7.0.1 |
|---|---|---|
| planner-2 | 1 row | 0 [M] |
| Locy: `EXISTS {(y)..}` in a rule where `IS e TO y` binds `y` | 1 relationship | `DERIVE` writes 2 [M2] |
| `CREATE (c)<-[:S]-(a) SET c.k = COUNT {(c)<-[:S]-()}` | 1, 1, 1 | stores 0, 1, 2 [M2] |
| `WITH a.n AS n WHERE COUNT {(a)-->()} = 1`, same in `ORDER BY` | a2 | none; wrong order [M] |

**Fix (M).** One question that includes the scope, in `uni_cypher::visit`:

```rust
/// The names of `scope` that `expr` may read, at any depth. Never too few.
pub fn reads_of<'s>(expr: &Expr, scope: impl IntoIterator<Item = &'s str>) -> Vec<&'s str>
```

- All 9 sites and the 4 refusals use it. `SET` is folded into `CREATE` only if the list is complete, since a subquery reads what the `CREATE` changes.
- Delete `collect_expr_variables`, `variable_set` and the separate walk in `uni_locy::compiler::scope`, all crate-private.
- 8.0.0 makes `names` private, so the compiler refuses the mistake.

**Tests.** Family `opaque_reads` in `metamorphic/placement.rs`: 4 kinds of body in 8 places, against the value computed in a `WITH` before.

### C5. Planning a relationship step exists four times

**Cause.** Ordinary steps have two copies (declared and undeclared types), quantified groups a third, `MERGE` a fourth (`uni-query/src/query/planner.rs:7299-8705`, `executor/write.rs:5300-5455`). Rules added to one are missing in another.

**Population.** 8 broken sites, 6 in groups and 2 in `MERGE`, all reproduced.

| Case | Expected | 7.0.1 |
|---|---|---|
| planner-3, 4, 5 | see section 2 | rows missing or wrong [M] |
| `MERGE (a:A)-[:R]->(b:B)<-[:R]-(c:A)` with one edge stored | 5 nodes, 3 relationships | nothing created [M2] |
| A step after a group reuses the group's relationship | 2 rows | 4 [M] |
| A group to an end bound by an earlier `MATCH` | 5 rows | none [M] |

**Fix (M to L).** Four shared answers, used by every copy: `end_label`, `step_types`, `step_scope`, `Anchor`. An undeclared type beside a declared one in a group is refused in 7.0.2 and served in 8.0.0. Groups get a hidden step variable when the clause has another relationship, so uniqueness holds. Merging the four copies waits for 8.0.0.

**Tests.** `cypher_path/qpp_region_map_oracle.rs` from 4 cases to a product of end label, types, bound end, following part and `OPTIONAL`, against the written-out pattern. `cypher_write/merge_matches_as_match.rs` with patterns that could reuse an edge.

### C6. Several operators build one path, and not all extend it

**Cause.** The final `BindPath` is skipped when the path variable is already in scope (`planner.rs:7886-7909`), and a variable-length step has put it there.

**Population.** 8 sites, 5 broken, all reproduced. Also: plain hops before a group vanish from the path; after a flush, nodes before a variable part have null properties [M].

**Fix (M).** `BindPath` extends an existing path column. In `plan_path` one local `OpenPath` with one `close(plan)`, called before each variable step, before each group, and at the end. The prefetch of path elements also covers the part already stored.

**Tests.** Every sequence of up to 4 parts of fixed, variable and group (120 shapes) on a chain, before and after a flush: `nodes(p)`, `relationships(p)` and `length(p)` must equal the chain. Same function as C5: one author, C5 first.

### C7. A map is taken for an entity because of its keys

**Cause.** `entity_ref_from_map` (`uni-common/src/value.rs:2389`) guesses from keys such as `_id`, `eid`, `src`, `edge_type`. Everything that asks for identity then compares only the id. Nothing in the engine writes these spellings.

**Population.** 12 recognizers, 8 broken, all reproduced. The review understated it: `{_id: 7, _type: 'user', x: 1}` is enough.

| Two maps that differ only in `x` | Expected | 7.0.1 |
|---|---|---|
| `count(DISTINCT m)` | 2 | 1 [M2] |
| `MERGE (n {m: c})` for both | 2 nodes | 1, a lost write [M2] |
| Unique constraint | accepted | refused; 6.0.0 accepted it [M] |
| `properties(n)`; OGM `all()` | all properties; 2 objects | null; 1 object [M] |

**Fix (M).** Accept only what the engine writes: `_vid` with `_labels`, or `_eid` with a type or an endpoint. Delete all other spellings. A map that is not a complete entity stays a map; no error becomes null. In 8.0.0 a map is never an entity.

**Tests.** `bugs/user_maps_are_not_entities.rs` with 13 key sets on every route. A unit test that every map the engine produces is still recognized, against over-tightening.

### C8. List expressions have their own rules for null and wrong types

**Cause.** `reduce.rs`, `common.rs:1572` and `expr_compiler.rs:77` restate what `row_eval::node::elements` decides. `reduce` never reads the null mask; a value that is no list becomes `[]`.

**Population.** All 142 built-ins with null and 8 wrong types, 1,911 cells, compared between the columnar and the row route: 13 broken groups, all reproduced.

| Case | Expected | 7.0.1 |
|---|---|---|
| `reduce(t = 0, x IN n.missing \| t + x)` | null | 0 [M] |
| `WHERE all(x IN n.l WHERE x > 0)`, `n.l = 7` | type error | the row is kept [M] |
| `date.truncate('month', null)` | null | the start of the current month [M2] |

**Fix (M).** One list loader for comprehension, quantifiers and `reduce` that calls `node::elements`; `reduce` applies the null mask; the older functions call the row function; an explicit null in `truncate` gives null. A vector counts as a list, except in `UNWIND` and `+`, where the change waits for 8.0.0.

**Tests.** The matrix as a test over the function table, so new functions are covered.

### C9. Each Locy command hands over parameters by itself

**Cause.** `eval_condition` and `eval_expr` (`uni-query/src/query/df_graph/locy_eval.rs:56, 120`) have no parameters; a caller must know a second function.

**Population.** 9 calls without parameters, 8 broken, 7 reproduced separately.

**Correction to the review.** Its fix would have spread a worse bug: the lookup asks the row's columns before the parameters. `QUERY y WHERE w = $w` with 7 returns the rows with 5 and 7 [M2]. In other commands the same name clash causes wrong writes [M].

**Fix (M).** In this order: `parameter()` reads parameters only; commands take them from the execution context; the forms without parameters are deprecated and have no caller.

**Tests.** 23 positions, 3 ways to run, a parameter name that is unused and one that equals a column, each against the literal.

### C10. A dotted name is split at one place

**Cause.** `uni.system.ttl_sweep` is registered split at the first dot and looked up split at the last (`uni-plugin-builtin/src/procedures/periodic.rs:340`).

**Population.** 16 sites, 4 broken, 2 reproduced. New: after `dropDeclared('acme.geo.dbl')` the function still runs until the next open [M2].

**Fix (S).** `QName::same_name` compares the whole text, in the scheduler and in the provider lookup, so stored jobs work after the upgrade. Scheduling a name that no provider has is refused. Drop uses the installers' split.

**Tests.** Names with one, two and three dots, for every kind of declaration and for jobs across a reopen.

### C11. A fixed bound cuts the answer

**Population.** 21 bounds, 6 cut silently, all reproduced.

| Case | Expected | 7.0.1 |
|---|---|---|
| `allSimplePaths`, complete graph of 8 | 1957 | 1000 [M] |
| `elementaryCircuits`, ring of 11 | 1 | 0 [M] |
| Multi-vector search, k = 1500, flushed | 1500 | 1000 [M2] |
| `ABDUCE` with 36 candidates | 36, or a warning | 10, no warning [M] |

**Fix (M).** Options `limit`, `minLength`, `maxLength`; a statement warning on every cut, through a defaulted trait method. Remove the multi-vector cap. Default bounds stay in 7.0.2, so that a call that returns 1000 rows today doesn't run into a timeout.

**Tests.** Full count or a warning. `visible_rows` with k above 1000. A list of all bounds in `scripts/ci/`; a new bound without a line fails.

### C12. Unchecked arithmetic on numbers from the user

**Population.** 31 sites, 7 broken, 6 reproduced.

| Case | Expected | 7.0.1 |
|---|---|---|
| Interval just below the limit, stored; open seconds later | opens | panic at every open [M2] |
| Interval 0 for auto-flush, fork sweeper or compaction | refused | the background task dies silently [M] |
| `[:R*4294967297]` | 0 rows | 2 [M] |

The first needs an absurd number, so it is unlikely. The second is an easy mistake.

**Fix (M).** `checked_add` (affected stores open again), typed refusal of 0 and of values out of range, `try_from` instead of `as`. Restored jobs keep their stored next run and failure count.

**Tests.** Every `Duration` in the configuration with 0 and the maximum: refused, or the task is alive.

### C13. Algorithms for simple graphs read a multigraph

**Population.** All 37 algorithms against brute force on 15 small graphs: 6 broken, all reproduced [M]: `nodeSimilarity`, `triangleCount`, `kCore`, `bridges`, `louvain`, and self-loops in `elementaryCircuits`.

**Fix (M).** One `simple_neighbours` helper; separate repairs for `bridges` and `louvain`. In the same files: `closeness` above 1 on disconnected graphs, and options that are accepted out of range (`samplingSize: 0`, damping 2.0, `walkLength: -1`).

**Tests.** The brute-force oracle over random multigraphs, and invariance when edges are doubled.

### C14. Nobody owns the state of an OGM entity

**Cause.** The state is spread over the entity, the pending lists, a weak map and the transaction. User hooks run in the middle of the bookkeeping.

**Population.** 62 combinations of state and operation: 38 wrong, all reproduced; 38 on 7.0.0 and 41 on 6.0.0. Sync and async agree in all 59 shared cases.

| Case | Expected | 7.0.1 |
|---|---|---|
| Change entities in a loop, commit | all stored | only those still referenced [M] |
| `tx.add` or `bulk_add` of a stored entity | 1 row | 2 [M2] |
| `session.add(audit)` inside a hook | stored | lost [M] |
| Async commit cancelled as it lands, then retried | 1 row | 2 [M] |

**Fix (M).** A new `_SessionCore` shared by both sessions. One `claim()` before every insert. Changed entities are held strongly. Commit becomes: take the work, write, settle without user code, then run all `after_*` hooks and raise the first error. **Prototype [M]:** 38 wrong cases become 5; the existing suite gives the same result (482 passed, 5 skipped).

Left over: lists and dicts changed in place (3), documented now, tracked in 8.0.0; stale objects after `query.update` and `query.delete` (2), a separate finding of the review (bindings-8).

**Tests.** The table itself, sync and async. Cancellation stops at a gate, not after a time.

### C15. The binding's borrow flag is used as a lock

**Cause.** A method keeps its borrow of the Python object while the statement runs with the interpreter lock released. Another thread is refused, or panics.

**Population.** 18 exclusive methods, 11 refused during a call, all reproduced. 23 plain borrows, 19 can panic, 5 seen.

| Case | Expected | 7.0.1 |
|---|---|---|
| `Session.cancel()` during a query | cancelled | `Already borrowed` [M] |
| `with session.tx()` fails while another thread uses it | the body's error, rolled back | other error, still open [M2] |
| Two threads read one cursor | each row once | one is told there are no more rows [M] |

**Fix (M).** `cancel` and `__exit__` take a shared reference. `Transaction` hands out an `Arc`, so no borrow spans a statement. Builders use `try_borrow`. Each cursor has one state behind one lock. Changing pins and hooks during a query stays refused.

**Tests.** The holder stops on an event inside a callback; no sleeps.

## 4. Patterns and one-offs

| | Cause | Population | Fix | Size |
|---|---|---|---|---|
| **P1** executor-4 | `if let` without `else` (`write.rs:3774, 4240, 4597`), no target check in the planner. Also: `SET z.x = 1` with a mistyped variable is "ok" and writes nothing [M2]; the same for `SET n.a.b` [M] | 10 forms, 5 sites | One target check for `SET`, `REMOVE`, `MERGE`, `FOREACH`; one `pattern_properties` for nodes and relationships | M |
| **P2** locy-1 | Rows are joined without their clause (`impl_locy.rs:2711`). Also: `FOLD … REQUIRE c > 100 DERIVE` writes although the sum is 5 [M2]; an unbound head variable makes a blank node [M] | 9 consumers, 4 broken | Evaluate and write clause by clause. Heads with `FOLD`, `REQUIRE`, `PRIORITY` or an unbound variable are refused by the `DERIVE` command | M |
| **P3** plugins-12 | A second PageRank loses the rank of sinks: one node gives 0.15, not 1.0. `sssp` stops at 10,000 hops | 4 pairs, 2 broken | Call the right implementation; keep name, arguments and columns. `sssp` is bounded by the node count | M |
| **P4** plugins-15 | "No edges" is read as "no reverse edges" (`projection.rs:171`). Also `reachability(reverse: true)` | 24 uses, 3 broken | Store whether the reverse side was built | S |
| **O1** store-storage-1 | Open and rewrite drop `{table}_staging`, which nothing has written since March 2026 | 17 name families; this one, and index names `__lance*` | Delete the call and the drop; the trait method stays, empty, until 8.0.0. Refuse index names that start with `__lance` | S |
| **O2** store-runtime-4 | A torn last segment is accepted but left in place (`wal.rs:1088-1215`) | 6 sites, 1 broken, for primary and fork logs | A writable open moves the file to `wal_set_aside/` before the first write. Stuck stores: the message names the manual step | S |
| **O3** planner-12 | The random count is folded into the cached plan | 2 sites | Keep it as `CountExpr::Param`, evaluated per run. One list of varying functions instead of four | S |
| **O4** executor-2 | A shortcut asks whether the relationship is named (`write.rs:3531`) | 5 shortcuts, 1 broken | Remove that condition | S |
| **O5** locy-3 | The property map goes into the generated statement unevaluated (`locy_ast_builder.rs:140`) | 8 generators, 1 broken | Evaluate per row, carry the values in the batch | S |

**Corrections to the review:**
- **O1:** the rows aren't lost. The main table keeps them, and an unlabelled `MATCH` returns them [M].
- **O2:** a killed process doesn't leave a torn file. It takes a power loss or an operating system crash [R].
- **P2:** the refusals sit in the `DERIVE` command, not in the compiler. A registered rule that no longer compiles would fail the open.

## 5. New bugs that belong to no class above

**`n.m.x` reads `n.x` (V4).** In aggregates, group keys, `ORDER BY` and map projections, the property `x` inside a map or date `n.m` is read from the node itself (`uni-query-functions/src/df_expr.rs:832`). `sum(n.m.x)` gives 130 instead of 5 if the query also reads `n.x`, and an error otherwise [M2]. One of 5 callers is broken: a one-off. **Fix (S), in 7.0.2:** use the entity's column only when the base is a variable. Test: `e.k` against `e['k']` with a decoy property on the node.

**Not in 7.0.2:**

| Finding | When | Why |
|---|---|---|
| `EXPLAIN RULE` shows discarded rows, and one of two derivations | later 7.0.x | Writes nothing; touches the provenance store |
| Labels or properties on a bound `DERIVE` head are ignored; one `NEW` variable in two heads makes two nodes | 8.0.0 | Needs a decision on meaning; documented now |
| Unread fields of `JobDefinition` | 8.0.0 | Public fields; deprecated now |
| NaN and infinite scores arrive as null; a missing edge weight counts as 1.0 | 8.0.0 | Changes results; documented now |
| Findings of the review that rest on reading only | not planned here | Each needs a failing test first |

## 6. Stores that are already wrong

| | Damage | Repair by 7.0.2 |
|---|---|---|
| **R1** | Stale rows under a label a vertex has left (C1) | One pass at the first writable open: compare each label table with the label index and write the missing tombstones. Forks: at their own writable open. About 0.4 s per million labelled rows [U], from a measured id scan |
| **R2** | Missing postings (C2) | Rebuild inverted and sparse indexes once, only if the store ever had a fork. A rebuild by hand works today: `db.indexes().rebuild('Label')` on primary [M] |
| **R3** | Dropped `*_staging` tables (O1) | Refill from the main table with the existing `backfill_declared_label`, for labels with these names only [R] |

**Order:** R3, R1, R2, after log replay and before serving. A crash in between repeats them; each must be safe to repeat.

**How a repair is marked done.** Two new writer features in the snapshot manifest. Older releases ignore them and drop them when they save, so the repair runs again after a downgrade, as it should. Ordinary features are stamped on **every** save, and recovery can save before the repair has run. That would mark a store as repaired that isn't [R]. So these two follow the rule of `content_uids_without_nulls`: a manifest made from one without the feature does not gain it, and only the finished repair adds it. The existing `register_missing_uids` pass uses the ordinary kind and may have this hole [U]: check it in the same work.

**Not repairable.** The release notes name the shapes and give queries where there are any:
- Vertices changed or deleted through a stale label.
- Relationships and blank nodes from C4, C9 and P2. Derived edges carry no mark. There are tested queries for P2 that find them if the rule is known.
- Values computed by C4, C6, C8 and V4; scores from C13 and P3 that were written back.
- Nodes and relationships a `MERGE` did not create (C5, C7). Running it again creates them.
- OGM duplicates (C14). A query finds equal nodes; whether they are intended is the user's to say.

## 7. What users will notice

**Errors instead of wrong answers or silence**
- `[x IN 5 | x]`, `all(x IN 5 …)`, `keys(5)`; `SET` on an undefined variable or on `n.a.b`; a relationship `$p` that is not a map.
- A quantified group with an undeclared type; `DERIVE` on heads with `FOLD`, `REQUIRE`, `PRIORITY` or an unbound variable.
- Unknown job names, interval 0, options out of range.
- OGM: adding a stored entity again, or updating a node that was deleted elsewhere.
- A damaged or empty declarations file stops the open.

**Other changes**
- More, fewer or different rows wherever section 3 says so. `pagerank` and multigraph scores change.
- OGM: all `after_*` hooks run even if one fails, and values set in `after_load` are no longer written back.
- Jobs that never ran start to run.
- The first open of an affected store takes longer.

## 8. Guards

| Guard | Class |
|---|---|
| Source rules: `free_variables().names` only in `visit.rs`; `IndexManager::new` only in `manager.rs`; no panic on the open path; no split of qualified names; no unchecked time arithmetic; no `.borrow(py)`; OGM state changed only in the core | C2, C3, C4, C10, C12, C14, C15 |
| Product tests: path shapes, group shapes, function by argument type, state by operation, route by index kind | C2, C5, C6, C8, C14 |
| Oracles: relabel in the fault model, multigraph brute force, "one rule with two clauses equals two rules" | C1, C13, P2 |
| Lists that must be complete: answer bounds, configuration durations, stored files | C3, C11, C12 |

Expected values come from the openCypher reference, the TCK, arithmetic or the written-out equivalent, never from the engine under test. Order comes from pause points, never from time or retries. Tests go into existing test binaries. AGENTS.md gets the new rules for C2, C4, C7 and C10.

## 9. Plan

One release, one PR, pushed once, with version and notes included.

| Step | Content | Files shared inside the step |
|---|---|---|
| 0 | All failing tests, and one build of 7.0.1 with them: each must fail for the stated reason | |
| 1. Storage | C1, O1, O2, C2, C3, then repairs R3, R1, R2 | `writer.rs`, `manager.rs`, `api/mod.rs` |
| 2. Query | O4 and P1, V4, O3, C4, C7, C8, C5, C6 | `planner.rs`, `write.rs`, `df_udfs.rs` |
| 3. Locy | C9, P2, O5, after C4 for the rule filters | `locy_eval.rs`, `locy_derive.rs` |
| 4. Plugins | C10 with C12, P4, C13, P3, C11 | `scheduler.rs`, `search_procedures.rs` |
| 5. Python | C14 from the prototype, C15 | `bindings/` |
| 6 | One common build; all local gates as on the PR, both TCKs, the Locy oracle; upgrade test with stores written by 6.0.0, 7.0.0 and 7.0.1; the measurements below | |
| 7 | Black Book, website, stubs, release notes. In the same PR: the fix for the perf gate on Azure, and publishing that waits for the crates.io index | |

- Steps 1 to 5 can run in parallel. Step 3 needs C4 from step 2. C5 and C6 have one author.
- Step 1 stands alone: if a later step drags, it can be released first.
- Each fix is reverted once to see its test fail.
- **Measure before and after:** flush with relabels, the extra sync per flush, first open with repairs, joins beside subqueries, groups with a second relationship, multi-vector search at k = 100 and 1000, `triangleCount` and `nodeSimilarity`.

## 10. Risks and limits of this evaluation

| Risk | Answer |
|---|---|
| R1 writes to every upgraded store | It adds tombstones only, where main row and label index agree. Tested on stores made by each release, and with a crash inside the repair |
| C7 tightened too far: an entity loses its identity | Unit test over all producers; both TCKs; the Locy oracle |
| Refusals stop programs that run today | Only where the answer was wrong or the write was dropped; listed in the notes |
| C14 changes hook order and retry | Prototype passes the existing suite; the table is the contract |
| The PR is large | One commit per class, each with its tests |

- **No fix but the C14 prototype has been built.** The sizes are estimates.
- **Regressions known:** planner-2 (6.0.0 refused the query), one form of the `MERGE` bug in C5 (since 7.0.0), and the wider reach of C7 (since 7.0.0).
- **Not run on older releases:** the newly found bugs in C10 to C13, P3 and P4.
- **Not tested:** object stores; fork diff and promote over stale rows; JSON full-text and MUVERA indexes with a fork's bulk load; jobs added from Rust across a restart.
- "No other site" means none was found by the search described, not a proof.

## 11. Decisions needed

| | Question | Recommendation |
|---|---|---|
| 1 | Repair stores automatically at the first writable open (R1 to R3)? | Yes. Otherwise a statement on an old label can still delete living data after the upgrade |
| 2 | Turn the wrong answers of section 7 into errors in a patch release? | Yes. Each one stores or returns wrong data today |
| 3 | One release, or storage first? | One release, storage first in the work, so that it can be cut early |
| 4 | Correct the `pagerank` scores under the same name? | Yes |
| 5 | Keep the default bounds and warn? | Yes; no default bound in 8.0.0 |
| 6 | Stop writing back values set by `after_load`? | Yes. With the fix for lost changes, a read-only loop would otherwise rewrite every node |
| 7 | Refuse the open if the declarations file is damaged or empty? | Yes. Functions and triggers decide what is written |
| 8 | Name the unrepairable shapes in the release notes? | Yes. They are silent |
