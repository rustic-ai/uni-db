# uni-db 7.0.2

Changes since [7.0.1](RELEASE_NOTES_7.0.1.md). This release corrects wrong answers and lost or stale rows.
Some queries return different results than before, and some statements that did nothing are now errors.

## Before you upgrade

- **The first writable open mends the store**, before it serves, and logs one line per repair. It takes longer
  than later opens: 0.4 s instead of 0.1 s for 200,000 nodes with 20,000 stale rows and a fork, in a local run. A
  read-only open mends nothing. See [Data written by earlier
  releases](#data-written-by-earlier-releases) for what it cannot mend.
- If an older release writes to the store afterwards, the next open with 7.0.2 does the work again.
- **Scores to compute again:** those stored from `uni.algo.pagerank`, `closeness`, the modularity of `louvain`,
  and, on graphs with parallel relationships or self-loops, `nodeSimilarity`, `triangleCount`, `kCore`,
  `maximalCliques` and `bridges`.
- **Statements that skipped a write are errors now.** They reported success and wrote nothing.

## Fixed: storage

- **A node that lost a label is gone from that label, whatever else was written with it.** A property write and
  `SET a:New REMOVE a:Old` between two flushes left the node in `MATCH (n:Old)`. A `DETACH DELETE` or `SET`
  through that match changed the living node.
- **A label named `staging`, or ending in `_staging`, keeps its nodes.** Every writable open deleted its table,
  and so did a compaction of the label without the ending.
- **A commit after a crash no longer makes the store unopenable.** The half-written last segment of the log is
  set aside at the next writable open, on forks too.
- **A write on a fork no longer takes entries out of primary's inverted and sparse indexes.** Searches on
  primary missed nodes that a fork had changed. These searches on a fork now scan the fork's nodes, and leave out
  the IDF factor.
- **A damaged small file is an error that names the file.** An empty or cut manifest, `latest`, claim or list of
  declared functions gave a panic, an unnamed error, or an open without the functions and triggers. If only
  `latest` is missing or empty, the open goes on from the newest manifest.
- **A fork that lost its branch of one table opens**, and only reads of that table fail, with `ForkDamaged`.
  `check_forks` reports it; it failed.
- A stored function or trigger that no longer parses is listed as inactive, and the open goes on.
- `list_snapshots()` leaves out a damaged manifest, with a warning.
- A fork's queue of index rebuilds is its own; it was written over primary's.
- An index name that starts with `__lance` is refused; such an index made every flush of its label fail. A
  refused index name no longer builds or replaces an index first.
- Nodes that an old release loaded in bulk are registered for fork promote even if the open had something else to
  repair first. `promote_from_fork` inserted duplicates of them.

## Fixed: Cypher

- **A subquery or pattern comprehension reads the variables of its own row.** `EXISTS {}`, `COUNT {}`,
  `COLLECT {}` and `[(a)-->(b) | b.x]` gave wrong rows without an error in these places:
  - in a branch of a `CASE` after the first, in `RETURN`, `WHERE` and grouping keys;
  - in the `WHERE` of a `MATCH` with two patterns, beside a condition on the other one;
  - in the `WHERE` and `ORDER BY` of a `WITH` that drops the variable, or gives its name to another;
  - in the `WHERE` of an `EXISTS {}` body;
  - in `CREATE .. SET c.k = COUNT { .. }`, which counted before the `CREATE` was complete.
- They now work in the property map of a node pattern, and a pattern comprehension or an element of `COLLECT {}`
  works in `SET` and `DELETE`.
- **`n.m.x` reads the key `x` of `n.m`.** In an aggregate, a grouping key, an `ORDER BY` and a map projection it
  read the property `x` of `n`, or failed, also for a component of a date (`sum(n.d.year)`).
- **A map is never taken for a node or a relationship by the names of its keys.** A document with `_id` and
  `_type`, or with `eid`, `src` and `dst`, came back as null, and was lost by `MERGE`, `DISTINCT`, grouping, a
  UNIQUE constraint and Locy keys. A map that spells what the engine itself writes, `_vid` with `_labels` or
  `_eid` with `_type`, is still read as the element until 8.0.0.
- **A null and a value of a wrong type mean the same in `RETURN`, `WHERE` and `SET`.** Results change:
  - `reduce()`, `all()`, `any()`, `none()`, `single()` and a list comprehension over a null list are null. Over a
    value that is no list they are an error.
  - `date.truncate('month', null)` and its relatives are null, not the current month, and so is
    `datetime.fromEpoch(1, null)`. `percentileCont(x, null)` is an error.
  - `localtime.truncate` and `localdatetime.truncate` without a value take the local time, as `localtime()` does;
    they took UTC.
  - `keys()`, `properties()`, `id()`, `elementId()`, `startNode()` and `endNode()` refuse a value they do not take.
  - `uni.bitwise.*` refuse a float or a text.
  - A map projection of a null is null. `properties(m)` of a map works.
  - `IN`, `head`, `last`, `tail`, `reverse`, loops and `FOREACH` take a vector as the list of its numbers.
- **A named path holds its whole pattern.** `length(p)`, `nodes(p)` and `relationships(p)` lacked everything after
  the last variable-length relationship or quantified group.
- **Quantified groups follow the rules of other relationships.** Results change:
  - The end `(b:A|B)` of a group accepts either label; only the first counted.
  - A group and the relationships beside it in one `MATCH` do not use a relationship twice, and a group to a node
    that an earlier clause bound may walk the relationship that clause used.
  - A group after a group with no named node between them starts where the first ends.
  - `OPTIONAL MATCH` of a group between bound nodes gives one row per match.
  - A relationship may follow a group: `(a) ((x)-[:R]->(y)){2} (b)-[:S]->(c)`.
- **`MERGE` does not match one relationship twice.** `MERGE (a)-[:R]->(b)<-[:R]-(c)` took one for both and created
  nothing. `MERGE` of a relationship without a name returns one row per match.
- **`LIMIT toInteger(rand() * n)` is drawn at each run**, also in a cached plan and a prepared statement. `SKIP` too.
- **A condition on two nodes that also bounds one of them is a join.** `MATCH (a:A), (b:B), (c:C)` with such
  conditions built every pair of nodes first, so its time and memory grew with the product of the labels (#384).
- `labels()` and `type()` take an element that a `WITH` took out of a list, a map or a path, as in
  `WITH relationships(p)[0] AS r RETURN type(r)`. They were refused with `InvalidArgumentType`.
- `(a)-[*0..1]->(b)` in a store without relationship types binds `b`, and checks its label.
- A pattern comprehension can name its path where none of its nodes is bound outside.
- A later clause of a `FOREACH` body can read what a `CREATE` or `MERGE` before it made.
- `*4294967296` in a pattern is a syntax error; the number wrapped.

## Fixed: Locy

- **`$name` in a command is always the parameter.** `QUERY r WHERE x = $x` read the column `x` if the rule had one.
- **Parameters reach every command**: `DERIVE`, `EXPLAIN RULE .. WHERE` and `ABDUCE .. WHERE` failed or read a
  column of the same name.
- **Each clause of a `DERIVE` rule writes through its own head.** A rule of two clauses wrote wrong or double
  relationships, or relationships to blank nodes.
- **The properties of a derived relationship read the whole matched row.** Only the two endpoints worked.
- **A rule condition with a subquery waits for the variables it reads.** Beside `IS .. TO y`, a subquery over `y`
  held for every row.
- **A subquery, a list comprehension and `reduce()` in a rule read the plain values that `IS .. TO v` and `ALONG`
  bind.** The rule failed with `UndefinedVariable`.
- `EXPLAIN RULE` returns the error of a yielded expression that fails.

## Fixed: algorithms, search, jobs and plugins

- **Scores on graphs with parallel relationships and self-loops.** `nodeSimilarity`, `triangleCount`, `kCore`,
  `maximalCliques` and `bridges` counted a neighbor once per relationship. `closeness` could be far above 1. The
  modularity of `louvain` depended on how the graph was projected.
- **`uni.algo.pagerank` gives the scores of `uni.algo.pageRank`.** It lost the rank of nodes without outgoing
  relationships.
- `uni.algo.sssp` finds nodes more than 10,000 hops away. `bidirectionalDijkstra` and `reachability` answer on a
  graph without relationships. `elementaryCircuits` finds the circuits and self-loops it missed.
- **An answer that a bound cut says so** in `result.warnings`, with the name of the option: `allSimplePaths`,
  `elementaryCircuits`, a quantified path cut at 100 hops, and `pageRank`, `eigenvectorCentrality`,
  `katzCentrality`, `labelPropagation` and `louvain` that had not settled.
- Multi-vector search returned at most 1,000 flushed rows, whatever `k` was.
- **A relationship type that a plugin serves follows the rules of a stored one** in a step of a pattern:
  - `[:Stored|Plugins]` reads both. It failed, and as a condition in `WHERE` it left the plugin's rows out.
  - `OPTIONAL MATCH`, `<-[]-`, `-[]-`, an end that is bound already, and "no relationship twice" hold.
  - Its ends are whole nodes with labels and properties, in a path and a pattern comprehension too.
  - A row whose `src_id` or `dst_id` is null or negative is an error. A null was read as the node with the id 0.
- **Built-in jobs run.** `uni.system.ttl_sweep` and others with a dot in the local name were scheduled and never ran.
- **`dropDeclared` drops what was declared**, whatever dots the name has. It reported success and left it callable.
- A declared procedure whose name has upper-case letters can be called in that spelling.
- **A very long timeout is no error**; it panicked. A `version_retention` too long for the clock keeps all
  versions; it fell back to 7 days.
- A restored job keeps its next run and its count of failures, and a cancelled job stays cancelled.

## Fixed: Python and the OGM

- **A `commit()` no longer stores a node twice** after a failing `after_*` hook, a cancelled `commit()`, or an entity
  added in two places. A changed entity is stored though the caller dropped it.
- All `after_*` hooks run, even if one fails; the first error is raised at the end. Hooks whose method name starts
  with `_` run.
- A `bulk_add` that fails after its load has landed raises that error, and the entities are stored.
- **Threads may share a session, a transaction, a cursor and a commit stream.** Some calls panicked, and a second
  reader was told the cursor had ended. `Session.cancel()` works while another thread runs a statement.
- A deep copy of a stored entity works.
- A `commit()` or `rollback()` of an async transaction from a callback of its own statement raises `RuntimeError`.

## Changed

- `SET`, `REMOVE` and `DELETE` of a variable that no clause binds, `SET n.a.b = 1`, and `CREATE (a)-[:R $p]->(b)`
  with a `$p` that is no map are errors.
- **`DERIVE` refuses a rule it cannot honor, and writes nothing**: a `DERIVE` clause with `FOLD`, `REQUIRE`, a
  `WHERE` after `FOLD` or `BEST BY`; clauses of different `PRIORITY`; an endpoint the body does not bind. Such rules
  still register. Write the `FOLD` in a rule with `YIELD KEY` and derive from it.
- A quantified group refuses an undeclared relationship type beside a declared one. It and a variable-length
  relationship refuse a type that a plugin serves, and so do `shortestPath` and `allShortestPaths`; they answered
  without its rows.
- Options out of their range are refused with `InvalidArgument`, such as a `dampingFactor` outside 0 to 1, a
  `samplingSize` of 0, or a `minLength` above `maxLength`. So is an interval of 0 for a background timer, which
  panicked; use the option that turns the task off.
- Scheduling a job that no plugin provides is refused. A stored job whose plugin is not loaded waits for it.
- An algorithm that reads incoming relationships refuses a named projection built without them.
- **`pageRank` with its defaults (20 rounds, tolerance 1e-6) warns on most graphs.** Raise `maxIterations` if your
  code treats a warning as a failure.
- A manifest is synced to disk before `latest` names it: one more directory sync per flush.
- **Two things take longer.** In local runs, a flush of 5,000 label changes took about 50% longer, because it now
  writes the removals, and so did a multi-vector search for 1,000 results. A variable-length relationship followed by
  another, returned as a path, was four times faster. Other queries measured were within 7% of 7.0.1.
- OGM: adding a stored entity, or updating a node deleted elsewhere, raises `SessionError`. What `after_load` sets is
  no longer written back. `after_*` hooks see `is_dirty == False`. `refresh()` and `rollback()` run the load hooks.
- Python: the sync builders of an ended transaction raise `UniTransactionAlreadyCompletedError`, as the async ones
  do. It was `RuntimeError`, which that class does not extend.

## Added

- `elementaryCircuits` takes `minLength` (1) and `maxLength` (10), and `allSimplePaths` takes `limit` (1000). The
  bounds are those of earlier releases.
- `LocyResult::notices()`, in Python `LocyResult.notices`: texts beside the coded warnings, such as a cut `ABDUCE`.

## Deprecated, removed in 8.0.0

- The spelling `uni.algo.pagerank`; use `uni.algo.pageRank`.
- In Rust: `StorageBackend::recover_staging`, `new_with_location_opts`, the fields of `JobDefinition` that nothing
  reads, `locy_eval::{eval_expr, eval_condition, eval_locy_expr}`, `locy_ast_builder::build_derive_create` and
  `LocyExecutionContext::lookup_derived_enriched`.

## Data written by earlier releases

The first writable open mends these:

- nodes under a label they have left, on primary, and on a fork when it is opened;
- the nodes of a label `staging` or `.._staging`, from the table of all nodes;
- the inverted and sparse indexes, built again if the database ever had a fork;
- bulk-loaded nodes that are missing from the content-id index.

It cannot mend these:

- **A node already changed or deleted through a label it had left.** A deleted node is gone; after a `SET` the node
  has the old label again.
- **A row the table of all nodes does not explain** stays, with a warning. Never delete it through a match by the
  old label if the node lives: `SET v:Old`, flush, `REMOVE v:Old`, flush. Find such rows with

      MATCH (v:Old) WITH collect(id(v)) AS byl
      MATCH (w) WHERE 'Old' IN labels(w)
      WITH byl, collect(id(w)) AS real
      RETURN [i IN byl WHERE NOT i IN real]

- **A fork's own view of a label `staging` or `.._staging`** whose table was deleted. The fork's other tables read.
- **An index that cannot be built again** is logged; the next writable open tries again, or run
  `db.indexes().rebuild('Label')` on primary.
- **Values, rows and relationships written from a wrong answer above.** Nothing marks them. Run again the statements
  that stored a path's length, a subquery's result, an aggregate over `n.m.x`, a list expression over a null list, or
  a truncated missing date, and a `MERGE` of several relationships or of maps with an `_id`.
- **Relationships that `DERIVE` wrote** from a rule of several clauses, one listed under "Changed", a condition with a
  subquery beside `IS .. TO`, or a `$name` that was also a variable of the rule. Look at the counts before you delete:
  - where only the rule writes the type, delete all its relationships and run `DERIVE` again;
  - blank nodes: `MATCH (n) WHERE size(labels(n)) = 0 AND size(keys(n)) = 0 RETURN count(n)`. A program may use
    blank nodes on purpose;
  - double relationships: `MATCH (a)-[x:X]->(b), (a)-[y:X]->(b) WHERE id(y) < id(x) DELETE x`;
  - wrong ones: `MATCH (a:A)-[x:X]->(b:B) WHERE NOT EXISTS { MATCH (a)-[:E]->(b) } DELETE x`, with the body of the
    clause in place of `(a)-[:E]->(b)`. This also deletes an `X` written by hand.
- **Duplicate nodes an OGM session stored.** Find them with
  `MATCH (n:L) WITH n.key AS k, collect(id(n)) AS ids WHERE size(ids) > 1 RETURN k, ids`.

A stored job may run once right after the first open.

## Known limits

- A bulk load or an index rebuild on a fork, on a label whose index has a file of its own, ends with an "index
  rebuild" warning, as in 7.0.1.
