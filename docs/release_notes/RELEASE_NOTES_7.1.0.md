# uni-db 7.1.0

Changes since [7.0.1](RELEASE_NOTES_7.0.1.md). This release corrects wrong answers and lost or stale rows.
Some queries return different results than before, and some statements that did nothing are now errors.

## Before you upgrade

- **From 6.x or older**, do the [7.0.0 checklist](RELEASE_NOTES_7.0.0.md#upgrading-what-to-check-first) first
  (back up, `uni fork check`, apply your schema once), then go straight to 7.1.0. After the first writable open,
  6.0.0 and older cannot open the store.
- **A scheduled `uni.system.ttl_sweep` starts to delete.** Every run failed so far. It deletes the nodes whose
  `__ttl`, in milliseconds since 1970, has passed. Look for it with `CALL uni.periodic.list()` and cancel it if you
  do not want that.
- **Some statements that ran are syntax errors or type errors now.** Rewrite them first:

  | Before | Now |
  |---|---|
  | `MATCH (a) RETURN a.x MATCH (b) RETURN b.x` answered the last `RETURN` only | two statements, or `WITH` in place of the first `RETURN` |
  | `UNWIND [1] AS x MATCH (n)` returned nothing | end with `RETURN`, a writing clause or `CALL` |
  | `CALL uni.schema.labels() RETURN 1` | `CALL uni.schema.labels() YIELD label RETURN 1` |
  | `CREATE (:P {born: 2020})` with `born` a `DATE` stored 1975-07-14 | `date({year: 2020})` |

  Stored text is held to the same rules. A procedure fails when it is called and a trigger when it fires (see the
  log). **A store with a Locy rule that has a clause after `RETURN` inside `EXISTS {}`, `COUNT {}` or `COLLECT {}`
  does not open**: correct the rule with the release before, or open with `skip_invalid_locy_rules(true)` and
  register it again.
- **The first writable open mends the store**, before it serves, and logs one line per repair. It takes longer
  than later opens: 0.4 s instead of 0.1 s for 200,000 nodes with 20,000 stale rows and a fork, in a local run. A
  read-only open mends nothing. See [Data written by earlier
  releases](#data-written-by-earlier-releases) for what it cannot mend.
- If an older release writes to the store afterwards, the next open with 7.1.0 does the work again.
- **Scores to compute again:** those stored from `uni.algo.pagerank`, `closeness`, `louvain`,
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
- **A label or relationship type that was dropped can be declared again**, as a new one. It failed with "already
  exists", or, with `IF NOT EXISTS` and the schema builder, reported success and did nothing. It is refused while a
  fork exists that still has the old columns, and where rows written since the drop would lose a value.
- **A named snapshot can be read after a label, a type or a property was declared later.** It found no nodes of such a
  label, and failed on such a property.
- **A fork reads its own values of a property that primary declared later.** They were null once the fork was opened
  again.
- **A fork opens after primary declares a label with a type that a value the fork wrote does not fit.** It could not
  be opened again.
- The value of a deleted node, or one replaced since, no longer refuses the declaration of a property.
- **A relationship type declared over existing relationships no longer doubles them.** A match without a type
  returned each of them twice, also after the store was opened again.
- **A transaction that is open while a label or a relationship type is declared keeps what it saw and wrote.** It
  lost the nodes and relationships that others had changed since it began, and its own relationships for good.
- **An index that cannot be built is an error of the statement that asked for it**, full-text and scalar too.
  `uni.schema.dropIndex` removes the stored index, not only its entry in the catalog. `load_schema` builds the
  indexes it adds.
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
- **Promoting a fork with `upsert` keeps the new relationships of the nodes it updates.** They were counted in
  `edges_skipped_no_endpoint` and left out. An inherited relationship of an edited node is not doubled, and a
  repeated promote without `upsert` does not copy a node again.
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
- **Properties named like a part of a date** (`year`, `day`, `hours`) are read from nodes, relationships and maps.
  `CREATE (p {year: 1}) RETURN p.year` failed.
- A statement reads what it has just written: label checks, subqueries, and the first relationship of a new type.
- `shortestPath` and `allShortestPaths` take an end without a label or a name. They hold every end to the labels in
  the pattern: `(b:A|B)` asked for all of them, and the labels of a bound end were ignored.
- **`$session.<key>` can be read in every statement of a session**, in transactions, prepared statements and Locy
  programs too. A parameter `session` of the caller that is no map is refused beside session parameters.
- A comment in a query is no part of a column name, a function named in one pair of backticks is found, and an
  unknown snapshot id is `SnapshotNotFound`.
- `(a)-[*0..1]->(b)` in a store without relationship types binds `b`, and checks its label.
- A pattern comprehension can name its path where none of its nodes is bound outside.
- A later clause of a `FOREACH` body can read what a `CREATE` or `MERGE` before it made.
- `*4294967296` in a pattern is a syntax error; the number wrapped.
- **A long chain of `AND` or `OR` after a `WITH` is planned quickly.** 1,000 terms took more than ten seconds.
- **A Python program that ends right after an async call no longer crashes.** It could end with a segmentation fault,
  after its work was done.
- A very deep statement no longer ends the process when it is prepared, compiled or registered as a Locy rule, or is
  the body of a stored procedure.
- **A node or relationship keeps its properties under another name.** After `WITH coalesce(a, b) AS n`,
  `CASE .. THEN n END AS n` or `COUNT { WITH a AS n .. }`, a property that is not declared, or that nothing else in
  the query read, was null.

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
- **`BEST BY`, `ALONG` and `FOLD` no longer take another column of the same name.** These gave wrong rows without an
  error:
  - a rule of several clauses, or a recursive one, with `BEST BY e.c` that yields another value as `c`;
  - a name of `ALONG` or `FOLD` that is also a column of the rule or a property in its `KEY`;
  - a recursive `COUNT` with `BEST BY`;
  - a rule read by another whose `YIELD` has the outputs of its `FOLD` in another order.
- `BEST BY` takes any expression, yielded or not. A rule with a `FOLD` has the columns it yields, in that order.
- **`semiring = bdd_exact` computes exact probabilities** without `exact_probability`. It gave 0.5 for a proof whose
  probability is 0.75.
- `WHERE` after `FOLD`, `REQUIRE` and `YIELD` read the properties of a node `KEY`.
- A probabilistic fact without `FOLD` that is derived several times is reported, by default too.
- `returned_rules` also holds for rules derived on the first read of `derived`.
- `EXPLAIN RULE` shows the folded value and the right clause.

## Fixed: algorithms, search, jobs and plugins

- **Scores on graphs with parallel relationships and self-loops.** `nodeSimilarity`, `triangleCount`, `kCore`,
  `maximalCliques` and `bridges` counted a neighbor once per relationship. `closeness` could be far above 1. The
  modularity of `louvain` depended on how the graph was projected.
- **`uni.algo.pagerank` gives the scores of `uni.algo.pageRank`.** It lost the rank of nodes without outgoing
  relationships.
- **`uni.algo.louvain` runs the whole algorithm**, not its first step only: fewer and larger communities. A path of
  200 nodes gave 100 communities. **Stored community ids change.**
- `uni.algo.diameter` returns `path`, a list of node ids. It was null.
- **A full-text index over several properties is built.** It stayed `STALE` and no search used it. An existing one is
  built at the next flush of its label, or by a rebuild.
- A search no longer fails where another label declares a property of the same name with another type.
- `similar_to` takes two literal vectors.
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
- **`(n:A|B)` and `WHERE n:A OR n:B` return the nodes of a label that a plugin serves**; they left them out. A pattern
  without a label reads stored nodes only, and a test for a plugin's label on it gives a warning.
- `OPTIONAL MATCH` on a plugin's label answers `labels(n)` and the whole node, and a join on ids a plugin gives
  compares all 64 bits of them.
- Conditions on names that a plugin serves no longer change ids or join wrong nodes. The engine evaluates every
  filter itself; a `CatalogTable` is not handed filters or a limit.
- `CALL uni.bitwise.*` answers as the functions do: null for null, and shifts outside 0 to 63 are refused.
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
- OGM: relationship properties given as a dict are validated by the model and get its defaults.
- `LocyConfig.allow_partial` can be read, and an unset `timeout_secs` is `None`.
- A `commit()` or `rollback()` of an async transaction from a callback of its own statement raises `RuntimeError`.

## Changed

- `SET`, `REMOVE` and `DELETE` of a variable that no clause binds, `SET n.a.b = 1`, and `CREATE (a)-[:R $p]->(b)`
  with a `$p` that is no map are errors.
- **A query ends with `RETURN`, a writing clause or `CALL`, and nothing follows `RETURN`**; a `CALL` of a procedure
  with results needs `YIELD` inside a longer query. In a Locy program each complete Cypher statement is a command
  with a result of its own.
- **`DATE` properties refuse a number**, in a list too. It was stored as days since 1970. Rows that hold such a date
  are still read. A `TIMESTAMP` property takes an integer as nanoseconds since 1970, as before.
- These are refused and were accepted:
  - `YIELD` of a score that a search does not compute, and `n._uid`; both were null;
  - an index on a property that is not declared or that it cannot index, and a second vector index on a property.
    Stores that have one still open;
  - two indexes that would be stored under one name, the index names `_vid_idx`, `_uid_idx` and `ext_id_idx`, and
    `indexes` in the options of `uni.schema.createEdgeType`, which ignored it;
  - a `maxsim` rerank on a property that is no multi-vector; it scored 0.0;
  - `ALTER LABEL`, `ALTER EDGE TYPE`, `uni.schema.dropLabel`, `dropEdgeType` and `dropConstraint` of a name that does
    not exist.
- `uni.temporal.validAt` and its relatives say that a property name must be a literal text.
- `uni.periodic.list()` has a fourth column, `last_error`.
- Declaring a label or type that exists, dropping an index that does not, and `compact` of an unknown name raise
  `LabelAlreadyExists`, `EdgeTypeAlreadyExists`, `IndexNotFound`, `LabelNotFound` and `EdgeTypeNotFound`.
- `SHOW CONFIG` lists the options in effect; it returned nothing. `SHOW STATISTICS` answers before the first flush,
  and has a column `live`.
- `uni plugin install` says that it only checks that a plugin loads. The history of the prompt is kept in the state
  directory of the user, not in the current one.
- **`DERIVE` refuses a rule it cannot honor, and writes nothing**: a `DERIVE` clause with `FOLD`, `REQUIRE`, a
  `WHERE` after `FOLD` or `BEST BY`; clauses of different `PRIORITY`; an endpoint the body does not bind. Such rules
  still register. Write the `FOLD` in a rule with `YIELD KEY` and derive from it.
- In Locy, a `PRIORITY` in a recursive rule, and clauses that compute different values after a `FOLD`, are compile
  errors. The first failed with an internal error, the second used one clause's expression for all.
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
- OGM: `session.get(Model, uid=...)` raises `QueryError`; it never found anything.
- Python: Locy errors raise `UniLocyCompileError` or `UniLocyRuntimeError`; both extend `UniQueryError`. A plugin with a
  write procedure and without `ProcedureWrites` raises `UniInvalidArgumentError`.
- Python: the sync builders of an ended transaction raise `UniTransactionAlreadyCompletedError`, as the async ones
  do. It was `RuntimeError`, which that class does not extend.

## Added

- `elementaryCircuits` takes `minLength` (1) and `maxLength` (10), and `allSimplePaths` takes `limit` (1000). The
  bounds are those of earlier releases.
- Documentation: pages for upgrading, operations, security, plugin catalogs, and every procedure, function and error.
  Its examples are run by the tests.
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
