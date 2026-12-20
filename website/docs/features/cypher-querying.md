# OpenCypher Querying

Uni uses OpenCypher as its primary query language, with extensions for vector search, time travel, and admin procedures. This keeps graph queries expressive and readable.

`id(node)` and `id(relationship)` return signed integer identities. Virtual
entities created by procedures use negative IDs, so `id(node) < 0` identifies
a virtual node. Comparisons, ordering and arithmetic use the same integer
returned to the caller; `elementId(entity)` is its string representation.

## What It Provides

- Pattern matching for nodes and relationships, including `OPTIONAL MATCH` for left-outer-join semantics.
- Aggregations, ordering, filtering, and window functions (`OVER` clause).
- `MERGE` for upsert operations with `ON CREATE SET` / `ON MATCH SET`.
- `SET` / `REMOVE` for updating properties and labels on existing nodes and relationships.
- Procedure calls for algorithms, snapshots, and indexes.

## Example

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let results = session
        .query_with("MATCH (p:Person) WHERE p.age > $min RETURN p.name")
        .param("min", 30)
        .fetch_all()
        .await?;

    println!("{:?}", results);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()
    results = session.query_with(
        "MATCH (p:Person) WHERE p.age > $min RETURN p.name"
    ).param("min", 30).fetch_all()

    print(results)
    ```

## Semantics Worth Knowing

- **MERGE preserves other labels.** Matching `(n:A {key: ...})` against an
  existing `A:B` node keeps both labels, including through `ON MATCH SET`
  property updates and when returning `labels(n)`.

- **Anonymous MERGE deduplicates too.** Repeated identical inputs to
  `MERGE (:Account {key: 'same'})` find the node created earlier in the statement,
  just as a named pattern does. Concurrent conflicting MERGE creates can require
  a transaction retry, including when the competing write has flushed.
- **MERGE inside FOREACH merges.** `FOREACH (x IN [1, 1] | MERGE (:N {k: x}))`
  creates one node: each iteration's `MERGE` sees the nodes the earlier
  iterations created, and `ON MATCH SET` / `ON CREATE SET` apply as they do
  outside `FOREACH`. Earlier releases ran a `FOREACH`-body `MERGE` as `CREATE`
  (two nodes here) and ignored `ON MATCH SET`.
- **A write anywhere is a write.** `Session::query` (and `session.query` in
  Python) refuses a statement that writes in any position, not only at top
  level: `MATCH (n) FOREACH (x IN [1] | SET n.p = x)` is refused like
  `MATCH (n) SET n.p = 1`, and so is a write inside a `CALL { }` body or a
  `UNION` arm. Authorization classifies such a statement as a write too, and
  lists the labels a `CALL { }` or `EXISTS { }` body names. Earlier releases
  let a `FOREACH` write through `Session::query` and authorized it as `read`.
- **`CALL { }` bodies.** A body may combine statements with `UNION` /
  `UNION ALL` (`CALL { … RETURN 1 AS v UNION ALL … RETURN 2 AS v }`). A body
  that writes runs once per input row, even when rows repeat. A statement may
  end with a unit subquery (`MATCH (n) CALL { WITH n SET n.v = 1 }`), which
  returns no rows.
- **A row sees the earlier rows' writes, and a clause sees every row's.**
  `MATCH (n) UNWIND [1, 1, 2] AS x SET n.v = coalesce(n.v, 0) + x` leaves
  `n.v = 4`, as three separate statements would. The same holds wherever a
  write runs once per row: a correlated `CALL { WITH n, x SET n.p = n.p + x }`,
  a `FOREACH` body, `MERGE … ON MATCH SET` / `ON CREATE SET`, and a write
  made through another variable bound to the same entity (a body's
  `MATCH (m) WHERE id(m) = id(n) SET m.p = …`, a `FOREACH` body's `MERGE`).
  The clauses after a write see the writes of *every* row, the later rows'
  included: `MATCH (n:P) UNWIND [1, 2] AS x CALL { WITH n, x SET n.p = n.p + x }
  RETURN n.p` on `{p: 0}` returns 3 twice, matching the reference openCypher
  behaviour, and so does
  `RETURN n.p` after a plain `SET`, a `FOREACH`, or a `CALL` that returns
  something else. A `CALL` body's own `RETURN` is evaluated in its run (1, then
  3 above). Earlier releases read each row's copy of `n` as of the `MATCH`:
  the `CALL` above left `p = 2` and returned 1 and 2, and a `RETURN` after
  `FOREACH` read the pre-`FOREACH` value.
- **Which writes a `SET` item sees.** The plain items of one `SET` clause
  (`n.p = expr`) all read the entity as it was before them:
  `SET n.x = 100, n.y = n.x + 1` on `{x: 10}` gives `y = 11`, and
  `SET n.a = 1, n.b = n.a` leaves `b` null. A map item (`n += map`,
  `n = map`) is seen by every item after it, and itself sees the items
  before it: `SET n += {x: 100}, n.y = n.x + 1` gives `y = 101`. A later
  `SET` clause sees all of an earlier one's writes
  (`SET n.x = 100 SET n.y = n.x + 1` gives 101). Relationships follow the
  same rule. Earlier releases did not let a later item see a `+=` item
  (`y = 11`).
- **`WITH DISTINCT … ORDER BY` sorts the projected columns only.** As with
  `RETURN DISTINCT`, an `ORDER BY` after `WITH DISTINCT` may name only what
  the `WITH` projects (or an expression over it):
  `MATCH (n) WITH DISTINCT n.name AS name ORDER BY n.age RETURN name` fails
  with `SyntaxError: UndefinedVariable` (GQLSTATUS 42N44), because the
  deduplicated rows no longer carry `n`. Earlier releases accepted it.
- **Recursive queries report budget exhaustion.** `WITH RECURSIVE` has a
  1,000-round iteration budget. If convergence has not been established within
  that budget, the query reports an iteration-limit error instead of returning
  a successful partial result.

- **Parameters must be supplied.** A query that references `$x` without a
  value for `x` fails with `UniError::ParameterMissing { names }` before it
  reads or writes anything -- including `CREATE`, `SET`, `MERGE` and Locy
  rules. `names` lists every missing parameter of the statement, in order of
  first appearance (`RETURN $a, $b` with no parameters: `["a", "b"]`), even one
  in a branch no row would reach. `EXPLAIN` plans without parameters. A
  parameter supplied as `null` is a value, not a missing parameter. This holds
  for `SKIP` and `LIMIT` too: `LIMIT $k` with no `k` is `ParameterMissing`, not
  a syntax error.
- **`SKIP` and `LIMIT` take parameters on every path.** `LIMIT $k`,
  `SKIP $s` and expressions over parameters (`LIMIT $page * $size`) work in
  `query_with`, transactions, cursors, `profile()`, Locy Cypher passthroughs and
  subquery bodies. A prepared statement keeps the parameter until it executes,
  so `session.prepare("… LIMIT $k")` succeeds and each `execute` may pass a
  different `k`. The value must be a non-negative integer (or an integral
  float); anything else fails the execution with the same error a direct query
  reports.
- **Relationship type disjunctions** (`[r:R|Q]`) match any listed type, whether
  each type is declared in the schema or not.
- **Declared endpoints never drop a match.** An edge type's declared source and
  destination labels are enforced when edges are written, including by the
  bulk loader. A pattern that does not label an endpoint is narrowed to them
  only when every stored edge of the type is known to conform: types created
  by this release are, types in a store written by an earlier one are
  `unverified` until `CALL uni.admin.verifyEdgeEndpoints()` (or
  `uni.admin.verifyEdgeEndpoints('R')` for one type) finds none violating.
  Unverified, the pattern reads every vertex and matches violating edges --
  correct, but on a large graph `MATCH ()-[r:R]->()` is much slower
  (LDBC SF1 `WORK_AT`: about 6 s unverified, 0.3 s verified). The procedure yields
  `edge_type`, `edges_checked`, `source_violations`, `target_violations` and
  `conformance`; it runs on the primary database, not on a fork.

## Use Cases

- Relationship queries and graph traversals.
- Pattern matching with filters and aggregations.
- Admin and metadata procedures.

## When To Use

OpenCypher is the best choice when your data model is graph-shaped and you need expressive relationship queries, not just key-value lookups or SQL tables.

## Locy Integration

When you need recursive rule-based reasoning, hypothetical analysis, or abductive remediation workflows, use Locy on top of Cypher.

- Start at [Locy Overview](../locy/index.md)
- Learn syntax in [Locy Language Guide](../locy/language-guide.md)
- See advanced workflows in [DERIVE / ASSUME / ABDUCE](../locy/advanced/derive-assume-abduce.md)
