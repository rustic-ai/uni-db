# uni-db 7.0.1

Changes since [7.0.0](RELEASE_NOTES_7.0.0.md).

## Fixed

- **`ABDUCE` works on relationship types with required properties.** In 7.0.0 a positive `ABDUCE` failed
  with a `NOT NULL` constraint violation when it proposed a relationship whose type declares a required property,
  which is what the schema builder's `.property(...)` declares. The proposal is now made, and lists the
  required properties in `properties` with the value null: they need a value when you create the
  relationship. If you made properties nullable to avoid the error, you can declare them required again.
- **An edit that a constraint forbids no longer ends `ABDUCE`.** It is listed with `validated` false, and the
  other candidates are still tried.
- **Constraints are checked when a statement ends, not as each clause writes.** A statement that created a
  relationship and gave it its required properties in a later clause was refused, although it left a valid
  graph: `CREATE (a)-[r:T]->(b) SET r += {..}`, `MERGE ... ON CREATE SET r += {..}`, and others. This worked in
  6.0.0, before relationship types were held to `NOT NULL`, `EXISTS` and `CHECK`. The same shapes now work on
  nodes, where they were refused in earlier releases too.
- **Unique values can move between entities in one statement.** `MATCH (n:Item) SET n.position = n.position + 1`
  and a swap of two unique values no longer fail on the value another row is about to give up. This covers
  `UNIQUE`, `NODE KEY` and `ext_id`, on nodes and relationships, and rows promoted from a fork.
- **The labels a relationship type asks for may be set after the relationship is created**, or removed in the
  statement that deletes it.
- **Flushes, schema changes, snapshots and forks finish while another task keeps writing.** They waited for a
  moment with no background flush running, which steady writes may never leave. Creating a fork then took 10
  seconds, and `flush()`, a schema change, or creating, deleting or restoring a snapshot failed after
  `flush_drain_timeout` (15 minutes by default). They now wait only for the flushes that started before them, or
  hold new ones back for a moment; commits go on meanwhile.

## Changed

- **A declared trigger's action is one statement.** An action that fails leaves nothing behind. Before, what it
  had written up to the failure stayed.
- **A Locy program refused by a constraint leaves its transaction rollback-only**, as a refused Cypher statement
  does. Before, the transaction could sometimes go on.
- **Some writes cost a little more, others much less.** In local runs, creating relationships took about 5%
  longer than in 7.0.0, and setting a property on many nodes in one statement 2–3% longer. Setting a property
  on nodes that have a unique key was more than ten times faster, and `MERGE` on them more than three times.
