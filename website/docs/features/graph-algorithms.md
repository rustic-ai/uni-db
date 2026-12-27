# Graph Algorithms

> Looking to **author your own** graph algorithm as a plugin — in Rust, WASM, Rhai or Python?
> See [Plugins → Guest Graph Algorithms](../plugins/graph-algorithms.md).

Uni includes a built-in graph algorithm library exposed through Cypher procedures. Use it to compute centrality, clustering, paths, and connectivity without exporting data.

Built-in algorithms run over a projection of declared labels and edge types: declare them with `db.schema()` first. Procedures take positional arguments, starting with the list of node labels and the list of edge types to project.

## What It Provides

- Centrality: PageRank, betweenness, closeness, eigenvector, Katz.
- Connectivity: WCC, SCC, bridges, articulation points.
- Paths: Dijkstra, bidirectional Dijkstra, Bellman-Ford, A*, k-shortest, all simple paths, all-pairs shortest paths.
- Community detection: Louvain, label propagation.

## Example

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::open("./my_db").build().await?;
    let session = db.session();

    let rows = session.query(
        "CALL uni.algo.pageRank(['Person'], ['KNOWS']) YIELD nodeId, score RETURN nodeId, score ORDER BY score DESC LIMIT 10"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.open("./my_db")
    session = db.session()
    rows = session.query(
        "CALL uni.algo.pageRank(['Person'], ['KNOWS']) YIELD nodeId, score RETURN nodeId, score ORDER BY score DESC LIMIT 10"
    )
    print(rows)
    ```

## Configuration Maps

Each algorithm also takes a `(graphRef, config)` pair of maps. `graphRef` picks
the graph -- Native (`nodeLabels`, `edgeTypes`, `weightProperty`,
`includeReverse`), Cypher (`nodeQuery`, `edgeQuery`, `weightColumn`,
`includeReverse`) or Named (`name`) -- and `config` names the algorithm's own
arguments:

```cypher
CALL uni.algo.pageRank({nodeLabels: ['Person'], edgeTypes: ['KNOWS']}, {dampingFactor: 0.9})
YIELD nodeId, score
RETURN nodeId, score
```

Both maps are validated before the algorithm runs. An unknown key, a key that
belongs to another `graphRef` variant, a mistyped value or a negative integer
option fails with `UniError::InvalidArgument` (`UniInvalidArgumentError` in
Python), naming the key and listing the accepted ones; `null` means "not
given". A `graphRef` weight is passed to the algorithm's weight argument
(`capacityProperty` for `fordFulkerson` / `maxFlow`) and is refused on an
algorithm that reads no edge weights. `includeReverse` may only repeat the
reverse adjacency the algorithm reads itself. Algorithms are read-only: to keep
a result, `YIELD` it and `SET` it in the same query, for example
`CALL uni.algo.labelPropagation(...) YIELD nodeId, communityId MATCH (n) WHERE id(n) = nodeId SET n.community = communityId`.

## Named Projections and Transactions

`uni.graph.project(name, graphRef, config)` registers a named projection in a
catalog shared by every session of the database. The catalog is not
transactional: a projection is visible to all sessions once
built and is not removed by a rollback. Inside a transaction it is built from
the transaction's snapshot -- but a transaction that holds uncommitted writes
cannot build one (`UniError::UncommittedWritesInTransaction`), since the
projection would publish those writes. Commit or roll back first, or project
outside the transaction.

## Use Cases

- Identify important nodes in a graph.
- Detect communities and clusters.
- Compute routing or similarity metrics.

## Use from Locy `FEATURES`

Ten of these algorithms are also callable as Locy feature expressions inside `CREATE MODEL`, so a classifier can consume topology directly without a separate feature pipeline:

| Function | Returns |
|---|---|
| `degree_centrality(n)` | Float64 |
| `pagerank_score(n)` | Float64 |
| `closeness_centrality(n)` | Float64 |
| `betweenness_centrality(n)` | Float64 |
| `eigenvector_centrality(n)` | Float64 |
| `harmonic_centrality(n)` | Float64 |
| `katz_centrality(n)` | Float64 |
| `avg_neighbor(n, 'REL', 'prop' [, direction])` | Float64 — mean of `prop` over one-hop `REL` neighbors |
| `max_neighbor(n, 'REL', 'prop' [, direction])` | Float64 |
| `sum_neighbor(n, 'REL', 'prop' [, direction])` | Float64 |

`direction` is `'OUTGOING'` (default), `'INCOMING'` or `'BOTH'`.

```locy
CREATE MODEL risk_scorer AS
  INPUT (n)
  FEATURES degree_centrality(n), pagerank_score(n), avg_neighbor(n, 'KNOWS', 'risk')
  OUTPUT PROB risk
  USING xervo('classify/risk-v1')
```

See [Neural Predicates](../locy/advanced/neural-predicates.md) for the full reference.

## When To Use

Use built-in algorithms when you need graph analytics without exporting data or building your own pipeline.
