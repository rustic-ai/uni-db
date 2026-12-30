# Graph Algorithms

> Looking to **author your own** graph algorithm as a plugin — in Rust, WASM, Rhai or Python?
> See [Plugins → Guest Graph Algorithms](../plugins/graph-algorithms.md).

Uni includes a built-in graph algorithm library exposed through Cypher procedures. Use it to compute centrality, clustering, paths, and connectivity without exporting data.

Built-in algorithms run over a projection of declared labels and edge types: declare them with `db.schema()` or `CREATE LABEL` / `CREATE EDGE TYPE` first. Most procedures take positional arguments, starting with the list of node labels and the list of edge types to project.

<!-- doc-run: cypher -->

## What It Provides

- Centrality: PageRank (plain and personalized), degree, betweenness, closeness, harmonic, eigenvector, Katz.
- Paths: shortest path, single-source shortest paths, reachability, Dijkstra, bidirectional Dijkstra, Bellman-Ford, A*, k-shortest, all simple paths, all-pairs shortest paths, diameter and radius.
- Community detection: Louvain, label propagation, k-core, triangle count, maximal cliques.
- Structure: weakly and strongly connected components, bridges, articulation points, cycles, topological order, bipartite check, coloring.
- Flows, trees and matchings: maximum flow, minimum spanning tree, maximum matching.
- Similarity and walks: node similarity, neighbor overlap, random walks.
- [Named projections](#named-projections), [bounded expansion](#bounded-expansion) and [bitwise functions](#bitwise-functions).

[All Algorithms](#all-algorithms) lists every procedure with its arguments and columns.

## Example

A small bus network. The examples on this page all use it.

=== "Rust"
    ```rust
    use uni_db::Uni;

    let db = Uni::in_memory().build().await?;
    let session = db.session();

    let tx = session.tx().await?;
    tx.execute("CREATE LABEL Stop (name STRING)").await?;
    tx.execute("CREATE EDGE TYPE NEXT (minutes FLOAT) FROM Stop TO Stop").await?;
    tx.execute(
        "CREATE (a:Stop {name: 'A'}), (b:Stop {name: 'B'}),
                (c:Stop {name: 'C'}), (d:Stop {name: 'D'}),
                (a)-[:NEXT {minutes: 4.0}]->(b), (b)-[:NEXT {minutes: 3.0}]->(c),
                (c)-[:NEXT {minutes: 5.0}]->(d), (a)-[:NEXT {minutes: 9.0}]->(c)",
    ).await?;
    tx.commit().await?;

    let rows = session.query(
        "CALL uni.algo.pageRank(['Stop'], ['NEXT']) YIELD nodeId, score
         MATCH (s:Stop) WHERE id(s) = nodeId
         RETURN s.name AS stop, score ORDER BY score DESC LIMIT 10"
    ).await?;

    println!("{:?}", rows);
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.Uni.in_memory()
    session = db.session()

    with session.tx() as tx:
        tx.execute("CREATE LABEL Stop (name STRING)")
        tx.execute("CREATE EDGE TYPE NEXT (minutes FLOAT) FROM Stop TO Stop")
        tx.execute("""
            CREATE (a:Stop {name: 'A'}), (b:Stop {name: 'B'}),
                   (c:Stop {name: 'C'}), (d:Stop {name: 'D'}),
                   (a)-[:NEXT {minutes: 4.0}]->(b), (b)-[:NEXT {minutes: 3.0}]->(c),
                   (c)-[:NEXT {minutes: 5.0}]->(d), (a)-[:NEXT {minutes: 9.0}]->(c)
        """)
        tx.commit()

    rows = session.query("""
        CALL uni.algo.pageRank(['Stop'], ['NEXT']) YIELD nodeId, score
        MATCH (s:Stop) WHERE id(s) = nodeId
        RETURN s.name AS stop, score ORDER BY score DESC LIMIT 10
    """)
    for row in rows:
        print(row["stop"], row["score"])
    ```

Algorithms answer with node ids. The `MATCH ... WHERE id(s) = nodeId` turns an id back into its node.

## Paths and Distances

### Shortest path between two nodes

`uni.algo.shortestPath(source, target, edgeTypes)` follows outgoing edges and returns the path with the fewest hops, with no row if there is none. Its third argument must name at least one edge type; an empty list finds nothing.

```cypher
MATCH (a:Stop {name: 'A'}), (d:Stop {name: 'D'})
CALL uni.algo.shortestPath(a, d, ['NEXT'])
YIELD nodeIds, edgeIds, length
RETURN nodeIds, length
```

The answer is A, C, D with a `length` of 2. To add up a weight instead of hops, use Dijkstra; the way over B takes 12 minutes and the direct one 14:

```cypher
MATCH (a:Stop {name: 'A'}), (d:Stop {name: 'D'})
CALL uni.algo.dijkstra(['Stop'], ['NEXT'], id(a), id(d), 'minutes')
YIELD distance, path
RETURN distance, path
```

Cypher has `shortestPath((a)-[:NEXT*]->(d))` too, see [Shortest Path](../guides/cypher-querying.md#shortest-path).

### Distances from one node

`uni.algo.sssp(source, config)` returns the distance from a node to every node of the projection. It takes the source's id first and names its projection in an optional map (`nodeLabels`, `edgeTypes`, `weightProperty`); without `weightProperty` it counts hops. A node that cannot be reached has the distance infinity (`inf` in Python).

```cypher
MATCH (a:Stop {name: 'A'})
CALL uni.algo.sssp(id(a), {nodeLabels: ['Stop'], edgeTypes: ['NEXT'], weightProperty: 'minutes'})
YIELD nodeId, distance
MATCH (s:Stop) WHERE id(s) = nodeId
RETURN s.name AS stop, distance
ORDER BY distance
```

This gives A 0, B 4, C 7 and D 12.

### Everything a node can reach

`uni.algo.reachability(source, config)` returns only the nodes that can be reached, the source included, with their distance in hops. The map takes `nodeLabels`, `edgeTypes` and `reverse`; `reverse: true` follows edges backwards and so finds what leads to the node:

```cypher
MATCH (c:Stop {name: 'C'})
CALL uni.algo.reachability(id(c), {nodeLabels: ['Stop'], edgeTypes: ['NEXT'], reverse: true})
YIELD nodeId, distance
MATCH (s:Stop) WHERE id(s) = nodeId
RETURN s.name AS stop, distance
ORDER BY distance, stop
```

### Bounded expansion

`uni.path.expand(source, config)` walks breadth-first between two levels and returns each node once, at the level where it is first met. Its options are `nodeLabels`, `edgeTypes`, `direction` (`'out'`, `'in'` or `'both'`), `minLevel` and `maxLevel`.

```cypher
MATCH (a:Stop {name: 'A'})
CALL uni.path.expand(id(a), {nodeLabels: ['Stop'], edgeTypes: ['NEXT'], direction: 'out', minLevel: 1, maxLevel: 1})
YIELD nodeId, level
RETURN nodeId, level
```

### Diameter, radius and center

`uni.algo.diameter` returns the largest distance between two nodes with a path between them, and the nodes of a shortest path of that length. The third argument, optional, is a weight property.

```cypher
CALL uni.algo.diameter(['Stop'], ['NEXT'], 'minutes')
YIELD diameter, path
RETURN diameter, path
```

Here it is 12 minutes, from A over B and C to D. If several pairs are equally far apart, the path starts at the lowest node id and then ends at the lowest one. A graph without edges has the diameter 0 and a path of one node.

`uni.algo.metrics` returns `diameter` and `radius` with the ids of the nodes in the `center` (whose farthest reachable node is nearest) and on the `periphery` (whose farthest is the diameter away). Distances follow the direction of the edges and leave out what cannot be reached, so a node without outgoing edges has an eccentricity of 0 and is always in the center.

```cypher
CALL uni.algo.metrics(['Stop'], ['NEXT'])
YIELD diameter, radius, center, periphery
RETURN diameter, radius, center, periphery
```

## Configuration Maps

An algorithm that starts with the lists of labels and edge types also takes a `(graphRef, config)` pair of maps. `graphRef` picks
the graph -- Native (`nodeLabels`, `edgeTypes`, `weightProperty`,
`includeReverse`), Cypher (`nodeQuery`, `edgeQuery`, `weightColumn`,
`includeReverse`) or Named (`name`) -- and `config` names the algorithm's own
arguments:

```cypher
CALL uni.algo.pageRank({nodeLabels: ['Stop'], edgeTypes: ['NEXT']}, {dampingFactor: 0.9})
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

## What the Scores Mean

- A projection keeps parallel relationships and self-loops. Flows, PageRank,
  degrees and walks count each of them. `nodeSimilarity`, `triangleCount`, `kCore` and
  `maximalCliques` are defined on simple graphs: they take each neighbor once and
  leave out self-loops. Two relationships between the same two nodes are two ways,
  so neither is one of the `bridges`.
- `closeness` is one over the mean distance to the nodes that can be reached, so
  it is at most 1. In a graph of several parts, `wassermanFaust: true` scales it by
  the share of the graph that is reached.
- `uni.algo.pagerank` is a deprecated second spelling of `uni.algo.pageRank`,
  removed in 8.0.0. It takes its options as one map, names its column `rank` and
  runs exactly `maxIterations` updates; `pageRank` with a `tolerance` of 0 gives
  the same scores.
- `louvain` and `labelPropagation` read the graph as undirected. `louvain` moves nodes
  between communities, then merges whole communities, and repeats both until the
  modularity no longer grows. The same graph gives the same communities.
- A relationship without the weight property counts as 1.0.
- A score that is not a finite number is returned as `null`. The distance of `sssp` to a
  node out of reach is infinity.
- An option outside its range is refused, as an unknown one is: `dampingFactor`
  outside 0 to 1, a `samplingSize` of 0, a `returnFactor` or `inOutFactor` that is not
  positive.

## When an Answer Is Cut

Some searches are bounded by default, since a dense graph has more paths and circuits
than anybody can wait for. A statement whose answer was cut has a warning that names
the option to raise (`result.warnings`); an answer without one is whole.

| Algorithm | Option | Default |
|---|---|---|
| `allSimplePaths` | `limit` (after `nodeLabels`) | 1000 paths |
| `elementaryCircuits` | `limit` | 1000 circuits |
| `elementaryCircuits` | `maxLength` | 10 nodes |
| `pageRank`, `eigenvectorCentrality`, `katzCentrality`, `labelPropagation`, `louvain` | `maxIterations` | by algorithm |

A measure warns when its last round still changed more than its `tolerance`: the scores
are close to the final ones, and more rounds bring them closer. `elementaryCircuits` also
takes `minLength` (default 1); a relationship from a node to itself is a circuit of one
node.

```cypher
CALL uni.algo.elementaryCircuits(
  {nodeLabels: ['Stop'], edgeTypes: ['NEXT']},
  {minLength: 3, maxLength: 6, limit: 5000}
)
YIELD cycle
RETURN cycle
```

## Named Projections

An algorithm builds its projection from storage on every call. To run several over the same part of the graph, build it once under a name with `uni.graph.project(name, graphRef[, config])` and pass `{name: ...}` as the `graphRef`:

```cypher
CALL uni.graph.project('network', {nodeLabels: ['Stop'], edgeTypes: ['NEXT'], weightProperty: 'minutes'})
YIELD name, node_count, edge_count, bytes
RETURN name, node_count, edge_count

CALL uni.algo.pageRank({name: 'network'}, {})
YIELD nodeId, score
RETURN nodeId, score

CALL uni.algo.diameter({name: 'network'}, {})
YIELD diameter
RETURN diameter
```

| Procedure | Returns |
|---|---|
| `uni.graph.project(name, graphRef[, config])` | `name`, `node_count`, `edge_count`, `bytes`. A name in use is refused: drop it first. |
| `uni.graph.list()` | `name`, `node_count`, `edge_count`, `bytes`, `created_at_ms`, `source_kind` of each projection |
| `uni.graph.exists(name)` | `exists` |
| `uni.graph.drop(name)` | `dropped`, `false` if there was none |

```cypher
CALL uni.graph.exists('network') YIELD exists RETURN exists

CALL uni.graph.drop('network') YIELD dropped RETURN dropped
```

A named projection is a copy in memory. It does not follow later writes, so drop and build it again after them, and it is gone when the database is closed. Drop what you no longer need: `bytes` stay in use until then.

The catalog of projections is shared by every session of the database and is not
transactional: a projection is visible to all sessions once
built and is not removed by a rollback. Inside a transaction it is built from
the transaction's snapshot -- but a transaction that holds uncommitted writes
cannot build one (`UniError::UncommittedWritesInTransaction`), since the
projection would publish those writes. Commit or roll back first, or project
outside the transaction.

## All Algorithms

Each takes the lists of node labels and edge types first, then the arguments below in this order (those in brackets are optional). In the [two-map form](#configuration-maps) the same names are the keys of `config`.

| Procedure `uni.algo.` | Arguments after labels and types | Columns |
|---|---|---|
| **Centrality** | | |
| `pageRank` | `[dampingFactor = 0.85, maxIterations = 20, tolerance = 1e-6]` | `nodeId`, `score` |
| `degreeCentrality` | `[direction = 'OUTGOING']` (or `'INCOMING'`, `'BOTH'`) | `nodeId`, `score` |
| `betweenness` | `[normalize = true, samplingSize]` | `nodeId`, `score` |
| `closeness` | `[wassermanFaust = false]` | `nodeId`, `score` |
| `harmonicCentrality` | `[weightProperty]` | `nodeId`, `centrality` |
| `eigenvectorCentrality` | `[maxIterations = 100, tolerance = 1e-6, weightProperty]` | `nodeId`, `score` |
| `katzCentrality` | `[alpha = 0.1, beta = 1.0, maxIterations = 100, tolerance = 1e-6, weightProperty]` | `nodeId`, `score` |
| **Communities** | | |
| `louvain` | `[resolution = 1.0, maxIterations = 10, minModularityGain = 1e-4]` | `nodeId`, `communityId` |
| `labelPropagation` | `[maxIterations = 10, seed]` | `nodeId`, `communityId` |
| `kCore` | `[k]` | `nodeId`, `coreNumber` |
| `triangleCount` | | `nodeId`, `triangleCount` |
| `maximalCliques` | `[minSize = 2]` | `clique` |
| **Structure** | | |
| `wcc` | `[minComponentSize = 1]` | `nodeId`, `componentId` |
| `scc` | | `nodeId`, `componentId` |
| `bridges` | | `source`, `target` |
| `articulationPoints` | | `node` |
| `hasCycle` | | `hasCycle`, `cycleNodes` |
| `elementaryCircuits` | `[limit = 1000, minLength = 1, maxLength = 10]` | `cycle` |
| `topoSort` | | `nodeId`, `order` |
| `isBipartite` | | `isBipartite`, `partition` |
| `graphColoring` | | `nodeId`, `color` |
| `diameter` | `[weightProperty]` | `diameter`, `path` |
| `metrics` | `[weightProperty]` | `diameter`, `radius`, `center`, `periphery` |
| **Weighted paths** | | |
| `dijkstra` | `startNode [, endNode, weightProperty, maxDistance]` | `nodeId`, `distance`, `path` |
| `bidirectionalDijkstra` | `startNode, endNode [, weightProperty]` | `distance` |
| `bellmanFord` | `sourceNode [, weightProperty]` | `nodeId`, `distance` |
| `kShortestPaths` | `startNode, endNode, k [, weightProperty]` | `path`, `cost`, `rank` |
| `allPairsShortestPath` | `[weightProperty]` | `sourceNodeId`, `targetNodeId`, `distance` |
| **Flows, trees, matchings** | | |
| `maxFlow` | `sourceNode, sinkNode, capacityProperty` | `maxFlow`, `flowEdges` |
| `fordFulkerson` | `sourceNode, sinkNode, capacityProperty` | `maxFlow` |
| `mst` | `weightProperty` | `source`, `target`, `weight` |
| `maxMatching` | (a bipartite graph only) | `node1`, `node2`, `matchId` |
| **Similarity and walks** | | |
| `nodeSimilarity` | `[metric = 'JACCARD', similarityCutoff = 0.1, topK = 10]` | `node1`, `node2`, `similarity` |
| `randomWalk` | `[walkLength = 5, walksPerNode = 1, startNodes, returnFactor = 1.0, inOutFactor = 1.0, seed, weightProperty]` | `path` |

The others start with a node or an option of their own, and have no two-map form:

| Procedure `uni.algo.` | Arguments | Columns |
|---|---|---|
| `shortestPath` | `source, target, edgeTypes` | `nodeIds`, `edgeIds`, `length` |
| `allSimplePaths` | `startNode, endNode, edgeTypes, maxLength [, nodeLabels, limit = 1000]` | `path` |
| `astar` | `startNode, endNode, edgeType, heuristicProperty` (counts hops) | `path`, `cost` |
| `sssp` | `source [, {nodeLabels, edgeTypes, weightProperty}]` | `nodeId`, `distance` |
| `reachability` | `source [, {nodeLabels, edgeTypes, reverse}]` | `nodeId`, `distance` |
| `gcpagerank` (personalized PageRank) | `source [, alpha = 0.85, {nodeLabels, edgeTypes}]` | `nodeId`, `score` |
| `gcwalks` | `sources [, walkLength, walksPerNode, p, q, seed, {nodeLabels, edgeTypes}]`; an empty list of sources walks from every node | `walk_id`, `step`, `nodeId` |
| `gcoverlap` | `[metric = 'count', pairMode = 'adjacent', k, {nodeLabels, edgeTypes}]`; `metric` is `count`, `jaccard`, `overlap`, `cosine` or `adamic_adar`, and `pairMode` `'topk'` keeps the `k` best pairs | `srcId`, `dstId`, `value` |

The [Cypher guide](../guides/cypher-querying.md#graph-algorithms) has an example call for each group, and says which algorithms take negative weights.

## Bitwise Functions

`uni.bitwise.and`, `or`, `xor`, `not`, `shiftLeft` and `shiftRight` work on 64-bit integers, for example on flags kept in one property. They are functions, so they stand in any expression:

```cypher
RETURN uni.bitwise.and(6, 3) AS both,            // 2
       uni.bitwise.or(6, 3) AS either,           // 7
       uni.bitwise.xor(6, 3) AS one,             // 5
       uni.bitwise.not(6) AS inverted,           // -7
       uni.bitwise.shiftLeft(1, 4) AS sixteen,   // 16
       uni.bitwise.shiftRight(-16, 2) AS shifted // -4, the sign is kept
```

A null argument gives null, a float is refused, and a shift must be between 0 and 63.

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

Each `FEATURES` expression has an `INPUT` of its own, and a rule passes one argument per input:

```locy
CREATE MODEL risk_scorer AS
  INPUT (deg), (pr), (near)
  FEATURES degree_centrality(n), pagerank_score(n), avg_neighbor(n, 'KNOWS', 'risk')
  OUTPUT PROB risk
  USING xervo('classify/risk-v1')

CREATE RULE risky AS
  MATCH (n:Person)
  YIELD KEY n, risk_scorer(degree_centrality(n), pagerank_score(n), avg_neighbor(n, 'KNOWS', 'risk')) AS risk
```

The classifier registered as `risk_scorer` gets one dict per person with the keys `deg`, `pr` and `near`. `near` is `None` for a person whose neighbors have no `risk`.

The algorithms run with their default options. One that had not settled by then is
named in `result.notices`.

See [Neural Predicates](../locy/advanced/neural-predicates.md) for the full reference.

## When To Use

Use built-in algorithms when you need graph analytics without exporting data or building your own pipeline.
