# Procedures

Every procedure a new database provides. Call one with `CALL`, and name the columns you
want with `YIELD`:

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db

db = uni_db.Uni.in_memory()
(
    db.schema()
    .label("Person").property("name", "string").property_nullable("age", "int64").done()
    .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("weight", "float64").done()
    .apply()
)
with db.session().tx() as tx:
    tx.execute(
        "CREATE (a:Person {name: 'Ada', age: 36}), (b:Person {name: 'Bo', age: 41}), "
        "(c:Person {name: 'Cy', age: 29}), "
        "(a)-[:KNOWS {weight: 1.0}]->(b), (b)-[:KNOWS {weight: 2.0}]->(c)"
    )
    tx.commit()
-->

```cypher
CALL uni.algo.pageRank(['Person'], ['KNOWS']) YIELD nodeId, score
MATCH (p:Person) WHERE id(p) = nodeId
RETURN p.name AS name, score
ORDER BY score DESC
```

How to read this page:

- **Arguments are positional.** `name = value` marks an argument that may be left out,
  and its default. To give a later argument, give those before it too (`null` where
  `null` is the default). A wrong number or type of arguments is refused with the
  procedure's signature in the message.
- **Options are maps.** Every key is read or refused: an unknown key, a key of another
  mode, or a value out of range is a `UniError::InvalidArgument`
  (`UniInvalidArgumentError` in Python) that names the key and lists the accepted ones.
- **Mode** says what a caller needs. *Read* runs in `query`. *Write* needs a
  transaction, or `Session::run` / `execute`. *Schema* and *DBMS* also need the matching
  capability when a principal with limited capabilities calls
  ([Trust and Capabilities](../plugins/trust-and-capabilities.md)).
- A `CALL` that is one part of a longer query needs `YIELD`, unless the procedure returns
  nothing. Alone, without `YIELD`, it returns all columns, except `node`, which is
  returned only when it is named. A column the procedure does not have is an error that
  names the columns it has.
- Plugins add procedures of their own; `uni.plugin.listDeclared()` lists the ones
  declared in the database.

| Family | Procedures |
|---|---|
| [Administration](#administration) | `uni.admin.*` |
| [Schema](#schema) | `uni.schema.*` |
| [Search](#search) | `uni.vector.query`, `uni.fts.query`, `uni.sparse.query`, `uni.search` |
| [Graph algorithms](#graph-algorithms) | `uni.algo.*`, `uni.path.expand` |
| [Graph projections](#graph-projections) | `uni.graph.*` |
| [Text extraction](#text-extraction) | `uni.nlp.*` |
| [Virtual entities and identifiers](#virtual-entities-and-identifiers) | `uni.create.*` |
| [Background work](#background-work) | `uni.periodic.*` |
| [Declared plugins](#declared-plugins) | `uni.plugin.*` |
| [Utilities](#utilities) | `uni.bitwise.*`, `uni.convert.*`, `uni.math.*`, `uni.number.*`, `uni.text.*`, `uni.system.echo` |

## Administration

| Procedure | Mode | Yields |
|---|---|---|
| `uni.admin.compact()` | DBMS | `tables_optimized`, `fragments_removed`, `fragments_added`, `files_removed`, `files_added`, `bytes_reclaimed`, `semantic_passes`, `crdt_merges`, `duration_ms` |
| `uni.admin.compactionStatus()` | Read | `l1_runs`, `l1_rows`, `l1_estimated_bytes`, `status_refreshes`, `in_progress`, `pending`, `total_compactions`, `total_bytes_reclaimed` |
| `uni.admin.verifyEdgeEndpoints(edgeType = every type)` | DBMS | `edge_type`, `edges_checked`, `source_violations`, `target_violations`, `conformance` |
| `uni.admin.snapshot.create(name = null)` | DBMS | `snapshot_id` |
| `uni.admin.snapshot.list()` | Read | `snapshot_id`, `name`, `created_at` (RFC 3339 text), `version_hwm` |
| `uni.admin.snapshot.restore(snapshotId)` | DBMS | `status` (`'Restored'`) |
| `uni.admin.snapshot.delete(snapshotId)` | DBMS | `status` (`'Deleted'`) |

- `verifyEdgeEndpoints` compares stored relationships with the source and target labels
  their type declares. `conformance` is `enforced` (every write was checked), `verified`
  (this scan found no violation) or `unverified`. It runs on the primary's writer only:
  not on a fork, not in a transaction.
- `restore` and `delete` do not run in a transaction. `restore` is refused while forks
  exist or a bulk load runs. See
  [Snapshots and Time Travel](../features/snapshots-time-travel.md).

```cypher
CALL uni.admin.compactionStatus() YIELD l1_runs, in_progress
RETURN l1_runs, in_progress
```

## Schema

### Reading the Schema

| Procedure | Yields |
|---|---|
| `uni.schema.labels()` | `label`, `propertyCount`, `nodeCount`, `indexCount` |
| `uni.schema.edgeTypes()`, `uni.schema.relationshipTypes()` | `type`, `relationshipType` (the same value), `sourceLabels`, `targetLabels`, `propertyCount` |
| `uni.schema.indexes()` | `name`, `type` (`VECTOR`, `FULLTEXT`, `SCALAR`, `JSON_FTS`, `INVERTED`, `SPARSE`), `label`, `properties`, `state` |
| `uni.schema.constraints()` | `name`, `type` (`UNIQUE`, `EXISTS`, `CHECK`, `NODE KEY`), `label`, `relationshipType`, `properties`, `expression`, `target`, `enabled` |
| `uni.schema.labelInfo(label)` | One row per property: `property`, `dataType`, `nullable`, `indexed`, `unique` |

```cypher
CALL uni.schema.labelInfo('Person') YIELD property, dataType, nullable
RETURN property, dataType, nullable
```

### Changing the Schema

Mode *Schema*. Each yields `success`. The [DDL statements](../guides/cypher-querying.md)
do the same.

| Procedure | Refused when |
|---|---|
| `uni.schema.createLabel(name, config)` | The label is declared already |
| `uni.schema.createEdgeType(name, sourceLabels, targetLabels, config)` | The type is declared already |
| `uni.schema.createIndex(label, property, config)` | The name belongs to another index, or the property cannot have this kind of index |
| `uni.schema.createConstraint(target, type, properties)` | Stored rows break it; the target is declared both as a label and as an edge type; on a fork |
| `uni.schema.dropLabel(name)` | The label is not declared, or nodes carry it |
| `uni.schema.dropEdgeType(name)` | The type is not declared, or relationships have it |
| `uni.schema.dropIndex(name)` | No index has the name; on a fork |
| `uni.schema.dropConstraint(name)` | No constraint has the name; on a fork |

```cypher
CALL uni.schema.createLabel('Paper', {
  description: 'A published paper',
  properties: {
    title: {type: 'STRING', nullable: false},
    embedding: {type: 'VECTOR(3)', nullable: true}
  },
  constraints: [{type: 'UNIQUE', properties: ['title']}]
})
```

**`config` of `createLabel` and `createEdgeType`**

| Key | Value |
|---|---|
| `properties` | Map of name to `{type, nullable = true, description}`. `type` is required |
| `constraints` | List of `{type, properties, name}` |
| `indexes` | List of `{property, …}` with the keys of `createIndex` below. `createLabel` only: `createEdgeType` refuses it, as only the properties of nodes can be indexed |
| `description` | Text |

A type is one of `STRING`, `INT64` (`INT`, `INTEGER`), `INT32`, `FLOAT64` (`FLOAT`,
`DOUBLE`), `FLOAT32`, `BOOL` (`BOOLEAN`), `DATETIME`, `DATE`, `BTIC`, `VECTOR(n)`,
`LIST<T>` or `MAP<STRING, V>`. For other types use the DDL statements.

**`type` of `createConstraint`** is `UNIQUE`, `NODE KEY` or `EXISTS` (exactly one
property). A `CHECK` constraint is made with `CREATE CONSTRAINT` only.

**`config` of `createIndex`**

| Key | Value |
|---|---|
| `type` | Required: `VECTOR`, `SCALAR` (`BTREE`), `HASH`, `BITMAP`, `LABEL_LIST`, `INVERTED` or `SPARSE` |
| `name` | Default `{label}_{property}_{type}`, the type in lower case |

`VECTOR` also takes `algorithm`, `metric` (`'cosine'` by default, `'l2'`, `'dot'`,
`'l1'`), `embedding`, and the keys of its algorithm:

| `algorithm` | Keys (default) |
|---|---|
| `flat` | none |
| `ivf_flat`, `ivf_sq` | `partitions` (256) |
| `ivf_pq`, the default | `partitions` (256), `sub_vectors` (from the dimensions), `num_bits` (8) |
| `ivf_rq` | `partitions` (256), `num_bits` |
| `hnsw`, `hnsw_flat`, `hnsw_sq` | `m` (16), `ef_construction` (200), `partitions` |
| `hnsw_pq` | those of `hnsw`, and `sub_vectors` |
| `muvera` (multi-vector properties) | `k_sim` (4), `reps` (20), `d_proj` (16), `seed`, `inner` (`'ivf_pq'`: the algorithm of its first stage) and the keys of that algorithm |

`INVERTED` takes `normalize` (`true`) and `max_terms_per_doc` (10000). `SPARSE` takes
`quantize` (`true`), `idf` (`false`) and `embedding`.

`embedding` is a map that makes writes and text queries embed by themselves: `alias` (a
model of the catalog, required), `source` (a property) or `source_properties` (a list),
`batch_size` (32), `document_prefix` and `query_prefix`.

```cypher
CALL uni.schema.createIndex('Paper', 'embedding', {type: 'VECTOR', algorithm: 'flat', metric: 'cosine'})
```

A full-text index is made with `CREATE FULLTEXT INDEX`.

## Search

All are *Read*. `node` is the matched node; `vid` is its id, as `id(node)` gives it.
Scores are higher for better matches, `distance` is lower.

| Procedure | Yields |
|---|---|
| `uni.vector.query(label, property, query, k, filter = null, threshold = null, options = null)` | `node`, `vid`, `distance`, `score`, `rerank_score` |
| `uni.fts.query(label, property, search_term, k, filter = null, threshold = null, options = null)` | `node`, `vid`, `score`, `rerank_score` |
| `uni.sparse.query(label, property, query, k, filter = null, threshold = null, options = null)` | `node`, `vid`, `score`, `rerank_score` |
| `uni.search(label, properties, query_text, query_vector, k, filter = null, options = null)` | `node`, `vid`, `score`, `rerank_score`, `vector_score`, `fts_score`, `sparse_score`, `distance` |

- `filter` is the text of a condition on the searched node's properties.
- `threshold` drops matches: a larger `distance` in `uni.vector.query`, a lower `score`
  in the other two.
- `query` of `uni.vector.query` is a vector, a text (embedded with the model of the
  index), or a list of token vectors for a multi-vector property.
- `query` of `uni.sparse.query` is `{indices: [...], values: [...]}`, a sparse vector or
  a text (embedded with the model of the index).
- `properties` of `uni.search` is a property name or `{vector, fts, sparse}`.

```cypher
CREATE (:Paper {title: 'Graphs', embedding: [1.0, 0.0, 0.0]})
```

```cypher
CALL uni.vector.query('Paper', 'embedding', [0.9, 0.1, 0.0], 5) YIELD node, distance
RETURN node.title AS title, distance
```

**Options**

| Option | Procedures | Meaning |
|---|---|---|
| `nprobes`, `refine_factor`, `ef_search` (or `ef`) | `uni.vector.query`; `uni.search` with a vector arm | Tuning of the vector index, integers from 1 |
| `over_fetch` | `uni.vector.query` on a multi-vector property (4.0), `uni.sparse.query` (4.0), `uni.search` (2.0) | How many more candidates than `k` are read, from 1.0 |
| `fts_k` | `uni.fts.query` | Score at which the text score is one half, above 0 (1.0) |
| `method` | `uni.search` | `'rrf'` (default), `'weighted'`, `'relative_score'` (`'rsf'`) or `'dbsf'` |
| `rrf_k` | `uni.search`, method `rrf` | Rank constant (60) |
| `alpha` | `uni.search`, method `weighted` with two arms | Share of the vector arm, 0 to 1 (0.5) |
| `weights` | `uni.search`, all methods but `rrf` | One weight per arm (equal weights) |
| `sparse_query` | `uni.search` with a sparse arm | Required there |
| `reranker` | all | `'maxsim'`, or the alias of a reranking model |
| `reranker_property` | with `reranker` | Property to score. Required for `'maxsim'`, where it must be a multi-vector property, and for `uni.vector.query` and `uni.sparse.query`; otherwise the full-text property |
| `reranker_k` | with `reranker` | Candidates to rerank, from `k` to 1000 or `k` if larger (3 × `k`) |
| `reranker_query` | with a reranking model | Text to score against, if not the query's |
| `maxsim_query` | with `reranker: 'maxsim'` | Required: the query's token vectors |
| `maxsim_metric` | with `reranker: 'maxsim'` | `'cosine'` (default), `'dot'` or `'l2'` |

[Vector Search](../guides/vector-search.md) and
[Hybrid Search](../features/hybrid-search.md) explain them.

## Graph Algorithms

All are *Read*. There are two ways to say which part of the graph is read:

```cypher
CALL uni.algo.wcc(['Person'], ['KNOWS'], 2) YIELD nodeId, componentId
RETURN nodeId, componentId
```

```cypher
CALL uni.algo.wcc({nodeLabels: ['Person'], edgeTypes: ['KNOWS']}, {minComponentSize: 2})
YIELD nodeId, componentId
RETURN nodeId, componentId
```

The first form takes the labels, the relationship types and then the arguments of the
table in their order. The second takes a [graph reference](#graph-references) and a map
with the arguments by name. Empty lists mean all labels and types. Labels and types must
be declared.

In the table a node is given by its id (`id(n)`). `weightProperty` names a numeric
relationship property; without it every relationship weighs 1.

### Paths

| Procedure | Arguments after the graph | Yields |
|---|---|---|
| `uni.algo.dijkstra` | `startNode`, `endNode = null`, `weightProperty = null`, `maxDistance = null` | `nodeId`, `distance`, `path` |
| `uni.algo.bidirectionalDijkstra` | `startNode`, `endNode`, `weightProperty = null` | `distance` |
| `uni.algo.bellmanFord` | `sourceNode`, `weightProperty = null` | `nodeId`, `distance` |
| `uni.algo.allPairsShortestPath` | `weightProperty = null` | `sourceNodeId`, `targetNodeId`, `distance` |
| `uni.algo.kShortestPaths` | `startNode`, `endNode`, `k`, `weightProperty = null` | `path`, `cost`, `rank` |
| `uni.algo.randomWalk` | `walkLength = 5`, `walksPerNode = 1`, `startNodes = null` (all), `returnFactor = 1.0`, `inOutFactor = 1.0`, `seed = null`, `weightProperty = null` | `path` |

These have only the positional form given here:

| Procedure | Yields |
|---|---|
| `uni.algo.shortestPath(sourceNode, targetNode, relationshipTypes)` | `nodeIds`, `edgeIds`, `length` |
| `uni.algo.astar(startNode, endNode, edgeType, heuristicProperty)` | `path`, `cost` |
| `uni.algo.allSimplePaths(startNode, endNode, relationshipTypes, maxLength, nodeLabels = null, limit = 1000)` | `path` |

### Centrality

| Procedure | Arguments after the graph | Yields |
|---|---|---|
| `uni.algo.pageRank` | `dampingFactor = 0.85`, `maxIterations = 20`, `tolerance = 1e-6` | `nodeId`, `score` |
| `uni.algo.betweenness` | `normalize = true`, `samplingSize = null` | `nodeId`, `score` |
| `uni.algo.closeness` | `wassermanFaust = false` | `nodeId`, `score` |
| `uni.algo.harmonicCentrality` | `weightProperty = null` | `nodeId`, `centrality` |
| `uni.algo.degreeCentrality` | `direction = 'OUTGOING'` | `nodeId`, `score` |
| `uni.algo.eigenvectorCentrality` | `maxIterations = 100`, `tolerance = 1e-6`, `weightProperty = null` | `nodeId`, `score` |
| `uni.algo.katzCentrality` | `alpha = 0.1`, `beta = 1.0`, `maxIterations = 100`, `tolerance = 1e-6`, `weightProperty = null` | `nodeId`, `score` |

### Communities and Components

| Procedure | Arguments after the graph | Yields |
|---|---|---|
| `uni.algo.louvain` | `resolution = 1.0`, `maxIterations = 10`, `minModularityGain = 1e-4` | `nodeId`, `communityId` |
| `uni.algo.labelPropagation` | `maxIterations = 10`, `seed = null` | `nodeId`, `communityId` |
| `uni.algo.wcc` | `minComponentSize = 1` | `nodeId`, `componentId` |
| `uni.algo.scc` | none | `nodeId`, `componentId` |
| `uni.algo.kCore` | `k = null` (the core number of every node) | `nodeId`, `coreNumber` |
| `uni.algo.triangleCount` | none | `nodeId`, `triangleCount` |
| `uni.algo.maximalCliques` | `minSize = 2` | `clique` |
| `uni.algo.nodeSimilarity` | `metric = 'JACCARD'`, `similarityCutoff = 0.1`, `topK = 10` | `node1`, `node2`, `similarity` |

### Structure

| Procedure | Arguments after the graph | Yields |
|---|---|---|
| `uni.algo.diameter` | `weightProperty = null` | `diameter`, `path` (a longest shortest path) |
| `uni.algo.metrics` | `weightProperty = null` | `diameter`, `radius`, `center`, `periphery` |
| `uni.algo.articulationPoints` | none | `node` |
| `uni.algo.bridges` | none | `source`, `target` |
| `uni.algo.hasCycle` | none | `hasCycle`, `cycleNodes` |
| `uni.algo.elementaryCircuits` | `limit = 1000`, `minLength = 1`, `maxLength = 10` | `cycle` |
| `uni.algo.isBipartite` | none | `isBipartite`, `partition` (map of node id to 0 or 1) |
| `uni.algo.topoSort` | none | `nodeId`, `order` |
| `uni.algo.graphColoring` | none | `nodeId`, `color` |
| `uni.algo.mst` | `weightProperty` (required) | `source`, `target`, `weight` |
| `uni.algo.maxMatching` | none | `node1`, `node2`, `matchId` |
| `uni.algo.maxFlow` | `sourceNode`, `sinkNode`, `capacityProperty` | `maxFlow`, `flowEdges` |
| `uni.algo.fordFulkerson` | `sourceNode`, `sinkNode`, `capacityProperty` | `maxFlow` |

A bounded or iterative algorithm whose answer was cut adds a warning to the result that
names the argument to raise.
[Graph Algorithms](../features/graph-algorithms.md#when-an-answer-is-cut) lists them.

### From a Start Node

These read the whole graph unless their last argument, a map, narrows it.

| Procedure | Keys of `config` | Yields |
|---|---|---|
| `uni.path.expand(sourceVid, config)` | `nodeLabels`, `edgeTypes`, `direction` (`'out'` by default, `'in'`, `'both'`), `minLevel` (0), `maxLevel` (no bound) | `nodeId`, `level` |
| `uni.algo.reachability(sourceVid, config)` | `nodeLabels`, `edgeTypes`, `reverse` (`false`) | `nodeId`, `distance` (in relationships) |
| `uni.algo.sssp(sourceVid, config)` | `nodeLabels`, `edgeTypes`, `weightProperty` | `nodeId`, `distance` (infinite if not reached) |
| `uni.algo.gcpagerank(sourceVid, alpha = 0.85, config)` | those of a graph reference | `nodeId`, `score` |
| `uni.algo.gcwalks(sourceVids, walkLength = 10, walksPerNode = 1, p = 1.0, q = 1.0, seed = 0, config)` | those of a graph reference | `walk_id`, `step`, `nodeId` |
| `uni.algo.gcoverlap(metric = 'count', pairMode = 'adjacent', k = 0, config)` | those of a graph reference | `srcId`, `dstId`, `value` |
| `uni.algo.pagerank(config)` | `nodeLabels`, `edgeTypes`, `damping` (0.85), `maxIterations` (20) | `nodeId`, `rank` |

- `gcwalks` starts at every node if `sourceVids` is empty.
- `gcoverlap` compares the neighborhoods of two nodes: `metric` is `'count'`,
  `'jaccard'`, `'overlap'`, `'cosine'` or `'adamic_adar'`; `pairMode` is `'adjacent'` or
  `'topk'`, which needs `k` of at least 1.
- `uni.algo.pagerank` is a deprecated spelling of `uni.algo.pageRank` and is removed in
  8.0.0.

```cypher
MATCH (a:Person {name: 'Ada'})
CALL uni.path.expand(id(a), {edgeTypes: ['KNOWS'], minLevel: 1, maxLevel: 2}) YIELD nodeId, level
MATCH (p) WHERE id(p) = nodeId
RETURN p.name AS name, level
```

## Graph Projections

A projection is a copy of a part of the graph in memory that several algorithm calls
share. It is not updated by later writes, and is gone when the database is closed.

| Procedure | Yields |
|---|---|
| `uni.graph.project(name, graphRef, config = {})` | `name`, `node_count`, `edge_count`, `bytes` |
| `uni.graph.list()` | `name`, `node_count`, `edge_count`, `bytes`, `created_at_ms`, `source_kind` |
| `uni.graph.exists(name)` | `exists` |
| `uni.graph.drop(name)` | `dropped` |

`config` takes no key today. `project` is refused in a transaction that holds
uncommitted writes.

### Graph References

| Kind | Keys |
|---|---|
| By label and type | `nodeLabels`, `edgeTypes`, `weightProperty`, `includeReverse` |
| By query | `nodeQuery` and `edgeQuery` (both required), `weightColumn`, `includeReverse` |
| By name | `name` of a projection |

```cypher
CALL uni.graph.project('friends', {nodeLabels: ['Person'], edgeTypes: ['KNOWS']}) YIELD node_count
RETURN node_count
```

```cypher
CALL uni.algo.pageRank({name: 'friends'}, {maxIterations: 50}) YIELD nodeId, score
RETURN nodeId, score
```

## Text Extraction

*Read*. They need a kniv v7 model in the model catalog, `nlp/default` unless the option
`alias` names another. `input` is a text, a list of texts, or a list of
`{speaker, text}` turns; `null` gives no rows. `options` may be left out.

| Procedure | Options | Yields |
|---|---|---|
| `uni.nlp.extract(input, options)` | `alias`, `relations`, `entity_types`, `schema`, `top_per_pair`, `rel_offsets` | `doc`, `window`, `head`, `relation`, `tail`; `head_text`, `head_type`, `head_speaker`, `head_start`, `head_end`, `head_turn` and the same for `tail_`; `polarity`, `modality`, `holder`, `time`, `margin`, `confidence`, `model_alias`, `model_id` |
| `uni.nlp.entities(input, options)` | `alias`, `entity_types`, `schema` | `doc`, `window`, `entity`, `text`, `entity_type`, `speaker`, `mentions`, `mention_starts`, `mention_ends`, `mention_turns`, `model_alias`, `model_id` |
| `uni.nlp.words(input, options)` | `alias` | `doc`, `window`, `sentence`, `word`, `text`, `start`, `end`, `turn`, `speaker`, `pos`, `morph`, `lemma`, `head`, `deprel`, `model_alias`, `model_id` |
| `uni.nlp.sentences(input, options)` | `alias` | `doc`, `window`, `sentence`, `text`, `start`, `end`, `turn`, `speaker`, `sentiment`, `acts`, `act_scores`, `whole`, `model_alias`, `model_id` |

[NLP Extraction](../features/nlp-extraction.md) explains the options and columns.

## Virtual Entities and Identifiers

*Read*. A virtual node or relationship exists only in the result: it is not stored, and
writing to it is refused (`UniError::EphemeralWriteAttempt`).

| Procedure | Yields |
|---|---|
| `uni.create.vNode(labels = [], props = {})` | `node`, `vid` |
| `uni.create.vEdge(src, type, props = {}, dst)` | `edge` |
| `uni.create.uuid()` | `result`: one UUID as text |
| `uni.create.uuids(count)` | `result`: one row per UUID |

`src` and `dst` are node ids. `props` stands before `dst`, so give all four.

```cypher
CALL uni.create.vNode(['Summary'], {people: 3}) YIELD node
RETURN node
```

## Background Work

| Procedure | Mode | Yields |
|---|---|---|
| `uni.periodic.schedule(qname, kind, schedule_arg)` | Write | `registered` |
| `uni.periodic.cancel(qname)` | Write | `cancelled` |
| `uni.periodic.list()` | Read | `qname`, `status`, `consecutive_failures`, `last_error` |
| `uni.periodic.submit(cypher)` | Write | `submitted` |
| `uni.periodic.iterate(query, mutating_query, options_json)` | Write | `batches`, `total` |
| `uni.periodic.commit()` | Read | `committed` |

- `schedule` runs a job that a plugin or the database registered. `kind` is
  `'periodic'` (`schedule_arg` is a number of seconds, as text), `'cron'` (a cron
  expression with seconds first, such as `'0 */5 * * * *'`) or `'manual'`, which runs the
  job once, at once.
- `last_error` is why the last run of a job failed, `null` if it did not or if the
  database was opened since. The jobs are listed in
  [Scheduled Jobs](../features/programmability.md#scheduled-jobs).
- `submit` runs a statement now, in a transaction of its own, and returns when it is done.
- `iterate` runs `mutating_query` for the rows of `query`, a batch at a time, each batch
  in its own transaction. The columns of `query` are variables of `mutating_query`.
  `options_json` is the text of a JSON object: `batchSize` (1000), `params` (a map for
  both queries) and `parallel` (only `false`). Pass `'{}'` for the defaults.

```cypher
CALL uni.periodic.iterate(
  'MATCH (p:Person) RETURN p',
  'SET p.age = p.age + 1',
  '{"batchSize": 500}'
) YIELD batches, total
RETURN batches, total
```

## Declared Plugins

Functions, procedures, aggregates and triggers written in Cypher and kept in the
database. All but `listDeclared` are *Write*. Lists are passed as the text of a JSON
array.

| Procedure | Yields |
|---|---|
| `uni.plugin.declareFunction(qname, body, return_type, arg_names_json, deps_json = '[]')` | `registered` |
| `uni.plugin.declareProcedure(qname, body, mode, yield_json, deps_json = '[]', arg_names_json = '[]')` | `registered` |
| `uni.plugin.declareAggregate(qname, init_expr, update_expr, finalize_expr, return_type = 'float', arg_names_json = '[]', deps_json = '[]')` | `registered` |
| `uni.plugin.declareTrigger(qname, event_filter, body, deps_json = '[]')` | `registered` |
| `uni.plugin.listDeclared()` | `qname`, `kind`, `declared_by`, `active` |
| `uni.plugin.dropDeclared(qname)` | `removed` |

`mode` is `'READ'`, `'WRITE'`, `'SCHEMA'` or `'DBMS'`. `deps_json` names declared plugins
this one uses; they cannot be dropped before it.

```cypher
CALL uni.plugin.declareFunction('my.double', '$x * 2', 'int', '["x"]')
```

```cypher
RETURN my.double(21) AS answer
```

## Utilities

All are *Read* and yield `result`, but for `uni.system.echo`.

| Procedure | Result |
|---|---|
| `uni.bitwise.and(a, b)`, `or(a, b)`, `xor(a, b)`, `shiftLeft(a, b)`, `shiftRight(a, b)`, `not(a)` | Integer. The same as the [functions](functions.md#numbers), which are shorter to use |
| `uni.convert.toString(value)`, `toBoolean(value)`, `toInteger(value)`, `toFloat(value)` | The converted value, `null` if it cannot be converted |
| `uni.math.sigmoid(x)`, `tanh(x)`, `cosh(x)`, `sinh(x)`, `coth(x)` | Float |
| `uni.math.round(value, precision)` | Float, halves away from zero |
| `uni.math.maxLong()`, `minLong()`, `maxDouble()`, `minDouble()` | The bounds of the number types |
| `uni.number.parseInt(text)`, `parseFloat(text)` | Number; digits may be grouped with commas. `null` if the text is no number |
| `uni.number.toString(value)` | String |
| `uni.text.toUpper(text)`, `toLower(text)`, `reverse(text)`, `trim(text)`, `lTrim(text)`, `rTrim(text)` | String |
| `uni.text.length(text)` | Integer: characters |
| `uni.text.replace(text, search, replacement)` | String |
| `uni.text.contains(text, substring)`, `startsWith(text, substring)`, `endsWith(text, substring)` | Boolean |
| `uni.text.indexOf(text, substring)` | Integer, -1 if it does not occur |
| `uni.text.repeat(text, count)` | String of at most 1,000,000 characters |
| `uni.system.echo(message)` | Yields `echo`: the message |

A Rust build without the feature `apoc-core` has only `uni.system.echo`,
`uni.create.vNode` and `uni.create.vEdge` of these and of
[Virtual Entities and Identifiers](#virtual-entities-and-identifiers).

```cypher
CALL uni.text.indexOf('graph', 'a') YIELD result
RETURN result
```
