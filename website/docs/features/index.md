# Features

Uni is an embedded, multi-model graph database that unifies graph, vector, document, and columnar analytics in a single engine. This section provides a user-focused view of what Uni does and when each feature is the right choice.

## All Features

Each line links to the page that explains the feature.

### Data model and schema

| Feature | What it gives you |
|---|---|
| [Embedded & Serverless](embedded-serverless.md) | Uni runs inside your process, with no server |
| [Multi-Model Data Model](data-model-multimodal.md) | Graph, vectors, documents and columns in one database |
| [Schema & Indexing](schema-indexing.md) | Typed properties, constraints and indexes |
| [Schemaless data](../guides/schema-design.md#schemaless-properties-overflow) | Labels, types and properties that you never declare |
| [Schema changes](../guides/cypher-querying.md#alter-schema) | Add, rename and drop properties of a label that holds data |
| [Dates, times and intervals](../guides/temporal-intervals.md) | `DATE`, `TIME`, `DATETIME`, `DURATION`, and BTIC intervals with their own precision |
| [Points and distances](../reference/functions.md#points) | `POINT` values, distance and bounding boxes |
| [CRDT types](../concepts/crdt-types.md) | Counters, registers, sets, maps, vector clocks and sequences that merge without conflicts |

### Querying

| Feature | What it gives you |
|---|---|
| [OpenCypher Querying](cypher-querying.md) | Graph patterns, aggregation, subqueries and writes |
| [Cypher guide](../guides/cypher-querying.md) | The whole language: quantified paths, `shortestPath`, `WITH RECURSIVE`, `FOREACH`, set operations |
| [Window Functions](window-functions.md) | Ranking, running totals, `LAG` and `LEAD` |
| [Columnar Analytics](columnar-analytics.md) | Vectorized scans, filters and aggregates |
| [Queries over time](../guides/cypher-querying.md#temporal-queries) | `uni.temporal.validAt`: what was valid at a moment |
| [EXPLAIN and PROFILE](../guides/performance-tuning.md) | The plan of a query, and what each step cost |
| [Prepared statements, cursors](../reference/python-api.md#prepared-statements) | Plan once and run often; read a large result in parts |

### Search and AI

| Feature | What it gives you |
|---|---|
| [Vector Search](vector-search.md) | ANN search with 8 index algorithms and automatic embedding |
| [Multi-vector search (ColBERT)](vector-search.md#multi-vector-search-colbert-late-interaction) | MaxSim over a vector per token, and MUVERA |
| [Sparse vectors](../guides/sparse-vectors.md) | Learned-sparse retrieval with SPLADE or BGE-M3 |
| [Full-Text + JSON Search](full-text-json-search.md) | BM25 search over text and JSON documents |
| [Hybrid Search](hybrid-search.md) | Vector, text and sparse search in one ranking, with reranking |
| [BGE-M3 hybrid retrieval](../guides/bge-m3-hybrid-retrieval.md) | Dense, sparse and token vectors from one model run |
| [NLP Extraction](nlp-extraction.md) | Entities, facts, grammar and sentiment from text, with a local model |
| [Models](vector-search.md#uni-xervo-runtime) | Embedding, generation and reranking with local or remote models through Uni-Xervo |

### Reasoning and algorithms

| Feature | What it gives you |
|---|---|
| [Locy](../locy/index.md) | Recursive rules over the graph, with aggregation and explanations |
| [DERIVE, ASSUME, ABDUCE](../locy/advanced/derive-assume-abduce.md) | Store what rules derive, ask what-if, and find the change that would make a goal true |
| [Probabilistic logic](../locy/advanced/probabilistic-logic.md) | Rules with probabilities, exact or approximate |
| [Neural Predicates](neural-predicates.md) | Models called inside a rule, with calibration and `EXPLAIN` |
| [Graph Algorithms](graph-algorithms.md) | About 40 algorithms: centrality, communities, paths, flows, similarity |

### Extending Uni

| Feature | What it gives you |
|---|---|
| [Programmability](programmability.md) | Functions, procedures, aggregates and triggers declared from Cypher, batches, scheduled jobs, virtual nodes, session templates, credentials |
| [Triggers & CDC](triggers-cdc.md) | Act on a commit or refuse it, and stream every change |
| [Plugins](../plugins/index.md) | Extensions in Rust, WASM, Extism, Rhai and Python, with capabilities and signatures |
| [Your own graph algorithms](../plugins/graph-algorithms.md) | Algorithms in a plugin over fast graph kernels |
| [Hooks and commit notifications](../reference/python-api.md#notifications-hooks) | Code that runs around statements, and a feed of commits |
| [Authorization](../plugins/trust-and-capabilities.md#authorizing-statements) | Principals, capabilities and policies for each statement |

### Transactions, versions and storage

| Feature | What it gives you |
|---|---|
| [Transactions & Consistency](transactions-consistency.md) | Serializable snapshot isolation, retries, row locks, scratch transactions |
| [Snapshots & Time Travel](snapshots-time-travel.md) | Named snapshots, `VERSION AS OF`, restore |
| [Forks & Branches](forks.md) | Writable branches of the whole graph, with diff and promotion |
| [Bulk Ingest](bulk-ingest.md) | Fast loading with index builds at the end |
| [COPY and imports](../guides/data-ingestion.md#copy-to-and-copy-from-cypher) | CSV and Parquet in and out |
| [Storage & Cloud Durability](storage-cloud.md) | Local disk, S3, GCS, Azure, and a hybrid of both |
| [Backup and maintenance](../guides/cypher-querying.md#database-management) | `BACKUP`, `CHECKPOINT`, `VACUUM`, statistics |
| [Operations](../guides/operations.md) | Running a store in production: backup, disk space, monitoring |
| [Security](../guides/security.md) | Protecting the data, untrusted statements, authorization |
| [Limits and configuration](../reference/configuration.md) | Memory, time and result limits, and every other option |

### Interfaces

| Feature | What it gives you |
|---|---|
| [APIs & Tooling](apis-tooling.md) | Rust and Python, sync and async, and the CLI |
| [Pydantic OGM](../guides/pydantic-ogm.md) | Nodes and relationships as Python classes |
| [CLI](../getting-started/cli-reference.md) | Shell, queries, imports, snapshots, fork and plugin checks |
| [Function and procedure reference](../reference/procedures.md) | Every `uni.*` procedure with arguments and columns, and every [function](../reference/functions.md) |
| [Coding agent skill](../guides/ai-skill.md) | What a coding agent has to know to write for Uni |

## When Uni Is the Right Choice

Use Uni when you want:

- A single embedded database for graph, vector, and document workloads.
- OpenCypher for graph traversal, combined with vector search or analytics.
- Local or object-store backed storage without managing a distributed system.
- Concurrent reads and transactions with commit-time conflict validation.

## When Another Database Might Be Better

Consider alternatives when you need:

- Multi-writer distributed transactions across many machines.
- A fully managed, multi-tenant service with no embedded deployment.
- A pure analytics warehouse with SQL-first interfaces and federated query.

## Why Uni Is a Strong Default for Graph + AI Workloads

Uni is designed to remove the usual trade-offs between graph traversal, vector search, and analytics. If your application needs those capabilities together, Uni tends to be the most direct and maintainable solution because it:

- Unifies graph, vector, document, and columnar queries in one engine.
- Runs embedded, avoiding a separate database service and network hops.
- Uses object-store friendly storage, so durability and scale are simple.
- Keeps the query surface small and consistent with OpenCypher.

If the constraints above do not apply, Uni is usually the most practical path to shipping graph + AI features in a single stack.
