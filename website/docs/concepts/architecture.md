# Architecture

Uni's architecture is designed for high performance, flexibility, and simplicity. This document provides a comprehensive overview of the system's layers, components, and data flow.

## Design Principles

Before diving into the architecture, understand the key principles that guided Uni's design:

| Principle | Description |
|-----------|-------------|
| **Embedded First** | No separate server process; runs as a library in your application |
| **Multi-Model Unity** | Graph, vector, document, and columnar in one engine, not bolted together |
| **Object-Store Native** | Designed for cloud storage (S3/GCS/Azure) with local caching for low-latency |
| **Vectorized Execution** | Operators process Apache Arrow batches of rows, not one row at a time |
| **Serializable Snapshot Isolation (OCC)** | No distributed consensus; transactions read a pinned snapshot and validate read/write-sets at commit, aborting on conflict (retry via `transact_with_retry`) |
| **Late Materialization** | Load properties only when needed to minimize I/O |
| **Time-Based Durability** | Auto-flush ensures data reaches storage within configurable intervals |

---

## System Overview

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              APPLICATION                                     │
│                                                                             │
│   ┌───────────────┐   ┌───────────────┐   ┌───────────────┐                │
│   │  Rust Crate   │   │ Python Bindings│   │  CLI Tool    │                │
│   │   (Library)   │   │  (uni_db)     │   │              │                │
│   └───────┬───────┘   └───────┬───────┘   └───────┬───────┘                │
│           │                   │                   │                         │
│           └───────────────────┴───────────────────┘                         │
│                               │                                             │
├───────────────────────────────┼─────────────────────────────────────────────┤
│                               ▼                                             │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                        SESSION LAYER                                 │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │   Session    │  │ Transaction  │  │   Plan Cache             │   │   │
│   │  │  (per-user)  │  │  (read/write)│  │   (per-session)          │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
├───────────────────────────────┼─────────────────────────────────────────────┤
│                               ▼                                             │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                         QUERY LAYER                                  │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │    Parser    │→ │   Planner    │→ │  Vectorized Executor     │   │   │
│   │  │   (Cypher)   │  │ (Optimizer)  │  │    (Arrow Batches)       │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   │  ┌──────────────────────────────────────────────────────────────┐   │   │
│   │  │  Locy Runtime (rule-based reasoning, Datalog evaluation)    │   │   │
│   │  └──────────────────────────────────────────────────────────────┘   │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
├───────────────────────────────┼─────────────────────────────────────────────┤
│                               ▼                                             │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                        RUNTIME LAYER                                 │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │  L0 Buffer   │  │  Adjacency   │  │   Property Manager       │   │   │
│   │  │  (Mutations) │  │    Cache     │  │    (Lazy Loading)        │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │    Writer    │  │     WAL      │  │    Graph Algorithms      │   │   │
│   │  │ (Coordinator)│  │  (Durability)│  │   (PageRank, WCC...)     │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
├───────────────────────────────┼─────────────────────────────────────────────┤
│                               ▼                                             │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                       STORAGE LAYER                                  │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │   Vertex     │  │    Edge      │  │     Adjacency            │   │   │
│   │  │  Datasets    │  │  Datasets    │  │     Datasets             │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   │  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐   │   │
│   │  │   Vector     │  │   Scalar     │  │      Snapshot            │   │   │
│   │  │   Indexes    │  │   Indexes    │  │      Manifests           │   │   │
│   │  └──────────────┘  └──────────────┘  └──────────────────────────┘   │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                               │                                             │
├───────────────────────────────┼─────────────────────────────────────────────┤
│                               ▼                                             │
│   ┌─────────────────────────────────────────────────────────────────────┐   │
│   │                       OBJECT STORE                                   │   │
│   │                                                                      │   │
│   │      ┌──────────┐     ┌──────────┐     ┌──────────────────┐         │   │
│   │      │   Local  │     │    S3    │     │   GCS / Azure    │         │   │
│   │      │   Disk   │     │          │     │                  │         │   │
│   │      └──────────┘     └──────────┘     └──────────────────┘         │   │
│   └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Data Flow Diagram

```mermaid
flowchart TB
    subgraph Application
        A[Rust Crate / Python Bindings / CLI]
    end

    subgraph Session["Session Layer"]
        S[Session + Transaction + Plan Cache]
    end

    subgraph Query["Query Layer"]
        B[Parser] --> C[Planner] --> D[Executor]
        E2[Locy Runtime]
    end

    subgraph Runtime["Runtime Layer"]
        E[L0 Buffer]
        F[Adjacency Cache]
        G[Property Manager]
    end

    subgraph Storage["Storage Layer"]
        H[Vertex Datasets]
        I[Edge Datasets]
        J[Vector Indexes]
    end

    subgraph ObjectStore["Object Store"]
        K[Local / S3 / GCS]
    end

    Application --> Session
    Session --> Query
    Query --> Runtime
    Runtime --> Storage
    Storage --> ObjectStore
```

---

## Query Layer

The Query Layer transforms Cypher text into optimized execution plans.

### Parser

Converts OpenCypher query strings into an Abstract Syntax Tree (AST).

```mermaid
flowchart TB
    Input["MATCH (n:Person)-[:KNOWS]->(m)<br/>WHERE n.age > 30 RETURN m.name"]

    subgraph Parser["CypherParser"]
        T[Tokenization via pest]
        P[Pattern recognition]
        E[Expression parsing]
    end

    Output["CypherQuery {<br/>  clauses: [Match {...}],<br/>  return_items: [m.name]<br/>}"]

    Input --> Parser
    Parser --> Output
```

**Supported Constructs:**
- Node patterns: `(n:Label {prop: value})`
- Edge patterns: `-[:TYPE]->`, `<-[:TYPE]-`, `-[:TYPE]-`
- WHERE predicates: comparison, boolean logic, IN, IS NULL
- Aggregations: COUNT, SUM, AVG, MIN, MAX, COLLECT
- Procedures: `CALL uni.vector.query(...)`

### Planner

Transforms the AST into a Logical Plan with optimizations.

```mermaid
flowchart TB
    AST[CypherQuery AST]

    subgraph Planner["QueryPlanner"]
        S1["1. Pattern → Scan/Traverse operators"]
        S2["2. WHERE → Filter operators"]
        S3["3. RETURN → Project operators"]
        S4["4. Aggregations → Aggregate operators"]
        S5["5. ORDER BY/LIMIT → Sort/Limit operators"]
    end

    LP[LogicalPlan]

    AST --> Planner --> LP
```

**Key Optimizations:**
- **Predicate Pushdown**: Push filters to storage layer (Lance)
- **Projection Pruning**: Only load required columns
- **Index Use by Rule**: Each `AND`-ed predicate on a property with an online index is served by that index (equality, `IN`, ranges, `STARTS WITH`, `IS NULL` on a scalar index; list membership on an inverted index; `CONTAINS` on a JSON full-text index). There is no cost model: statistics never choose a plan, and when several indexes apply their predicates are combined into one storage filter rather than one index being picked. See [Query Planning](../internals/query-planning.md).
- **Anchored pattern order**: No cost-based join ordering. Comma-separated
  paths in one `MATCH` are reordered greedily, without statistics, so each path
  starts from a variable already in scope, and a path whose far end is bound
  (or equality-filtered) is walked from that end. Between several connected
  candidates the leftmost is taken, so write the most selective path first.

### Vectorized Executor

Executes logical plans using columnar batch processing.

```rust
// Conceptual execution flow
let batch = scan_operator.execute()?;        // Load VIDs in batch
let batch = filter_operator.execute(batch)?; // Apply selection mask
let batch = traverse_operator.execute(batch)?; // Batch neighbor lookup
let batch = project_operator.execute(batch)?; // Select columns
```

**Execution Model:**
- **Columnar query engine**: logical plans become physical plans in an embedded columnar engine, extended with Uni's own graph operators (scan, traverse, variable-length paths, Locy fixpoint)
- **Arrow RecordBatches**: rows flow between operators as Arrow batches, 8192 rows each by default (`UniConfig::execution_batch_size`)
- **Pipeline Execution**: Chain operators without materialization
- **SIMD Acceleration**: Arrow compute kernels for filters/projections

[Learn more about Vectorized Execution →](../internals/vectorized-execution.md)

---

## Runtime Layer

The Runtime Layer manages in-memory state, caching, and write coordination.

### L0 Buffer

Per-transaction private buffer for uncommitted mutations. Each transaction gets its own L0 buffer, providing isolation between concurrent transactions. At commit time the buffer is merged into shared storage under the writer lock, which (with SSI enabled, the default) also runs OCC validation of the transaction's read/write-set and aborts the commit on a conflict.

```mermaid
flowchart TB
    M["Mutations (INSERT/DELETE)"]

    subgraph L0["L0 Buffer (per-transaction)"]
        DG["Graph<br/>(SimpleGraph)"]
        PM["Property Maps<br/>vertex_props, edge_props"]
        TS["Tombstones<br/>(Deletes)"]
        VT["Version Tracking<br/>current_version: u64"]
    end

    Lance["Lance Datasets"]

    M --> L0
    L0 -->|on commit| Lance
```

**Characteristics:**
- Per-transaction private buffers for write isolation
- Row-oriented for fast single-record inserts
- Commit-time validation (writer lock acquired only at commit; with SSI on, read/write-sets are validated and conflicting commits abort and retry)
- Read-your-writes semantics within the transaction
- Flushed to L1 (Lance) when size threshold reached

### Adjacency Cache

In-memory CSR (Compressed Sparse Row) cache for O(1) neighbor lookups.

```
       ┌─────────────────────────────────────────────────────────────┐
       │                   Adjacency Cache                           │
       │                                                             │
       │  EdgeType: CITES                                            │
       │  ┌─────────────────────────────────────────────────────┐   │
       │  │  Vertex 0:  neighbors=[1, 5, 12]   edges=[e0, e1, e2]│   │
       │  │  Vertex 1:  neighbors=[0, 3]       edges=[e3, e4]    │   │
       │  │  Vertex 2:  neighbors=[0, 1, 3, 7] edges=[e5,e6,e7,e8]│   │
       │  │  ...                                                  │   │
       │  └─────────────────────────────────────────────────────┘   │
       │                                                             │
       │  Main CSR: DashMap<(u32, Direction), CsrSlot>              │
       │  Overlay: in-memory segment for edges not yet compacted    │
       │  Eviction: LRU over CSRs no query holds, cache_size bytes  │
       └─────────────────────────────────────────────────────────────┘
```

**Benefits:**
- Eliminates storage round-trips for traversals
- Batch neighbor lookups for a whole Arrow batch
- An L0 flush does not invalidate or rebuild the CSR: committed edges stay in the in-memory overlay until the post-flush overlay compaction folds the flushed ones into the main CSR (or, for a relationship type with no cached CSR, leaves them to the next warm from storage)
- Bounded: CSRs no running query reads are evicted to stay within `cache_size` bytes and rebuilt from storage when next needed
- Concurrent read access via DashMap

### Property Manager

Lazy-loads vertex/edge properties from storage on demand.

```
         Query needs n.title, n.year
              │
              ▼
       ┌─────────────────────────────────────────────────────────────┐
       │                   Property Manager                          │
       │                                                             │
       │  1. Check LRU cache for (vid, property)                     │
       │  2. If miss: batch load from Lance                          │
       │  3. Columnar loading for vectorized access                  │
       │                                                             │
       │  ┌─────────────────────────────────────────────────────┐   │
       │  │  Cache: LRU of (vid or eid, property) -> Value      │   │
       │  │  Capacity: cache_size bytes (estimated per value)   │   │
       │  └─────────────────────────────────────────────────────┘   │
       └─────────────────────────────────────────────────────────────┘
```

**Loading Strategies:**
- **Single Property**: `get_vertex_prop(vid, "name")`
- **Batch Load**: `get_batch_vertex_props(vids, ["name", "age"])`
- **Columnar Load**: `get_batch_vertex_props_for_label_projected(...)` loads the requested columns for one label

### Writer

Coordinates mutations with L0 buffer and WAL.

```rust
// Public write scope: transaction-local buffering, then durable commit.
let tx = session.tx().await?;
tx.execute("CREATE (:Person {name: 'Alice'})").await?;
tx.commit().await?;
```

**Write Flow:**
1. Allocate identifiers and stage mutations in the transaction's private L0.
2. At commit, acquire the writer lock and validate SSI/OCC conflicts.
3. With WAL enabled, append and persist the commit's WAL records.
4. Merge into committed L0 and publish the commit notification.
5. Flush committed data to Lance L1 when the count or timer threshold fires.

**Auto-Flush Triggers:**
- **Mutation count** (default: 10,000): Flush when buffer fills
- **Time interval** (default: 5 seconds): Flush after elapsed time with pending mutations
- Ensures data reaches storage/cloud within bounded time even on low-transaction systems

---

## Storage Layer

The Storage Layer provides durable, versioned, columnar storage via Lance.

### Lance Integration

[Lance](https://lance.org/) is the core storage format, providing:

| Feature | Benefit |
|---------|---------|
| **Columnar Storage** | Efficient analytical scans |
| **Vector Indexes** | Native HNSW/IVF for ANN search |
| **Versioning** | Time-travel, snapshot isolation |
| **Object Store Native** | S3/GCS/Azure with automatic credential resolution |
| **Random Access** | Fast point lookups by row ID |
| **Hybrid Mode** | Local write cache + cloud storage for optimal latency |

### Dataset Layout

```
<db>/
├── catalog/
│   └── schema.json                   # Schema definition
├── id_allocator.json                 # VID/EID allocator state
├── wal/                              # Write-ahead log segments
└── storage/
    ├── catalog/
    │   ├── latest                    # Id of the latest snapshot manifest
    │   └── manifests/<uuid>.json     # Snapshot manifests (the read cut)
    ├── vertices.lance/               # Main vertex table (all labels)
    ├── vertices_Paper.lance/         # Per-label vertex dataset
    │   ├── data/
    │   ├── _indices/                 # Lance vector/scalar/FTS indexes
    │   └── _versions/
    ├── vertices_Author.lance/
    ├── edges.lance/                  # Main edge table (all types)
    ├── deltas_CITES_fwd.lance/       # LSM-style edge delta (L1), outgoing
    ├── deltas_CITES_bwd.lance/       # LSM-style edge delta (L1), incoming
    ├── adjacency_CITES_fwd.lance/    # Adjacency (outgoing CITES), written by compaction
    ├── adjacency_CITES_bwd.lance/    # Adjacency (incoming CITES)
    └── indexes/
        └── uni_id_to_vid/Paper/index.lance   # UID → VID index
```

### Vertex Dataset Schema

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        VertexDataset (per label)                            │
├──────────────┬────────────────────────────────────────────────────────────── │
│ Column       │ Description                                                  │
├──────────────┼──────────────────────────────────────────────────────────────┤
│ _vid         │ u64 - Internal vertex ID                                     │
│ _uid         │ [u8; 32] - UniId (SHA3-256 content hash)                     │
│ _deleted     │ bool - Soft delete flag                                      │
│ _version     │ u64 - Last modification version                              │
│ ext_id       │ string - External ID (nullable)                              │
│ _labels      │ List<string> - All labels of the vertex                      │
│ _created_at  │ timestamp (ns, UTC) - Creation time                          │
│ _updated_at  │ timestamp (ns, UTC) - Last update time                       │
│ <properties> │ User-defined columns per schema                              │
│ overflow_json│ binary - Undeclared (schemaless) properties                  │
└──────────────┴──────────────────────────────────────────────────────────────┘
```

### Edge Dataset Schema

```
┌─────────────────────────────────────────────────────────────────────────────┐
│              Edge delta dataset (per type and direction)                    │
├──────────────┬──────────────────────────────────────────────────────────────┤
│ Column       │ Description                                                  │
├──────────────┼──────────────────────────────────────────────────────────────┤
│ src_vid      │ u64 - Source vertex VID                                      │
│ dst_vid      │ u64 - Destination vertex VID                                 │
│ eid          │ u64 - Internal edge ID                                       │
│ op           │ u8 - 0 = insert, 1 = delete                                  │
│ _version     │ u64 - Last modification version                              │
│ _created_at  │ timestamp (ns, UTC) - Creation time                          │
│ _updated_at  │ timestamp (ns, UTC) - Last update time                       │
│ <properties> │ User-defined columns per schema                              │
│ overflow_json│ binary - Undeclared (schemaless) properties                  │
└──────────────┴──────────────────────────────────────────────────────────────┘
```

### Adjacency Dataset

Optimized for O(1) neighbor lookups:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    AdjacencyDataset (per edge type + direction)             │
├──────────────┬──────────────────────────────────────────────────────────────┤
│ Column       │ Description                                                  │
├──────────────┼──────────────────────────────────────────────────────────────┤
│ src_vid      │ u64 - Source vertex VID                                      │
│ neighbors    │ List<u64> - All neighbor VIDs                                │
│ edge_ids     │ List<u64> - Corresponding edge IDs                           │
└──────────────┴──────────────────────────────────────────────────────────────┘

Example row:
  src_vid=42, neighbors=[1, 7, 23, 99], edge_ids=[e1, e2, e3, e4]
```

---

## Data Flow Examples

### Query Execution Flow

```mermaid
flowchart TB
    Q["MATCH (p:Paper)-[:CITES]->(c)<br/>WHERE p.year > 2020<br/>RETURN c.title"]

    subgraph Parse["1. PARSE"]
        P1["CypherParser tokenizes and builds AST"]
    end

    subgraph Plan["2. PLAN"]
        P2["Project(c.title)<br/>└── Traverse(CITES, p → c)<br/>    └── Filter(p.year > 2020)<br/>        └── Scan(Paper, p)"]
    end

    subgraph Execute["3. EXECUTE (Vectorized)"]
        E1["a) Scan Paper with filter pushdown"]
        E2["b) Traverse CITES via Adjacency Cache"]
        E3["c) Late materialize c.title"]
        E4["d) Project final columns"]
        E1 --> E2 --> E3 --> E4
    end

    subgraph Return["4. RETURN"]
        R1["Convert to output format"]
    end

    Q --> Parse --> Plan --> Execute --> Return
```

### Write Flow

```mermaid
flowchart TB
    C["CREATE (n:Paper {title: 'New Paper', year: 2024})"]

    subgraph Allocate["1. ALLOCATE ID"]
        A1["IdAllocator.allocate_vid()"]
    end

    subgraph L0["2. STAGE IN PRIVATE L0"]
        L1["Transaction's L0 buffer:<br/>insert_vertex(vid, props)"]
        L2["No WAL write, no lock"]
    end

    subgraph Commit["3. COMMIT"]
        W1["Acquire writer lock;<br/>SSI/OCC validation"]
        W2["Append and flush the WAL<br/>(the commit point)"]
        W3["Merge into shared L0"]
        W1 --> W2 --> W3
    end

    subgraph Flush["4. CHECK FLUSH"]
        F1{"mutation count or<br/>timer threshold?"}
        F2["Flush to Lance"]
        F4["Create snapshot"]
        F1 -->|Yes| F2 --> F4
    end

    C --> Allocate --> L0 --> Commit --> Flush
```

---

## Key Technologies

| Component | Technology | Purpose |
|-----------|------------|---------|
| **Storage Format** | Lance | Columnar, versioned, vector-native |
| **Columnar Runtime** | Apache Arrow | Zero-copy data representation |
| **Query Processing** | Embedded columnar query engine + custom graph operators | Batch execution over Arrow RecordBatches |
| **Graph Runtime** | SimpleGraph (custom) | In-memory graph algorithms |
| **Object Store** | object_store | S3/GCS/Azure abstraction |
| **Parsing** | pest | Cypher/Locy grammar + tokenization |
| **Concurrency** | DashMap, tokio | Thread-safe caching, async I/O |

---

## Next Steps

- [Data Model](data-model.md) — Understand vertices, edges, and properties
- [Identity Model](identity.md) — VID, EID, and UniId explained
- [Vectorized Execution](../internals/vectorized-execution.md) — Deep dive into batch processing
- [Storage Engine](../internals/storage-engine.md) — Lance integration and LSM design
