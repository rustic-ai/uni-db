# Vectorized Execution Engine

Uni executes a query in batches of rows, not row by row. The engine is Apache DataFusion: a plan is a tree of `ExecutionPlan`s that pass streams of Arrow `RecordBatch`es to each other. Uni adds operators where DataFusion has none: graph scans, traversals, vector and text search, and the Locy fixpoint (`crates/uni-query/src/query/df_graph/`).

## Why Batches?

A row-at-a-time engine calls every operator once per row. Over a batch, an operator is called once for some thousands of rows, its loop runs over a contiguous column of one type, and the compiler can use SIMD instructions for it.

---

## Core Data Structures

### Batches

The unit of data is an Apache Arrow `RecordBatch`: one Arrow array per
column, with a schema that fixes the column types. Operators are DataFusion
`ExecutionPlan`s that pass streams of `RecordBatch`es to each other.

**Key Properties:**

| Property | Description |
|----------|-------------|
| **Columnar** | Arrow arrays; projection and slicing share buffers without copying |
| **Batch-Sized** | 8192 rows by default (`UniConfig::execution_batch_size`, else DataFusion's default) |
| **Type-Safe** | Arrow schema enforces column types |

### Filtering copies rows

Uni does not keep selection vectors. A filter evaluates its predicate to a
boolean mask and builds a new batch holding only the selected rows (Arrow's
`filter_record_batch`; DataFusion's `FilterExec` does the same):

```
Original Batch:        Predicate mask:          Output batch (copied):
┌─────┬─────┬─────┐   ┌───────────────────┐    ┌─────┬─────┬─────┐
│ VID │ Year│Title│   │ [true,false,true] │──▶ │ v1  │ 2023│ "A" │
├─────┼─────┼─────┤   └───────────────────┘    │ v3  │ 2021│ "C" │
│ v1  │ 2023│ "A" │                            └─────┴─────┴─────┘
│ v2  │ 2018│ "B" │
│ v3  │ 2021│ "C" │
└─────┴─────┴─────┘
```

---

## Physical Operators

### Operator Pipeline Architecture

```mermaid
flowchart LR
    Scan["Scan<br/><i>[RecordBatch]</i>"]
    Filter["Filter<br/><i>[Filtered copy]</i>"]
    Traverse["Traverse<br/><i>[Expanded]</i>"]
    Project["Project<br/><i>[Projected]</i>"]
    Results["Results"]

    Scan --> Filter --> Traverse --> Project --> Results
```

### Scan

`GraphScanExec` reads the vertices of a label. It asks Lance for the columns the query reads and passes on the predicates Lance can evaluate, then merges the rows that are not flushed yet from L0: the newest version of a vertex wins, and a deleted one is left out.

### Filter

DataFusion's `FilterExec` evaluates the predicate over the batch and copies the selected rows. Comparisons of native columns run in Arrow's compute kernels. A comparison of a property that is not declared, or of values of different types, goes through Uni's own functions (`_cypher_equal`, `_cypher_lt`, ...), which follow openCypher.

### Traverse

`GraphTraverseExec` expands a batch of source vertices. It takes a lease on the adjacency of the edge types, looks up the neighbors of each source, and records which input row each output row came from:

```rust
// The idea, not the literal code
for (row, vid) in sources.iter().enumerate() {
    for (neighbor, eid) in adjacency.get_neighbors(vid, edge_type, direction, &lease) {
        targets.push(neighbor);
        edges.push(eid);
        input_rows.push(row);
    }
}
```

The input columns are then copied by `input_rows`, and the properties of the targets and relationships are loaded for the rows found. A column that no later operator reads is dropped before rows are multiplied.

**Expansion Semantics:**

```
Input Batch:               After Traverse:
┌─────┬─────────┐          ┌─────┬─────────┬─────┬─────────┐
│ VID │  Title  │          │ src │src_title│ dst │dst_title│
├─────┼─────────┤          ├─────┼─────────┼─────┼─────────┤
│ v1  │ "Paper1"│   ──▶    │ v1  │"Paper1" │ v3  │   ?     │
│ v2  │ "Paper2"│          │ v1  │"Paper1" │ v4  │   ?     │
└─────┴─────────┘          │ v2  │"Paper2" │ v5  │   ?     │
                           │ v2  │"Paper2" │ v6  │   ?     │
                           │ v2  │"Paper2" │ v7  │   ?     │
                           └─────┴─────────┴─────┴─────────┘
```

### Project and Aggregate

`ProjectionExec` and `AggregateExec` are DataFusion's. Aggregates whose rules differ in Cypher (`sum` that continues as a float when an integer overflows, `min` and `max` over mixed types, `collect`) are Uni's own aggregate functions.

---

## Adjacency Cache (CSR)

The Compressed Sparse Row (CSR) cache is critical for graph traversal performance.

### CSR Structure

```
Adjacency List Representation:

Vertex 0: [1, 2, 3]
Vertex 1: [0, 4]
Vertex 2: [0, 5, 6, 7]
Vertex 3: []
Vertex 4: [1, 2]

CSR Representation:

offsets:  [0,    3,    5,         9,    9,    11]
          │     │     │          │     │     │
          ▼     ▼     ▼          ▼     ▼     ▼
targets:  [1, 2, 3, 0, 4, 0, 5, 6, 7, 1, 2]
          ├──────┤├────┤├────────────┤├────┤
          v0 adj   v1    v2 neighbors   v4 adj

neighbors(v) = targets[offsets[v]..offsets[v+1]]
```

### Cache Architecture

The CSR cache is `AdjacencyManager` (`crates/uni-store/src/storage/adjacency_manager.rs`),
abridged:

```rust
pub struct AdjacencyManager {
    /// Main CSR per (edge type, direction), with byte accounting and leases
    slots: Arc<SlotTable>,

    /// In-memory overlay for recent writes, plus frozen segments awaiting compaction
    active_overlay: Arc<RwLock<L0CsrSegment>>,
    frozen_segments: RwLock<Vec<Arc<FrozenCsrSegment>>>,

    /// Deleted edges, kept for time-travel reads
    shadow: ShadowCsr,

    // ...
}

pub struct MainCsr {
    /// where the entries of each vertex are
    offsets: VertexOffsets,
    /// neighbor VID, EID and version metadata per edge
    entries: Vec<CsrEdgeEntry>,
}
```

A VID is a plain `u64` that indexes the offset array directly; there is no
label or offset bit-packing to decode. The few ids far above the number of
edges, if a store has any, are found by binary search instead, so the array
never grows with the value of an id.

The Main CSRs draw on one byte budget per database, `UniConfig::cache_size`
(`AdjacencyBudget`, shared by forks and pinned views). A reader holds a lease
on every CSR it reads; CSRs no reader holds are evicted least recently used
first when the budget is exceeded, and rebuilt from storage on the next warm.
See [Adjacency Cache](../guides/performance-tuning.md#adjacency-cache).

### Neighbor Lookup

```rust
// One vertex: Main CSR, merged with the L0 overlay and minus tombstones.
// `lease` comes from warming the edge type; the read passes the reader's own
// leases, and debug builds check that one covers the CSR read.
let neighbors: Vec<(Vid, Eid)> =
    adjacency.get_neighbors(vid, edge_type, Direction::Outgoing, &lease);
```

A batch traversal calls this per source row and records which input row
produced each output row.

**Performance Characteristics:**

| Operation | Complexity | Notes |
|-----------|------------|-------|
| Single neighbor lookup | O(degree) | Direct array access |
| Batch lookup (n vertices) | O(Σ degrees) | Cache-friendly sequential scan |
| First access to an edge type | O(edges of that type) | Builds the Main CSR from Lance |

### Cache Warming

`warm` loads the Main CSR for one edge type and direction (it runs lazily on
first access, and can be called ahead of time). It returns a lease; hold it
while reading, or the CSR may be evicted:

```rust
let _lease = adjacency
    .warm(&storage, edge_type_id, Direction::Outgoing, None)
    .await?;
```

---

## Parallelism

The plan of one statement is one stream of batches: Uni's planner adds no step that splits a stream between threads. `UniConfig::parallelism` is given to DataFusion as its number of target partitions, and does not split a scan. What runs in parallel is

- statements of different sessions and transactions,
- the reading and decoding of columns in Lance,
- the loops of the graph algorithms that divide their work.

An operator either passes batches on or reads all of its input first:

| Operator | Streams? |
|----------|----------|
| Scan, filter, projection, traversal | Yes, batch by batch |
| Limit | Yes; it stops its input when it has enough rows |
| Sort, aggregate, distinct | No: they read their whole input first |

A sort under a `LIMIT` keeps only the rows the limit can return.

---

## Expression Evaluation

An expression becomes a DataFusion `PhysicalExpr` that takes a `RecordBatch` and returns a column. `CypherPhysicalExprCompiler` builds it: arithmetic and comparisons of native types use DataFusion's expressions, Cypher functions are user-defined functions with a loop over the batch, and list expressions, subqueries and pattern expressions are expressions of their own. No optimizer pass of DataFusion runs.

---

## Memory Management

A query draws on a DataFusion memory pool of `UniConfig::max_query_memory` bytes (default 1 GB; 0 means no limit). An operator that has to hold rows reserves the bytes first. When the pool is empty, a sort or an aggregate writes to temporary files if it can; otherwise the query fails with an error that names the limit. PROFILE reports the peak of a query (`ProfileOutput::peak_memory_bytes`).

---

## Performance Tuning

### Batch Size Selection

The engine's batch size is `UniConfig::execution_batch_size` (default `None`, DataFusion's 8192). `UniConfig::batch_size` is only the page size a query cursor returns.

A smaller batch lowers the memory of plans that multiply rows; a larger one lowers the overhead per batch. Measure with your own queries before you change it.

### Parallelism Configuration

```rust
use uni_db::UniConfig;

let mut config = UniConfig::default();
config.parallelism = num_cpus::get();          // DataFusion target partitions
config.execution_batch_size = Some(4096);        // Engine batch size (default: DataFusion's 8192)
config.batch_size = 1024;                        // Rows per page a query cursor returns
config.max_query_memory = 4 * 1024 * 1024 * 1024; // 4 GB
```

---

## Next Steps

- [Storage Engine](storage-engine.md) — Underlying data persistence
- [Query Planning](query-planning.md) — From Cypher to physical plan
- [Benchmarks](benchmarks.md) — Performance measurements
