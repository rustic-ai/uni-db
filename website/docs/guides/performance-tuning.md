# Performance Tuning Guide

<!-- doc-run: cypher -->

This guide covers strategies for optimizing Uni's performance across query execution, storage, indexing, and resource utilization.

## Performance Overview

Uni's performance characteristics (indicative numbers from internal benchmarks; see the Benchmarks doc for details):

| Operation | Typical Latency | Optimization Target |
|-----------|-----------------|---------------------|
| Point lookup | 2-5ms | Index usage |
| 1-hop traversal | 4-8ms | Adjacency cache |
| Vector KNN (k=10) | 1-3ms | Index tuning |
| Aggregation (1M rows) | 50-200ms | Predicate pushdown |
| Bulk insert (10K) | 5-10ms | Batch size |

The Cypher examples below run on a small graph like this one:

```python
import uni_db

db = uni_db.Uni.temporary()  # or Uni.open("./my-graph")
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE LABEL Paper (title STRING, abstract STRING, venue STRING, year INT32)")
    tx.execute("CREATE LABEL Company (id STRING)")
    tx.execute("CREATE LABEL Person (name STRING, active BOOL)")
    tx.execute(
        "CREATE (:Paper {title: 'Attention Is All You Need', venue: 'NeurIPS', year: 2017})"
        "-[:CITES]->(:Paper {title: 'Layer Normalization', venue: 'arXiv', year: 2016})"
        "-[:CITES]->(:Paper {title: 'Batch Normalization', venue: 'ICML', year: 2015})"
    )
    tx.execute("CREATE (:Company {id: 'X'})-[:OWNS]->(:Company {id: 'Y'})-[:OWNS]->(:Company {id: 'Z'})")
    tx.execute("CREATE (:Person {name: 'Alice', active: true})-[:KNOWS]->(:Person {name: 'Bob', active: true})")
    tx.commit()
```

---

## Query Optimization

### 1. Use Predicate Pushdown

Let a scalar index narrow the scan instead of filtering every row:

```cypher
// Good: with indexes on year and venue, both conjuncts narrow the scan
MATCH (p:Paper)
WHERE p.year > 2020 AND p.venue = 'NeurIPS'
RETURN p.title

// Bad: Filter applied after full scan
MATCH (p:Paper)
WHERE p.title CONTAINS 'Transformer'  // No index serves CONTAINS
RETURN p.title
```

**Predicates a scalar index serves** (on a property with an Online index;
each conjunct of an `AND` is considered on its own):

| Predicate | BTree | Hash |
|---|---|---|
| `n.p = v`, `n.p IN [...]` | yes | yes |
| `n.p < v`, `<=`, `>`, `>=`, and `AND`-ed pairs such as `n.p >= a AND n.p < b` | yes | no |
| `n.p STARTS WITH 'prefix'` (literal or parameter) | yes, as a range | no |
| `n.p IS NULL`, `n.p IS NOT NULL` | yes | yes |

The index narrows the scan; the full `WHERE` is still applied to what it
returns, so results are the same as without the index. An operand that cannot
be handed to the index exactly is simply evaluated after the scan instead:
`NULL`, `NaN`, infinite or zero bounds on a `FLOAT` property, a value of
another type (`n.age < 'ten'`), an integer beyond 2^53 against a `FLOAT`
property, and the empty prefix. A float bound on an `INT` property is fine
(`n.age > 30.5` is served as `n.age > 30`).

An index pays off when the predicate is selective. A range that matches most of
the label (`n.age > 0`, `IS NOT NULL` on a mostly-set property) is somewhat
slower through the index than a plain scan, since every row it returns is
re-checked against newer versions.

**Evaluated after the scan:**
- Predicates on unindexed properties
- `CONTAINS`, `ENDS WITH`
- Function calls: `lower(x) = 'value'`
- `NOT (...)` and `OR` with different properties
- Comparisons between two properties (`n.a < n.b`)

### 2. Limit Early

Apply LIMIT as early as possible:

```cypher
// Good: Limit applied early in pipeline
MATCH (p:Paper)
WHERE p.year > 2020
RETURN p.title
ORDER BY p.year DESC
LIMIT 10

// Bad: Process all then limit
MATCH (p:Paper)-[:CITES]->(cited)
WITH p, COUNT(cited) AS citation_count
ORDER BY citation_count DESC
RETURN p.title, citation_count
LIMIT 10  // All citations computed before limit
```

### 3. Project Only Needed Properties

Don't fetch unnecessary properties:

```cypher
// Good: Only fetch needed properties
MATCH (p:Paper)
RETURN p.title, p.year

// Bad: Fetch all properties
MATCH (p:Paper)
RETURN p  // Loads all properties including large ones

// Worse: Return unused properties
MATCH (p:Paper)
RETURN p.title, p.abstract, p.embedding  // embedding loaded but unused
```

### 4. Use Indexes

Ensure indexes exist for filter properties:

```cypher
// Check if index is used
EXPLAIN MATCH (p:Paper) WHERE p.year = 2023 RETURN p.title

// Create index if missing
CREATE INDEX paper_year FOR (p:Paper) ON (p.year)
```

### 5. Optimize Traversal Patterns

Structure patterns for efficient execution:

```cypher
// Good: Filter before traverse
MATCH (p:Paper)
WHERE p.year > 2020
MATCH (p)-[:CITES]->(cited)
RETURN p.title, cited.title

// Good: Traverse from smaller set
MATCH (seed:Paper {title: 'Attention Is All You Need'})
MATCH (seed)-[:CITES]->(cited)
RETURN cited.title

// Bad: every pair of papers is built, then filtered
MATCH (p1:Paper), (p2:Paper)
WHERE p1.year < p2.year
RETURN p1.title, p2.title
```

An equality between the two parts is not a cross product: `WHERE p1.title = p2.title` runs as a hash join, which reads each side once. Only parts that nothing connects, or that an inequality or a function connects, are combined pair by pair.

### 6. Ask for Endpoints, Not Paths

This is the highest-leverage change available on a variable-length pattern.

A `-[:R*1..n]->` pattern runs a graph search and, **whenever the answer depends
on how many paths match**, expands that search into individual paths. The search
cost tracks the edges explored. The expansion cost tracks the number of distinct
paths, which on a graph with cycles grows combinatorially with the hop bound.

A `MATCH` produces one row per path even when the relationship is unnamed — so
`count(*)`, `sum(...)` or a plain `RETURN b` all pay for expansion. Asking only
*which* endpoints are reachable (`DISTINCT`, `count(DISTINCT ...)`, `min`/`max`,
`EXISTS { ... }`, a pattern predicate in `WHERE`) lets the search stop there:

```cypher
// Expensive: every distinct path is materialised
MATCH p = (a:Company {id: 'X'})-[:OWNS*1..6]->(b:Company)
RETURN p

// Also expands: one row per path, even without a path variable
MATCH (a:Company {id: 'X'})-[:OWNS*1..6]->(b:Company)
RETURN b

// Cheap: identical search, no expansion
MATCH (a:Company {id: 'X'})-[:OWNS*1..6]->(b:Company)
RETURN DISTINCT b
```

A correlated `EXISTS { ... }` or `COUNT { ... }` between two nodes the outer
query binds is evaluated once per source, not once per pair, when the body
names one of them only as a bare node (no label, property map or `WHERE` on
it). The other one is the source:

```cypher
// One search per a, shared by every b
MATCH (a:Person), (b:Person)
WHERE NOT EXISTS { MATCH (a)-[:KNOWS*1..]->(b) }
RETURN a, b

// One search per (a, b) pair: the body reads both endpoints
MATCH (a:Person), (b:Person)
WHERE NOT EXISTS { MATCH (a)-[:KNOWS*1..]->(b) WHERE a.active AND b.active }
RETURN a, b
```

Move such filters to the outer query (`WHERE a.active AND b.active AND NOT
EXISTS { ... }`) to keep the shared search. The body is planned each time it
runs, so `result.metrics().physical_plans` minus one is how many times it ran.

When you genuinely need paths:

- **`shortestPath`** stops at the first path it finds — use it whenever one path
  will do. An unbound target (`shortestPath((a {id: 0})-[:R*]->(b:Person))`)
  runs one search from each source, shared by all its targets, and a `WHERE`
  on the target alone (`WHERE b.age > 30`) narrows the targets before the
  search. An end without a label is found by the search itself, from whichever
  end is bound. When several shortest paths tie, which one is returned is not
  guaranteed.
- **A `LIMIT` stops the expansion**, rather than trimming its output, so a small
  limit costs little. Two caveats: the graph search still runs in full, and the
  limit applies one batch (8192 rows) at a time, so any limit up to 8192 costs
  the same as `LIMIT 1`.
- **An omitted upper bound is 100, not infinity.** If a traversal actually hits
  that ceiling the query warns that its results are incomplete, so check
  `result.warnings` when a `[*]` answer looks short. Write `[*1..6]` when you
  know the depth.

---

## Index Tuning

### Vector Index Configuration

A vector index needs a declared `VECTOR(N)` property, and a property has one vector index. Cypher DDL chooses the algorithm, the metric and the tuning parameters in `OPTIONS` (the defaults are IVF_PQ and cosine):

```cypher
ALTER LABEL Paper ADD PROPERTY embedding VECTOR(768)

CREATE VECTOR INDEX paper_embeddings
FOR (p:Paper) ON p.embedding
OPTIONS { type: "hnsw_sq", metric: "cosine", m: 32, ef_construction: 200 }
```

`OPTIONS` accepts `type` (`flat`, `ivf_flat`, `ivf_sq`, `ivf_pq`, `ivf_rq`, `hnsw_flat`, `hnsw_sq` or `hnsw`, `hnsw_pq`, `muvera`), `metric` (`cosine`, `l2`, `dot`, `l1`, `hamming`, `jaccard`), `m`, `ef_construction`, `partitions`, `sub_vectors`, `num_bits`, and the MUVERA keys `k_sim`, `reps`, `d_proj`, `seed`, `inner`.

The Rust schema builder takes the same choices as typed values:

```rust
use uni_db::{DataType, IndexType, VectorAlgo, VectorIndexCfg, VectorMetric};

db.schema()
    .label("Paper")
        // optional; `.property()` would declare a required value
        .property_nullable("embedding", DataType::Vector { dimensions: 768 })
        .index("embedding", IndexType::Vector(VectorIndexCfg {
            algorithm: VectorAlgo::HnswSq { m: 32, ef_construction: 200, partitions: None },
            metric: VectorMetric::Cosine,
            embedding: None,
        }))
    .apply()
    .await?;
```

#### HNSW Parameters

| Parameter | Effect | Guidance |
|-----------|--------|----------|
| `m` | Graph degree / memory | Higher improves recall, increases memory |
| `ef_construction` | Build-time search | Higher improves recall, slows build |

`ef_search` is a query-time option, not an index parameter: pass it (or its alias `ef`) in the options map of `uni.vector.query`, beside `nprobes` and `refine_factor` for IVF indexes, for example `CALL uni.vector.query('Paper', 'embedding', $q, 10, null, null, {ef_search: 64})`.

#### IVF Parameters

| Parameter | Types | Effect | Guidance |
|-----------|-------|--------|----------|
| `partitions` | every `ivf_*` | Coarse clusters | Higher makes a search faster, and lowers recall unless `nprobes` grows with it |
| `sub_vectors` | `ivf_pq`, `hnsw_pq` | PQ code size | Higher improves recall, larger index |
| `num_bits` | `ivf_pq`, `ivf_rq` | Bits per code | For `ivf_pq`, 8 by default (the Rust `VectorAlgo::IvfPq` always uses 8) |

A search reads only the `nprobes` partitions nearest to the query, so what decides recall is the share of the partitions it reads. Measured on 5,000 random vectors of 16 dimensions with the default `nprobes`:

| `partitions` | recall@10 |
|---|---|
| 4 | 1.00 |
| 64 | 0.78 |
| 256 | 0.585 |

If recall is too low, raise `nprobes` first (a query option, no rebuild), then `refine_factor`, which ranks more candidates by their exact distance. Random vectors have no clusters and are the hard case: measure on your own data.

### Scalar Indexes

Cypher `CREATE INDEX` creates a BTree scalar index:

```cypher
CREATE INDEX paper_year FOR (p:Paper) ON (p.year)
```

Bitmap and LabelList scalar indexes are built too, through the `uni.schema.createIndex` procedure (`{"type": "BITMAP"}`, `{"type": "LABEL_LIST"}`) or the schema builder's `ScalarType::Bitmap` / `ScalarType::LabelList`. A `Hash` scalar index is built as a BTree.

### Indexes for Multi-Property Filters

A scalar index covers one property; a multi-property declaration is refused. For a common filter combination, index each property it tests:

```cypher
CREATE INDEX paper_venue FOR (p:Paper) ON (p.venue)
CREATE INDEX paper_year FOR (p:Paper) ON (p.year)
```

```cypher
// Both indexes serve this filter
MATCH (p:Paper)
WHERE p.venue = 'NeurIPS' AND p.year > 2020
RETURN p.title
```

---

## Storage Optimization

### Batch Size Tuning

Tune batch sizes for your workload:

```rust
// BulkWriter with larger batches (more memory, faster)
let session = db.session();
let tx = session.tx().await?;
let bulk = tx.bulk_writer().batch_size(50_000).build()?;

// BulkWriter with smaller batches (less memory)
let bulk = tx.bulk_writer().batch_size(5_000).build()?;
```

**Guidelines:**
- Increase batch size if memory allows (faster)
- Decrease if OOM errors occur
- Default (10,000) is good for most cases

### L0 Buffer Configuration

Tune the in-memory write buffer:

```rust
use std::time::Duration;

let config = UniConfig {
    // Mutation-based flush (high-transaction systems)
    auto_flush_threshold: 10_000,  // Flush at 10K mutations

    // Time-based flush (low-transaction systems)
    auto_flush_interval: Some(Duration::from_secs(5)),  // Flush every 5s
    auto_flush_min_mutations: 1,  // If at least 1 mutation pending

    ..Default::default()
};
```

**Trade-offs:**
- Larger threshold: Better write throughput, higher memory, longer recovery
- Smaller threshold: Lower memory, more frequent flushes, faster recovery
- Shorter interval: Less log to replay at the next open, more I/O overhead
- Longer interval: Less I/O overhead, more log to replay at the next open

**Flushing is not what makes a commit durable.** The write-ahead log is: with `wal_enabled` (the default), a commit is in the log before it returns, and the next open replays what was not flushed. A crash loses no commit, whatever the interval. With `wal_enabled: false` it loses everything since the last flush. In [hybrid mode](#hybrid-mode-for-write-latency) the log is on the local disk, so there the interval also bounds what the loss of that disk costs.

### Auto-Flush Tuning

Choose flush strategy based on workload:

| Workload | Recommended Settings | Rationale |
|----------|---------------------|-----------|
| High-transaction OLTP | `threshold: 10_000`, `interval: None` | Mutation count drives flush |
| Low-transaction | `threshold: 10_000`, `interval: 5s` | Time ensures eventual flush |
| Critical data | defaults, with `wal_enabled: true` | The log makes every commit durable; more flushes add nothing |
| Fast restart | `threshold: 1_000`, `interval: 1s` | Little log to replay at open |
| Cost-sensitive cloud | `threshold: 50_000`, `interval: 30s` | Reduce API calls |
| Batch import | `threshold: 100_000`, `interval: None` | Maximum throughput |

```rust
// High-transaction system (default)
let config = UniConfig {
    auto_flush_threshold: 10_000,
    auto_flush_interval: Some(Duration::from_secs(5)),
    ..Default::default()
};

// Cost-sensitive cloud workload
let config = UniConfig {
    auto_flush_threshold: 50_000,
    auto_flush_interval: Some(Duration::from_secs(30)),
    auto_flush_min_mutations: 100,  // Batch up small writes
    ..Default::default()
};

// Fast restart: little of the log is left to replay
let config = UniConfig {
    auto_flush_threshold: 1_000,
    auto_flush_interval: Some(Duration::from_secs(1)),
    ..Default::default()
};
```

### Compaction

Compaction is fully automatic. A background loop runs every `check_interval` (default 10s) and triggers compaction when any threshold is exceeded. The run-count trigger does not wait for the loop: the flush that brings the count to `max_l1_runs` starts a pass at once, because the write throttle (`throttle.soft_limit` / `hard_limit`, defaults 16 / 32 flush generations) holds writes until a pass folds the runs. Keep `max_l1_runs` below `throttle.soft_limit`, or writes are throttled before compaction is triggered.

| Trigger | Condition | Default |
|---------|-----------|---------|
| **ByRunCount** | Uncompacted flush generations ≥ threshold | `max_l1_runs = 8` |
| **BySize** | Estimated L1 size (rows × entry estimate) ≥ threshold | `max_l1_size_bytes = 256 MB` |
| **ByAge** | Oldest L1 run age ≥ threshold | `max_l1_age = 1 hour` |

**What runs during compaction:**

1. **Semantic compaction** (Tier 2) — vertex dedup, CRDT merge, L1→L2 delta consolidation, tombstone cleanup
2. **Lance optimize** (Tier 3) — fragment consolidation, index rebuild, space reclaim across all table types

#### Configuration

```rust
use std::time::Duration;
use uni_db::UniConfig;

let mut config = UniConfig::default();
config.compaction.enabled = true;                          // Enable background compaction (default: true)
config.compaction.max_l1_runs = 8;                         // Trigger after 8 flush generations (default: 8)
config.compaction.max_l1_size_bytes = 256 * 1024 * 1024;   // Trigger at 256 MB (default: 256 MB)
config.compaction.max_l1_age = Duration::from_secs(3600);  // Trigger after 1 hour (default: 1 hour)
config.compaction.check_interval = Duration::from_secs(10);// Check every 10s (default: 10s)
```

| Field | Default | Description |
|-------|---------|-------------|
| `enabled` | `true` | Enable background compaction |
| `max_l1_runs` | `8` | Max uncompacted flush generations before triggering; checked by every flush |
| `max_l1_size_bytes` | `256 MB` | Max aggregate L1 size before triggering |
| `max_l1_age` | `1 hour` | Max age of oldest L1 run before triggering |
| `check_interval` | `10s` | How often the background loop checks the size and age triggers (the run-count trigger also fires from the flush that reaches it) |

#### Manual Compaction (Optional)

For on-demand compaction after bulk loads, you can trigger it manually.
`CALL uni.admin.compact()` (run it with `session.run()` or the `uni query` CLI;
`session.query()` is read-only and refuses it; Rust `StorageManager::compact`) runs the same full
pass as background compaction -- folding L1 deltas, then optimizing every
table -- and never at the same time as one: it waits for a running pass. It
also lowers the flush-generation count that drives write throttling, so it
releases writers stalled at `throttle.hard_limit`. The label- and
edge-type-scoped calls only optimize those tables' files and leave the count
unchanged.

```bash
# Manual compaction (via Cypher)
uni query "CALL uni.admin.compact() YIELD tables_optimized, fragments_removed, duration_ms RETURN *" --path ./storage
```

```rust
// Label/edge-specific compaction via Rust API (the name may be a label or an edge type)
db.compaction().compact("Paper").await?;
db.compaction().compact("CITES").await?;
```

---

## Cache Configuration

### Adjacency Cache

The CSR adjacency cache is critical for traversal performance:

```rust
use uni_db::{Uni, UniConfig};

let mut config = UniConfig::default();
config.cache_size = 1_000_000_000; // bytes

let db = Uni::open("./graph")
    .config(config)
    .build()
    .await?;
```

`cache_size` is a byte budget for the adjacency CSRs the cache *keeps*
(one per relationship type and direction, about 24 bytes per edge plus 4 bytes
per vertex id up to the largest one). One budget covers the database, its
forks and its pinned views. When a query finishes and the cache is over budget,
CSRs no running query is reading are evicted, least recently used first, and
rebuilt from storage on the next traversal that needs them. A smaller cache
therefore costs re-reads, never results.

Two things can take memory above the budget, and both are reported:

- **CSRs in use.** A CSR a running query reads is never evicted, so the
  working set of the queries running right now can exceed the budget. A single
  CSR larger than the whole budget is still built for the query that needs it
  and evicted when that query finishes (`adjacency_cache_oversize_admissions`).
- **Unfolded edges and deleted-edge history.** Edges committed since the last
  overlay compaction, and the history pinned readers need, are not evictable
  and are not charged to the budget (`adjacency_overlay_bytes`,
  `adjacency_shadow_bytes`).

The property cache has a separate budget of the same size: `cache_size` bytes
of property values, shared by vertex and edge properties
(`property_cache_bytes`).

**Sizing Guidelines:**
- Size for your "hot" working set: the relationship types your traversals read
  repeatedly.
- Watch `db.metrics()`: `adjacency_cache_bytes` against
  `adjacency_cache_max_bytes`, and `adjacency_cache_warms`. Warms that keep
  rising under a repeated workload mean the working set does not fit and CSRs
  are being rebuilt; raise `cache_size`.

### Storage Engine (Lance) Caches

Every table a database opens reads through one Lance session, shared by all
tables and by every fork of the database. It holds two caches:

| Cache | `UniConfig` field | Lance default | Holds |
|---|---|---|---|
| Metadata | `lance_metadata_cache_bytes` | 1 GiB | manifests, fragment and file metadata |
| Index | `lance_index_cache_bytes` | 6 GiB | opened scalar, vector and full-text indexes |

Both caches fill as tables are flushed and read and are trimmed only when
full. A long-running process that flushes often therefore keeps growing toward
the full 7 GiB: each flush writes a new table version whose metadata the next
read caches. Set a capacity to bound it:

```rust
use uni_db::{Uni, UniConfig};

let config = UniConfig {
    lance_metadata_cache_bytes: Some(64 * 1024 * 1024),
    lance_index_cache_bytes: Some(512 * 1024 * 1024),
    ..Default::default()
};
let db = Uni::open("./graph").config(config).build().await?;

let m = db.metrics();
println!("{} / {}", m.storage_metadata_cache_bytes, m.storage_index_cache_bytes);
```

```python
bounded = (uni_db.UniBuilder.open("./graph")
           .config({"lance_metadata_cache_bytes": 64 << 20,
                    "lance_index_cache_bytes": 512 << 20})
           .build())
bounded.metrics().storage_metadata_cache_bytes
```

A miss is re-read from storage, so a smaller cache costs I/O, never
correctness. Keep the index cache above the size of any vector index you
search: an ANN index evicted from it is re-read and re-decoded on every query.
`Some(0)` disables a cache.

### Property Cache

The property cache holds up to `UniConfig::cache_size` bytes of property values (default 1 GiB), beside the adjacency cache, which has a budget of the same size. There is no separate setting for it. `db.metrics().property_cache_bytes` is what it holds now.

---

## Query Analysis

### EXPLAIN

View the query plan without execution:

```bash
uni query "EXPLAIN MATCH (p:Paper) WHERE p.year > 2020 RETURN p.title" \
    --path ./storage
```

The CLI prints three parts, in this order (the plan text below is a placeholder; the real text is the planner's logical plan tree):

```
Query Plan:
<logical plan tree>

Index Usage:
+------------+----------+------------+------+
| Label/Type | Property | Index Type | Used |
+------------+----------+------------+------+
| Paper      | year     | ...        | true |
+------------+----------+------------+------+

Estimated Rows: <n>, Cost: <cost> (<elapsed>)
```

The Index Usage table is printed only when the plan has a scan an index could serve.

### PROFILE

Only the CLI reads the word `PROFILE`: it strips it and profiles the rest. In a session `PROFILE` is a syntax error; call `profile()` on a query builder there (below).

Execute the query and print its plan and totals:

```bash
uni query "PROFILE MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)" \
    --path ./storage
```

The CLI prints the result table, then the profile (values are placeholders):

```
+----------+
| COUNT(c) |
+----------+
| <count>  |
+----------+
1 row in <elapsed>
Execution Profile:
<logical plan tree>

Total Time: <ms> ms, Peak Memory: <bytes> bytes
```

`Peak Memory` is the memory the query reserved from its memory pool, not process RSS. The CLI does not print per-operator figures; for those, call `profile()` on a query builder (`session.query_with(cypher).profile().await?` in Rust) and read `ProfileOutput::runtime_stats`, one `OperatorStats` per operator with `actual_rows` and `time_ms` (both `None` where the operator was not measured). In Python:

```python
result, profile = session.query_with("MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)").profile()
for op in profile.operators:
    print(op["operator"], op["actual_rows"], op["time_ms"])
```

### Identifying Bottlenecks

| Profile Pattern (per-operator `time_ms` in `runtime_stats`) | Likely Cause | Solution |
|-----------------|--------------|----------|
| High Scan time | No index, large result set | Add index, add filters |
| High Traverse time | Cold cache, many edges | Warm cache, bound the hops |
| High Traverse time on a `*` pattern returning `p` | Path expansion, not the search | Return endpoints instead of the path; or add a `LIMIT` |
| High Aggregate time | Large group count | Add LIMIT, pre-aggregate |
| High memory | Large intermediate results | Stream results, limit |

---

## Parallel Execution

A query runs as one stream of batches: `parallelism` does not split a scan over several
workers. What runs in parallel is the storage engine's reading and decoding, index builds, bulk
loads, the independent queries of your sessions, and the parts of the engine that say so (graph
algorithms among them). To use more cores, run more queries at the same time.

### Concurrency Configuration

```rust
use uni_db::{Uni, UniConfig};

let mut config = UniConfig::default();
config.parallelism = 8;                   // Partitions per query plan
config.execution_batch_size = Some(4096); // Rows per batch inside the engine (default 8192)

let db = Uni::open("./graph")
    .config(config)
    .build()
    .await?;
```

**Guidelines:**
- `parallelism` is the number of partitions a query is planned with. It defaults to the number of CPUs. It does not split a scan, so raising it makes no single query faster
- `execution_batch_size` changes how work is chunked, never what a query returns; larger batches suit simple scans, smaller ones bound per-batch memory in heavy operators

---

## Memory Management

### Use mimalloc as Global Allocator

For allocation-heavy workloads (many small mutations, concurrent Cypher `CREATE`/`MERGE`, per-statement workloads), the **default glibc allocator becomes the dominant bottleneck** long before any uni-db lock does. Profile data at 24-session concurrency showed:

- **~25%** of CPU time in `__memset_avx2_unaligned_erms` (zeroing fresh heap pages)
- **~15%** in kernel `clear_page_erms` (zeroing anonymous pages on first touch)
- **~4%** in kernel page-freelist bookkeeping
- **~2%** in `glibc malloc_consolidate` (arena lock)

Switching the global allocator to **mimalloc** sidesteps both — its thread-local arenas and heap recycling avoid most kernel-side page traffic.

**Rust library consumers:**

```toml
[dependencies]
uni-db = { version = "7", features = ["mimalloc"] }
```

```rust
// in your binary's main.rs:
#[global_allocator]
static GLOBAL: uni_db::MiMalloc = uni_db::MiMalloc;
```

**Python users:** every wheel already ships with mimalloc as the Rust-side global allocator. CPython's `PyMem_*` allocator is untouched; only Rust allocations route through mimalloc.

**CLI users:** the `uni` CLI binary uses mimalloc by default.

**Measured win** (`concurrent_mutations` benchmark, 24 sessions × 100 `CREATE` statements each):

| N | Default glibc | With mimalloc | Speedup |
|---|---|---|---|
| 1 | 139.30 ms | 45.19 ms | 3.08× |
| 4 | 186.18 ms | 63.06 ms | 2.95× |
| 12 | 440.80 ms | 160.49 ms | 2.74× |
| 24 | 984.21 ms | 393.78 ms | 2.50× |

The 3× win at sess=1 reveals that glibc was bloated even single-threaded for this workload — the per-statement parse + logical plan + DataFusion physical plan churn outpaces glibc's arena allocator. mimalloc costs ~10 MB of additional RSS (its bookkeeping arenas) — negligible at production scale.

### Memory Budget

To see how much memory a query takes, profile it; the last line of the output gives
the total time and the peak memory:

```bash
uni query "PROFILE MATCH (n:Paper) RETURN count(n)" --path ./graph
```

To limit it:

```rust
use uni_db::UniConfig;

let mut config = UniConfig::default();
config.max_query_memory = 4 * 1024 * 1024 * 1024; // 4 GB
```

### Reducing Memory Usage

1. **Smaller batch sizes**: use `UniConfig.execution_batch_size` (query execution) or `BulkWriter.batch_size()` (bulk ingest)
2. **Smaller caches**: Reduce `UniConfig.cache_size`, and cap the storage engine's caches with `lance_metadata_cache_bytes` / `lance_index_cache_bytes` (see [Storage Engine (Lance) Caches](#storage-engine-lance-caches))
3. **Stream large results**: Read them through a cursor (below), not page by page: each `SKIP`/`LIMIT` page runs the query again and builds the rows it skips
4. **Avoid large intermediates**: Filter early

A cursor runs the query once and hands out its rows as they are produced, so the result is never in memory as a whole:

```python
with session.query_with("MATCH (p:Paper) RETURN p.title AS title").cursor() as cursor:
    for row in cursor:
        print(row["title"])
```

```rust
let mut cursor = session
    .query_with("MATCH (p:Paper) RETURN p.title AS title")
    .cursor()
    .await?;
while let Some(batch) = cursor.next_batch().await {
    for row in batch? {
        println!("{:?}", row);
    }
}
```

An `ORDER BY` without `LIMIT` has to see every row before the first one comes out.

### Memory Profile

`db.metrics()` reports what each component holds, in bytes:

| Field | Component |
|---|---|
| `l0_estimated_size_bytes` | Writes that are not flushed yet |
| `adjacency_cache_bytes`, `adjacency_overlay_bytes`, `adjacency_shadow_bytes` | Traversal structures |
| `property_cache_bytes` | Property cache |
| `storage_metadata_cache_bytes`, `storage_index_cache_bytes` | Storage engine caches |

```python
metrics = db.metrics()
print(metrics.l0_estimated_size_bytes, metrics.adjacency_cache_bytes, metrics.property_cache_bytes)
```

What one query reserves is the `peak_memory_bytes` of its profile. For the memory of the whole process use the tools of the operating system.

---

## I/O Optimization

### Cloud Storage Configuration

Uni supports multiple cloud storage backends with automatic credential resolution:

```rust
use uni_db::{CloudStorageConfig, Uni};

// Amazon S3
let cfg = CloudStorageConfig::S3 {
    bucket: "my-bucket".to_string(),
    region: Some("us-east-1".to_string()),
    endpoint: None,
    access_key_id: None,
    secret_access_key: None,
    session_token: None,
    virtual_hosted_style: true,
};

let db = Uni::open("./local-wal")
    .hybrid("s3://my-bucket/graph-data")
    .cloud_storage(cfg)
    .build()
    .await?;

// Google Cloud Storage
let cfg = CloudStorageConfig::Gcs {
    bucket: "my-gcs-bucket".to_string(),
    service_account_path: None,
    service_account_key: None,
};

let db = Uni::open("./local-wal")
    .hybrid("gs://my-gcs-bucket/graph-data")
    .cloud_storage(cfg)
    .build()
    .await?;

// S3-compatible (MinIO, LocalStack)
let cfg = CloudStorageConfig::S3 {
    bucket: "my-bucket".to_string(),
    region: Some("us-east-1".to_string()),
    endpoint: Some("http://localhost:9000".to_string()),
    access_key_id: Some("minioadmin".to_string()),
    secret_access_key: Some("minioadmin".to_string()),
    session_token: None,
    virtual_hosted_style: false,
};

let db = Uni::open("./local-wal")
    .hybrid("s3://my-bucket/graph-data")
    .cloud_storage(cfg)
    .build()
    .await?;
```

### Hybrid Mode for Write Latency

Hybrid mode keeps commits in a local WAL, so they don't wait on the object store. They reach the object store at the next flush:

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                    HYBRID MODE PERFORMANCE                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Operation          Local-Only    Cloud-Only    Hybrid Mode               │
│   ─────────────────────────────────────────────────────────────────────────│
│   Single write       ~50µs         ~100ms        ~50µs (local L0)          │
│   Point read (cold)  ~3ms          ~100ms        ~100ms (first access)     │
│   Point read (warm)  ~3ms          ~3ms          ~3ms (cached)             │
│   Durability         Local disk    Cloud         Cloud (after flush)       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

**Best Practice:** Use hybrid mode when:
- Write latency matters (< 1ms)
- Data must ultimately reside in cloud storage
- You have local SSD for the write cache
- One host writes the store at a time, and losing that host's disk may cost the commits since the last flush. The flush interval bounds that window; a successful `shutdown()` closes it.

### Auto-Flush Tuning for Cloud

Tune L1 flush frequency for request cost and checkpoint latency. With WAL enabled, commits are durable before the L1 flush:

| Cloud Provider | Recommended Interval | Rationale |
|----------------|---------------------|-----------|
| S3 | 5-30s | Balance PUT request costs |
| GCS | 5-30s | Similar to S3 |
| Azure Blob | 5-30s | Similar to S3 |
| Local SSD | 1-5s | No request charge; reduce L0 backlog |

```rust
use std::time::Duration;
use uni_db::{Uni, UniConfig};

// Cost-optimized for cloud (fewer API calls)
let mut config = UniConfig::default();
config.auto_flush_threshold = 50_000;
config.auto_flush_interval = Some(Duration::from_secs(30));
config.auto_flush_min_mutations = 100;

let db = Uni::open("./local-wal")
    .hybrid("s3://my-bucket/data") // configured from the environment
    .config(config)
    .build()
    .await?;
```

### Read-Ahead

Read-ahead and prefetch settings are not exposed yet. For sequential scans, rely on OS/file-system caching and keep datasets on local SSDs when possible.

---

## Benchmarking

### Built-in Benchmarks

```bash
# Run all benchmarks
cargo bench

# Run specific benchmark
cargo bench -- vector_search

# Save baseline
cargo bench -- --save-baseline main

# Compare to baseline
cargo bench -- --baseline main
```

### Custom Benchmarks

A Criterion bench drives the public API from a Tokio runtime. Build the graph once, outside the timed closure:

```rust
use criterion::{criterion_group, criterion_main, Criterion};
use tokio::runtime::Runtime;
use uni_db::Uni;

fn benchmark_traversal(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let db = rt.block_on(async {
        let db = Uni::temporary().build().await.unwrap();
        let session = db.session();
        let tx = session.tx().await.unwrap();
        tx.execute(
            "UNWIND range(1, 1000) AS i
             CREATE (:Paper {id: i})-[:CITES]->(:Paper {id: i + 1000})",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        db
    });
    let session = db.session();

    c.bench_function("1-hop traversal", |b| {
        b.iter(|| {
            rt.block_on(session.query("MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)"))
                .unwrap()
        })
    });
}

criterion_group!(benches, benchmark_traversal);
criterion_main!(benches);
```

---

## Performance Checklist

Before deploying to production:

- [ ] Indexes created for filter properties
- [ ] Vector indexes tuned for recall/latency trade-off
- [ ] Batch sizes tuned for workload
- [ ] Cache sizes appropriate for working set
- [ ] Queries use pushable predicates where possible
- [ ] LIMIT applied early in query patterns
- [ ] Variable-length patterns return DISTINCT endpoints unless paths (or their count) are genuinely needed
- [ ] Variable-length patterns carry an explicit upper hop bound
- [ ] Only needed properties projected
- [ ] Memory limits configured
- [ ] I/O timeouts set for remote storage (`UniConfig::object_store`: `connect_timeout`, `read_timeout`, `write_timeout`, `max_retries`; see [Configuration](../reference/configuration.md))
- [ ] Backups taken and a restore tried ([Operations](operations.md))
- [ ] Monitoring enabled for cache hit rates

---

## Next Steps

- [Architecture](../concepts/architecture.md) — Understand system internals
- [Vectorized Execution](../internals/vectorized-execution.md) — Batch processing details
- [Storage Engine](../internals/storage-engine.md) — Storage layer optimization
- [Benchmarks](../internals/benchmarks.md) — Performance metrics
