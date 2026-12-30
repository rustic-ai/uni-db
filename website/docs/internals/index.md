# Internals

Deep dive into Uni's implementation details.

<div class="feature-grid">

<div class="feature-card">

### [Vectorized Execution](vectorized-execution.md)
Batch processing, Arrow integration, and SIMD-accelerated operations.

</div>

<div class="feature-card">

### [Storage Engine](storage-engine.md)
Lance integration, LSM design, and the L0/L1/L2 layer architecture.

</div>

<div class="feature-card">

### [Query Planning](query-planning.md)
Planner internals, predicate placement, and physical plan generation.

</div>

<div class="feature-card">

### [Query Rewriting](query-rewriting.md)
Function-to-predicate transformations and rewrite rules.

</div>

<div class="feature-card">

### [Benchmarks](benchmarks.md)
Performance measurements, methodology, and comparison data.

</div>

<div class="feature-card">

### [Locy Architecture](locy/architecture.md)
Compiler/runtime integration for rule-based reasoning, native execution, and TCK coverage.

</div>

</div>

## Implementation Overview

Uni's internals are organized into four major subsystems:

### Query Processing

1. **Parser** — Cypher syntax to AST (a pest PEG grammar: `crates/uni-cypher/src/grammar/cypher.pest`)
2. **Rewriter** — Function-to-predicate transformations (compile-time)
3. **Planner** — Logical plan, then a DataFusion physical plan
4. **Executor** — Vectorized physical operators

### Runtime

1. **L0 Buffer** — In-memory SimpleGraph graph for mutations
2. **CSR Cache** — Compressed adjacency for O(1) traversal
3. **Property Manager** — Lazy loading from Lance

### Storage

1. **Lance Datasets** — Columnar storage with versioning
2. **WAL** — Write-ahead log for durability
3. **Indexes** — Vector (HNSW/IVF_PQ), scalar (BTree, Hash, Bitmap)

### Object Store

1. **object_store** crate for S3/GCS/Azure/local
2. **Local caching** for frequently accessed data
3. **Manifest files** for snapshot isolation

## Key Design Decisions

| Decision | Rationale |
|----------|-----------|
| Vectorized execution | One operator call per batch, loops over typed columns |
| Lance for storage | Native vector indexes + versioning |
| SimpleGraph for in-memory | Fast graph algorithms in Rust |
| Commit-time serialization | Private L0 buffers per transaction, lock only at commit |
| Query rewriting | Functions become ordinary comparisons |

## More in the Black Book

[The Uni Black Book](https://github.com/rustic-ai/uni-db/blob/main/docs/UNI_BLACK_BOOK.md) is the full internals reference. It covers what has no page here:

- [Transactions, sessions and concurrency](https://github.com/rustic-ai/uni-db/blob/main/docs/UNI_BLACK_BOOK.md#part-xi-transactions-sessions--concurrency): commit, conflict detection, row locks
- [Forks](https://github.com/rustic-ai/uni-db/blob/main/docs/UNI_BLACK_BOOK.md#part-xvi-forks): branches, diff and promote
- [Plugin framework](https://github.com/rustic-ai/uni-db/blob/main/docs/UNI_BLACK_BOOK.md#part-xvii-plugin-framework): registry, loaders, capabilities

## Next Steps

Start with [Vectorized Execution](vectorized-execution.md) to understand how queries are processed.
