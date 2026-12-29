# Troubleshooting Guide

This guide covers common issues, error messages, and their solutions when working with Uni.

## Quick Diagnostics

```bash
# Check database info
uni query "SHOW DATABASE" --path ./storage

# Check schema
uni query "CALL uni.schema.labels() YIELD label RETURN label" --path ./storage

# Basic stats
uni query "SHOW STATISTICS" --path ./storage

# View recent logs
RUST_LOG=uni_db=debug,uni_store=debug,uni_query=debug uni query "RETURN 1" --path ./storage 2>&1 | tail -50
```

---

## Common Issues

### Installation Problems

#### Rust Version Incompatible

**Symptom:**
```
error: package `uni-db v0.1.0` cannot be built because it requires rustc 1.97 or newer
```

**Solution:**
```bash
# Update Rust
rustup update stable

# Verify version
rustc --version  # Should be 1.97+
```

#### Missing System Dependencies

**Symptom:**
```
error: failed to run custom build command for `openssl-sys`
```

**Solution:**
```bash
# Ubuntu/Debian
sudo apt install pkg-config libssl-dev

# macOS
brew install openssl
export OPENSSL_DIR=$(brew --prefix openssl)

# Fedora
sudo dnf install openssl-devel
```

#### Build Fails with SIMD Errors

**Symptom:**
```
error: unknown feature 'avx2'
```

**Solution:**
```bash
# Specify the target CPU
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

---

### Storage Issues

#### Cannot Open Storage

**Symptom:**
```
Error: Failed to open storage at ./storage: No such file or directory
```

**Solution:**
```bash
# Check path exists
ls -la ./storage

# Create storage (embedded mode)
uni query "RETURN 1" --path ./storage
```

```rust
// Or create programmatically
let db = Uni::open("./storage").build().await?;
```

#### Corrupted Storage

**Symptom:**
```
Error: Invalid manifest at version 42: CRC mismatch
```

**Solution:**
```bash
# Restore from snapshot (recommended)
uni snapshot --path ./storage list
uni snapshot --path ./storage restore <snapshot_id>

# Or via Cypher
uni query "CALL uni.admin.snapshot.list()" --path ./storage
uni query "CALL uni.admin.snapshot.restore('<snapshot_id>')" --path ./storage

# If no snapshot exists, re-import or rebuild the database
```

#### Out of Disk Space

**Symptom:**
```
Error: Failed to write to storage: No space left on device
```

**Solution:**
```bash
# Check disk usage
df -h ./storage

# Compact storage
uni query "CALL uni.admin.compact()" --path ./storage

# Move storage to a larger disk (stop any running processes first)
mv ./storage /larger-disk/storage
```

---

### Query Issues

#### Parse Errors

**Symptom:**
```
Error: Parse error at line 1, column 15: unexpected token
```

**Common Causes:**

1. **Missing quotes around strings:**
   <!-- doc-check: skip reason="deliberate wrong-way example: the first line is the syntax error being explained" -->
   ```cypher
   // Wrong
   MATCH (p:Paper) WHERE p.title = My Paper RETURN p

   // Correct
   MATCH (p:Paper) WHERE p.title = 'My Paper' RETURN p
   ```

2. **Wrong comparison operator:**
   <!-- doc-check: skip reason="deliberate wrong-way example: the first line is the syntax error being explained" -->
   ```cypher
   // Wrong (SQL style)
   MATCH (p:Paper) WHERE p.year == 2023 RETURN p

   // Correct (Cypher style)
   MATCH (p:Paper) WHERE p.year = 2023 RETURN p
   ```

3. **Missing relationship direction:**
   ```cypher
   // Wrong
   MATCH (a)-[r]-(b)  // Ambiguous in some contexts

   // Better (explicit direction)
   MATCH (a)-[r]->(b)
   ```

#### Semantic Errors

**Symptom:**
```
Label 'paper' not found in schema; did you mean `Paper`?
```

**Solution:**
```bash
# List available labels
uni query "CALL uni.schema.labels() YIELD label RETURN label" --path ./storage

# Check spelling/case
# Labels and relationship types are case-sensitive: Paper != paper
```

A read of an unknown name is no error. It returns what is stored under that name,
often nothing, and warns when a known name differs only in case:
`result.warnings` holds ``There is no label `paper`; did you mean `Paper`?`` (code
`name_in_other_case` in Python, `QueryWarning::NameInOtherCase` in Rust).

**Symptom:**
```
Property 'year' not found on node with label 'Paper'
```

**Solution:**
```bash
# List properties for label
uni query "CALL uni.schema.labelInfo('Paper')" --path ./storage

# Add property to schema if needed
uni query "ALTER LABEL Paper ADD PROPERTY year INT32" --path ./storage
```

#### Query Timeout

**Symptom:**
```
Operation timed out after 30000ms
```

**Solutions:**

1. **Add LIMIT:**
   ```cypher
   MATCH (p:Paper)-[:CITES]->(cited)
   RETURN p.title, cited.title
   LIMIT 1000  // Add limit
   ```

2. **Add filters:**
   ```cypher
   MATCH (p:Paper)-[:CITES]->(cited)
   WHERE p.year > 2020  // Filter early
   RETURN p.title, cited.title
   ```

3. **Increase timeout:**
   The default `query_timeout` is 30 seconds.

   ```rust
   use std::time::Duration;
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.query_timeout = Duration::from_secs(600);  // 10 minutes
   ```

4. **Check query plan:**
   ```bash
   uni query "EXPLAIN MATCH (p:Paper)..." --path ./storage
   # Look for missing indexes
   ```

#### Out of Memory

**Symptom:**
```
Error: Query execution failed: Out of memory
```

**Solutions:**

1. **Reduce result size:**
   ```cypher
   MATCH (p:Paper)
   RETURN p.title  // Only needed columns
   LIMIT 10000     // Reasonable limit
   ```

2. **Stream results:**
   ```rust
   let mut cursor = session.query_with(query).cursor().await?;
   while let Some(batch) = cursor.next_batch().await {
       for row in batch? {
           // Process a page of rows at a time
       }
   }
   ```

3. **Increase memory limit:**
   ```rust
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.max_query_memory = 8 * 1024 * 1024 * 1024;  // 8 GB
   ```

4. **Reduce batch size:**
   ```rust
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.execution_batch_size = Some(1024);  // Smaller engine batches (default 8192)
   ```

---

### Index Issues

#### Vector Search Returns Poor Results

**Symptom:** Results are not semantically similar to the query.

**Causes and Solutions:**

1. **Embedding model mismatch:** Ensure the same embedding model is used for indexing and querying.
   - Auto-embedding routes through any provider in the catalog. `local/candle` (BERT-style) and `local/onnx` (FastEmbed-compatible alias strings via the unified ONNX Embed task) are the two local backends. Remote APIs (OpenAI, Gemini, Vertex, Voyage, Cohere) are supported through their respective `provider-*` features.

2. **Dimension mismatch:** since 2.5.0 this surfaces as an error, not as poor results — a query vector whose length differs from the declared column dimension fails with "vector dimension mismatch" (previously it silently returned 0 rows), and wrong-length writes fail with a `TypeError`.
   ```bash
   # Check schema dimensions
   uni query "CALL uni.schema.labelInfo('Paper')" --path ./storage
   ```
   ```rust
   // Ensure query vector matches
   assert_eq!(query_vec.len(), 768);
   ```

3. **Index mismatch or missing index:**
   ```bash
   # Check indexes
   uni query "SHOW INDEXES" --path ./storage
   # or
   uni query "CALL uni.schema.indexes()" --path ./storage
   ```
   If you need a different **distance metric**, drop and recreate the index with `OPTIONS { metric: ... }` (`cosine` is the default; `l2`, `dot`, `l1`, `hamming` and `jaccard` are also accepted), or through the Rust/Python schema builders:
   ```cypher
   DROP INDEX paper_embeddings
   CREATE VECTOR INDEX paper_embeddings FOR (p:Paper) ON p.embedding
   OPTIONS { type: 'hnsw_sq', metric: 'l2' }
   ```

#### Index Not Being Used

**Symptom:** Query is slow despite having an index.

**Diagnosis:**
```bash
uni query "EXPLAIN MATCH (p:Paper) WHERE p.year > 2020 RETURN p" --path ./storage
```

**Common Causes:**

1. **Function on indexed column:**
   ```cypher
   // Index NOT used (function applied to column)
   MATCH (p:Paper) WHERE LOWER(p.venue) = 'neurips' RETURN p

   // Index used
   MATCH (p:Paper) WHERE p.venue = 'NeurIPS' RETURN p
   ```

2. **OR conditions:**
   ```cypher
   // May not use index efficiently
   MATCH (p:Paper) WHERE p.year > 2020 OR p.venue = 'NeurIPS' RETURN p

   // Alternative: one branch per condition, combined with UNION
   MATCH (p:Paper) WHERE p.year > 2020 RETURN p
   UNION
   MATCH (p:Paper) WHERE p.venue = 'NeurIPS' RETURN p
   ```

3. **Leading wildcard:**
   ```cypher
   // Cannot use index
   MATCH (p:Paper) WHERE p.title CONTAINS 'attention' RETURN p

   // Can use full-text index (if available)
   CALL uni.fts.query('Paper', 'title', 'attention', 10)
   YIELD node, score
   RETURN node.title, score
   ```

4. **Low selectivity:**
   ```cypher
   // If 80% of data matches, full scan may be faster
   MATCH (p:Paper) WHERE p.year > 2000 RETURN p
   ```

#### `CREATE INDEX` Is Refused

**Symptom:** `CREATE INDEX` fails naming the property and another index kind, or saying an index of that name already exists.

**Causes and Solutions:**

1. **The type takes another kind of index.** A scalar index on a `LIST<STRING>`, `VECTOR`, whole `MAP` or whole `JSON` column is refused with the index that fits (`CREATE INVERTED INDEX`, `CREATE VECTOR INDEX`, an index on `n.m.<key>`, `CREATE JSON FULLTEXT INDEX`). `DURATION` and other lists take no index; queries on them scan. See [Indexing — Property Types](../concepts/indexing.md#property-types).
2. **The name is taken.** An index name names one index. Drop the existing one (`DROP INDEX name`) or choose another name. Re-running the same declaration is not an error.
3. **An index recorded `Failed` by an earlier release** on a `DATETIME`, `TIME`, `BTIC` or point property is built at the next writable open; no action is needed.

#### Index Build Fails

**Symptom:**
```
Error: Failed to build vector index: out of memory
```

**Solutions:**

1. **Use IVF_PQ or Flat instead of HNSW:**
   ```cypher
   // The indexed property is declared as VECTOR(N)
   CREATE LABEL Paper (title STRING, embedding VECTOR(768))

   CREATE VECTOR INDEX paper_embeddings
   FOR (p:Paper) ON p.embedding
   OPTIONS { type: 'ivf_pq' }  // Less memory
   ```

2. **Build asynchronously after bulk load:**
   ```rust
   let _task_id = db.indexes().rebuild("Paper", true).await?;
   ```
   Or use `bulk_writer().async_indexes(true)`.

---

### Import Issues (CLI)

The CLI importer expects the **Semantic Scholar demo format** (`vid`, `src_vid`, `dst_vid`).

#### Missing Required Fields

**Symptom:**
```
Error: Missing vid/src_vid/dst_vid
```

**Solution:** Ensure your JSONL includes:
- Papers: `vid`, `title`, `year`, `citation_count`, `embedding`
- Citations: `src_vid`, `dst_vid`

#### Invalid VID References

**Symptom:**
```
Error: Missing src_vid or dst_vid
```

**Solution:** Ensure citations reference existing paper VIDs.

#### Embedding Dimension Mismatch

**Symptom:**
```
Error: Vector dimension mismatch: expected 768, got 384
```

**Solution:**
```bash
# Check schema
uni query "CALL uni.schema.labelInfo('Paper')" --path ./storage
```
If you need a different dimension, create a new label/property and re-import.

---

### Performance Issues

#### Slow Traversals

**Symptom:** Graph traversals take >100ms.

**Diagnosis:**
```bash
uni query "PROFILE MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)" --path ./storage
```

**Solutions:**

1. **Warm the adjacency cache:**
   ```cypher
   // Run a small traversal once to warm cache
   MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)
   ```

2. **Increase cache size:**
   ```rust
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.cache_size = 2_000_000_000; // bytes
   ```

3. **Add LIMIT to multi-hop:**
   ```cypher
   MATCH (p:Paper)-[:CITES*1..3]->(end)
   RETURN DISTINCT end
   LIMIT 1000
   ```

4. **Stop asking for whole paths.** A variable-length pattern only expands
   individual paths when the query binds one. Returning endpoints skips that
   work entirely, and on a graph with cycles the difference is not marginal —
   the number of distinct paths grows combinatorially with the hop bound while
   the underlying search does not.

   ```cypher
   // Expensive: every distinct path is built
   MATCH p = (a:Paper)-[:CITES*1..6]->(b) RETURN p

   // Cheap: same search, no path expansion
   MATCH (a:Paper)-[:CITES*1..6]->(b) RETURN DISTINCT b
   ```

   If you want *one* path rather than all of them, use `shortestPath`, which
   stops at the first one it finds.

#### A Path Query Times Out or Exhausts Memory

**Symptom:** `MATCH p = (a)-[:R*]->(b) RETURN p` (or `count(p)`) fails with a
timeout or a `ResourcesExhausted` error, while the same pattern returning
endpoints succeeds.

**Cause:** This is path *expansion*, not the graph search. Over a cyclic graph
the set of distinct paths is combinatorial, so the query is asking for an
unbounded amount of work. The error names whichever declared limit stopped it.

**Solutions, in order of effectiveness:**

1. **Return endpoints instead of `p`** — see above. Usually this is the whole fix.
2. **Add a `LIMIT`.** It stops the expansion rather than trimming its output, so
   a small limit costs a small amount of work. Note the floor: the graph search
   still runs in full, and the limit applies a batch (8192 rows) at a time, so
   any limit up to 8192 costs the same.
3. **Write an upper hop bound** — `[*1..6]` rather than `[*]`. Remember an
   omitted bound means 100, not infinity.
4. **Raise the ceiling** only once the above are exhausted:
   `query_with(...).max_memory(...)` / `.timeout(...)`.

**If rows come back with a warning** about a safety cap instead, that is a
different condition: the *search* was abandoned and the results are incomplete.
Narrow the pattern with a hop bound, a relationship type, or a label on the
target.

#### High Memory Usage

**Symptom:** Process using more memory than expected.

**Diagnosis:** Use OS-level tools (`top`, `htop`) and `PROFILE` output.

**Solutions:**

1. **Reduce cache sizes:**
   ```rust
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.cache_size = 500_000_000; // bytes
   ```

2. **Flush L0 more frequently:**
   ```rust
   use std::time::Duration;
   use uni_db::UniConfig;

   let mut config = UniConfig::default();
   config.auto_flush_threshold = 5_000;
   config.auto_flush_interval = Some(Duration::from_secs(2));
   ```

3. **Use streaming queries:**
   ```rust
   let mut cursor = session.query_with(query).cursor().await?;
   while let Some(batch) = cursor.next_batch().await {
       for _row in batch? {
           // Process results without loading all into memory
       }
   }
   ```

---

## Error Reference

### Storage / IO Errors

| Error | Cause | Solution |
|-------|-------|----------|
| `StoreLocked` | Another handle holds the store open for writing (an OS lock locally, a lease on an object store); the error names the holder | Close it, open this handle `read_only()`, or wait for its lease to lapse (`ttl` plus `clock_skew` after its last renewal: 35 s by default) |
| `WriterFenced` | This handle lost the store: its lease was taken over or could not be renewed, it was closed, it is read-only, or it met a table version another writer committed | Reopen; the WAL keeps this handle's unflushed commits |
| `StaleWal` | A hybrid store's local WAL belongs to an earlier writer (another host, or a copy of this directory, has opened the store since) | Open with `set_aside_stale_wal()` to move it to `wal_set_aside/`, or open on the host that wrote last |
| The first open after an upgrade to 7.0.2 takes longer | The open mends what earlier releases may have left wrong: rows of nodes under labels they no longer have, inverted and sparse indexes of a database that had forks, bulk-loaded nodes that promoting from a fork did not find | Nothing. It is done once, and logged. It is done again if an older release writes to the database in between |
| `label tables hold live rows that the table of all vertices does not explain` | That open found rows it could not judge and left them | Compare `MATCH (n:Label) RETURN count(n)` with `MATCH (n) WHERE 'Label' IN labels(n) RETURN count(n)`. If they differ, report it |
| `Internal`: `corrupt WAL segment '...' with N later segment(s) present` | A segment before the end of the log is damaged. (A damaged last segment is a write cut off by a crash; the open moves it to `wal_set_aside/` by itself) | Move the named file out of the log and keep it, then open. Commits are lost only if that segment held any that were acknowledged |
| `Internal`: `the store's file '...' is empty` or `is damaged` | A small file of the store was cut or emptied, by a power loss or a copy that broke off | Restore the named file from a backup. `_system/declared_plugins.json` can be removed instead if the database has no declared functions or triggers |
| `ReadOnly` | Write attempted on a read-only database | Open in write mode or avoid writes |
| `Storage` | Underlying storage failure | Check storage config/permissions |
| `Io` | OS I/O error (e.g., disk full) | Fix disk/permissions |
| `NotFound` | Database path does not exist | Create the DB or fix the path |

### Query / Schema Errors

| Error | Cause | Solution |
|-------|-------|----------|
| `Parse` | Invalid Cypher syntax | Fix query syntax |
| `Schema` | Invalid schema definition | Fix schema input |
| `LabelNotFound` | Label not in schema | Check schema or create label |
| `EdgeTypeNotFound` | Edge type not in schema | Check schema or create edge type |
| `PropertyNotFound` | Property not in schema | Check schema or fix query |
| `Type` | Incompatible types (e.g., vector dims mismatch) | Fix query or data types |
| `InvalidArgument` | Invalid procedure argument | Fix argument values |
| `IndexNotFound` | Index does not exist | Create index first |
| `Constraint` | Constraint violation | Fix data or drop constraint |
| `Timeout` | Query exceeded time limit | Optimize query or increase timeout |
| `MemoryLimitExceeded` | Memory limit exceeded | Reduce result size or increase limit |

---

## Debugging Tips

### Enable Verbose Logging

```bash
# Uni logs at debug level. Events are emitted under each crate's module
# path: uni_db (API), uni_store (storage), uni_query (planner/executor),
# uni_locy (Locy compiler)
RUST_LOG=uni_db=debug,uni_store=debug,uni_query=debug uni query "..." --path ./storage

# Specific module
RUST_LOG=uni_store::storage=trace,uni_query=debug uni query "..."

# Include Lance logs
RUST_LOG=uni_db=debug,uni_store=debug,uni_query=debug,lance=info uni query "..."
```

### Query Profiling

```bash
# Get execution profile
uni query "PROFILE MATCH (p:Paper) WHERE p.year > 2020 RETURN COUNT(p)" --path ./storage

# Output shows:
# - Time per operator
# - Rows processed
# - Index usage
# - Memory usage
```

### Storage Inspection

```bash
# List all datasets (vertices*.lance, edges.lance, deltas_*.lance, adjacency_*.lance)
ls -la <db>/storage/

# View on-disk schema
cat <db>/catalog/schema.json | jq .
```

### Memory Profiling

```bash
# Run with verbose logging
RUST_LOG=uni_db=debug,uni_store=debug,uni_query=debug uni query "..."

# Use heaptrack (Linux)
heaptrack uni query "..."
heaptrack_gui heaptrack.uni.*.gz
```

---

## Getting Help

### Resources

- **Documentation**: [https://rustic-ai.github.io/uni-db/](https://rustic-ai.github.io/uni-db/)
- **GitHub Issues**: [https://github.com/rustic-ai/uni-db/issues](https://github.com/rustic-ai/uni-db/issues)
- **Discussions**: [https://github.com/rustic-ai/uni-db/discussions](https://github.com/rustic-ai/uni-db/discussions)

### Reporting Bugs

When reporting issues, include:

1. **Uni version:** the `uni-db` entry of your `Cargo.lock` (`cargo tree -p uni-db --depth 0`), or for Python `python -c "import importlib.metadata as m; print(m.version('uni-db'))"`
2. **Rust version:** `rustc --version`
3. **OS and version**
4. **Minimal reproduction steps**
5. **Error messages (full output)**
6. **Query plan** (if query-related): `EXPLAIN ...`
7. **Storage stats**: `uni query "SHOW STATISTICS" --path ./storage`

---

## Next Steps

- [Configuration Reference](configuration.md) — All configuration options
- [Performance Tuning](../guides/performance-tuning.md) — Optimization strategies
- [Glossary](glossary.md) — Terminology reference
