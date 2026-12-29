# Troubleshooting Guide

Common problems, the messages they come with, and what to do. [Errors](errors.md) lists
every error with its Python class and whether it is worth a retry.

<!-- doc-run: cypher -->
<!-- doc-run: setup
import uni_db

db = uni_db.Uni.in_memory()
(
    db.schema()
    .label("Paper")
    .property_nullable("title", "string")
    .property_nullable("venue", "string")
    .property_nullable("year", "int32")
    .property_nullable("embedding", "vector:768")
    .index("year", "btree")
    .index("title", "fulltext")
    .done()
    .edge_type("CITES", ["Paper"], ["Paper"])
    .done()
    .apply()
)
with db.session().tx() as tx:
    tx.execute("CREATE VECTOR INDEX paper_embeddings FOR (p:Paper) ON p.embedding OPTIONS {type: 'flat'}")
    tx.execute(
        "CREATE (:Paper {title: 'Attention', venue: 'NeurIPS', year: 2023})"
        "-[:CITES]->(:Paper {title: 'My Paper', venue: 'ICML', year: 2017})"
    )
    tx.commit()
-->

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
error: package `uni-db` cannot be built because it requires rustc 1.97 or newer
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

#### Cannot Open the Store

`Uni::open` and `uni query --path` create a store where there is none, so a mistyped
path gives an empty database, not an error. `Uni::open_existing` refuses one:

**Symptom:**
```
Database not found: ./storage
```

**Solution:** Check the path. A store is a directory that holds `catalog/` and `storage/`.

**Symptom:**
```
The store at ./storage is open for writing elsewhere (pid 4711 on myhost). Close that handle, open this one read-only, or wait for its lease to expire.
```

**Solution:** One handle can write at a time. Close the other one, or open this one
read-only:

```rust
let db = Uni::open("./storage").read_only().build().await?;
```

#### Damaged Files

**Symptom:** The open fails and names a file, for example:
```
`catalog/latest` names the manifest `catalog/manifests/20ff20d7-….json`, which cannot be loaded. … Restore the store's files from a backup; the reason: the store's file `catalog/manifests/20ff20d7-….json` is damaged: …
```

**Solution:** Restore the store from a backup
([Restore a backup](../guides/operations.md#restore-a-backup-into-service)). Restoring a
snapshot does not help: it needs a store that opens, and a snapshot is kept in the same
files. Do not delete the named file. The database does not fall back to an older state by
itself, since commits would then be missing without a sign; the message lists the
manifests that can still be read.

Without a backup, build the store again from its source data.

#### Out of Disk Space

**Symptom:** An `Io` or `Storage` error that ends in `No space left on device`.

**Solution:**
```bash
# Check disk usage
df -h ./storage

# Remove what later writes replaced. A compaction needs free space to work in
uni query "CALL uni.admin.compact()" --path ./storage
```

If that is not enough, move the store to a larger disk as described next.

#### Moving a Store

Close every handle, then move the directory. **A fork finds the files it inherited at the
path the store had when the fork was made**, so leave a symbolic link there:

```bash
mv /srv/data/storage /larger-disk/storage
ln -s /larger-disk/storage /srv/data/storage
```

Without the link the main graph reads as before, but reading a fork fails:

**Symptom:**
```
Fork 'f1' is moved (tables edges, vertices, …): the directory it was made in does not exist. The store was moved or renamed: move it back, or leave a symbolic link at its old path
```

**Solution:** Add the link now; that repairs the forks. `uni fork check --path <store>`,
`Uni::check_forks` or `db.check_forks()` in Python say `sound` afterwards. If the old path
cannot be kept, promote what you need from the forks and drop them *before* the move. See
[Moving a store that has forks](../guides/operations.md#moving-a-store-that-has-forks).

---

### Query Issues

#### Parse Errors

**Symptom:**
```
Parse error: UnexpectedSyntax:  --> 1:36
  |
1 | MATCH (p:Paper) WHERE p.title = My Paper RETURN p
  |                                    ^---
```

`1:36` is the line and column at which the statement stops making sense. The mistake is
there or just before it.

**Common Causes:**

1. **Missing quotes around strings:**
   <!-- doc-check: skip reason="deliberate wrong-way example: the first line is the syntax error being explained" -->
   <!-- doc-run: skip reason="deliberate wrong-way example" -->
   ```cypher
   // Wrong
   MATCH (p:Paper) WHERE p.title = My Paper RETURN p

   // Correct
   MATCH (p:Paper) WHERE p.title = 'My Paper' RETURN p
   ```

2. **Wrong comparison operator:**
   <!-- doc-check: skip reason="deliberate wrong-way example: the first line is the syntax error being explained" -->
   <!-- doc-run: skip reason="deliberate wrong-way example" -->
   ```cypher
   // Wrong (SQL style)
   MATCH (p:Paper) WHERE p.year == 2023 RETURN p

   // Correct (Cypher style)
   MATCH (p:Paper) WHERE p.year = 2023 RETURN p
   ```

3. **A statement that returns and writes nothing:**
   <!-- doc-check: skip reason="deliberate wrong-way example: a MATCH alone is refused" -->
   <!-- doc-run: skip reason="deliberate wrong-way example: a MATCH alone is refused" -->
   ```cypher
   // Wrong
   MATCH (a)-[r]->(b)

   // Correct
   MATCH (a)-[r]->(b) RETURN a, b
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

**Symptom:** A property you expect is `null` in every row.

**Solution:** Reading a property that does not exist is no error, it gives `null`. Compare
the spelling with the properties the label has:

```bash
uni query "CALL uni.schema.labelInfo('Paper')" --path ./storage

# Declare it if it is missing
uni query "ALTER LABEL Paper ADD PROPERTY citations INT32" --path ./storage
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
Query exceeded memory limit of 1073741824 bytes: Resources exhausted: Failed to allocate additional …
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

2. **Dimension mismatch:** this is an error, not a poor result: a query vector whose length differs from the declared column dimension fails with `vector dimension mismatch: query vector has 2 dimensions but 'Paper.embedding' is declared VECTOR(768)`, and a write of a wrong length with a `Type` error.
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
   If you need a different **distance metric**, drop and recreate the index with `OPTIONS { metric: ... }` (`cosine` is the default; `l2`, `dot` and `l1` are also accepted), or through the Rust/Python schema builders. An index cannot use `hamming` or `jaccard`; `VECTOR_DISTANCE(a, b, 'hamming')` computes them row by row:
   ```cypher
   DROP INDEX paper_embeddings
   ```
   ```cypher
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

**Symptom:** `CREATE INDEX` returns an error of the build, or `SHOW INDEXES` shows a
`state` other than `ONLINE`. Queries still answer correctly: they read the rows instead.

**Solutions:**

1. **Use `ivf_pq` or `flat` instead of HNSW if memory is short:**
   ```cypher
   DROP INDEX paper_embeddings
   ```
   ```cypher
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

#### Missing Fields

**Symptom:**
```
Missing vid
```
or `Missing src_vid`, `Missing dst_vid`.

**Solution:** A record has no such field, or it is not a non-negative integer. Every line
of the papers file needs `vid`, `title`, `year` and `citation_count`, and may have
`embedding`. Every line of the citations file needs `src_vid` and `dst_vid`, which are
`vid`s of papers.

#### Embeddings of Another Length

The importer declares `embedding` as `VECTOR(768)` and stops at an embedding of another
length. For other data declare your own schema and load it with the
[bulk writer](../guides/data-ingestion.md).

---

### Performance Issues

#### Slow Traversals

**Symptom:** Graph traversals take >100ms.

**Diagnosis:**
```bash
uni query "PROFILE MATCH (p:Paper)-[:CITES]->(c) RETURN COUNT(c)" --path ./storage
```
[Query Profiling](#query-profiling) shows how to get the time of each operator.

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
`Timeout` or a `MemoryLimitExceeded` error, while the same pattern returning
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

**Diagnosis:** Use OS-level tools (`top`, `htop`) and the peak memory of a
[profile](#query-profiling).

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
| `ReadOnly` | Write attempted on a read-only handle, or a writing statement in `query` | Open for writing; run writes in a transaction |
| `Storage` | A stored file is damaged or cannot be written | Read the message: it names the file |
| `Io` | OS I/O error (e.g., disk full) | Fix disk/permissions |
| `NotFound` | `open_existing` found no database | Fix the path |

### Write Conflicts

The first five apply nothing and are worth a retry of the whole transaction
([Retrying](errors.md#retrying)).

| Error | Cause | Solution |
|-------|-------|----------|
| `SerializationConflict` (Python `UniTransactionConflictError`) | Another transaction changed what this one read or wrote | Retry |
| `ConstraintConflict` | Another transaction committed the same unique key first | Retry; it then finds the other row |
| `LockTimeout` | A `FOR UPDATE` lock was held by another transaction for too long | Retry; keep transactions short |
| `CommitTimeout` | The commit waited too long for its turn | Retry; fewer writers at a time |
| `StoreRestored` | A snapshot was restored, or a property renamed or dropped, while the transaction ran | Retry |
| `TransactionRollbackOnly` | An earlier statement of the transaction failed | Roll back and start again |

### Fork Errors

| Error | Cause | Solution |
|-------|-------|----------|
| `ForkDamaged` | Files the fork reads are not there | [Moving a Store](#moving-a-store) if the state is `moved`; otherwise restore the files |
| `ForkTagged` | A tagged fork cannot be dropped | `untag_fork`, then drop |
| `ForkInUse`, `ForkInflightTx` | A session or transaction uses the fork | End it, then drop |
| `ForkHasChildren` | Forks were made from this one | Drop them first, or `drop_fork_cascade` |

### Query / Schema Errors

| Error | Cause | Solution |
|-------|-------|----------|
| `Parse` | Invalid Cypher | Fix the statement at the place the message shows |
| `ParameterMissing` | The statement uses a parameter without a value | Pass it |
| `Schema` | Invalid schema definition | Fix schema input |
| `LabelNotFound` | Label not in schema | Check the spelling or create the label |
| `EdgeTypeNotFound` | Edge type not in schema | Check the spelling or create the edge type |
| `Type` | Incompatible types (e.g., a vector of another length) | Fix query or data types |
| `InvalidArgument` | Unknown or invalid argument or option | Fix the one the message names |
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

On the command line, `PROFILE` before a statement prints its rows, the plan, the total time
and the peak memory:

```bash
uni query "PROFILE MATCH (p:Paper) WHERE p.year > 2020 RETURN COUNT(p)" --path ./storage
```

`PROFILE` is a word of the command line, not of the language. For the time and rows of
each operator use the API:

=== "Rust"
    ```rust
    let (rows, profile) = session
        .query_with("MATCH (p:Paper) WHERE p.year > 2020 RETURN count(p)")
        .profile()
        .await?;
    for operator in &profile.runtime_stats {
        println!("{} {:?} {:?}", operator.operator, operator.actual_rows, operator.time_ms);
    }
    ```

=== "Python"
    ```python
    session = db.session()
    rows, profile = session.query_with(
        "MATCH (p:Paper) WHERE p.year > 2020 RETURN count(p)"
    ).profile()
    for operator in profile.operators:
        print(operator)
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
