# Configuration Reference

This document provides a comprehensive reference for all Uni configuration options, environment variables, and tuning parameters.


!!! note "Storage methods in Rust and Python"
    The Rust builder's `hybrid(remote_url)`, `cloud_storage(cfg)` and
    `storage_options(map)` are `hybrid(local_path, remote_url)`,
    `cloud_config(dict)` and `storage_options(dict)` on the Python builder.
    Python's `hybrid` repeats the local path, which must be the path the
    builder was opened at.


## Configuration Overview

**Current configuration model:** Configuration is currently applied **programmatically** via the Rust API (`UniConfig`) or the Python builder. Configuration files (`uni.toml`) and a general `UNI_*` environment-to-config mapping are **planned**; selected operational environment overrides already exist.

Uni can be configured through:
1. **Rust API** — `UniConfig` (available)
2. **Environment Variables** — Selected operational overrides are supported (`UNI_ASYNC_FLUSH` and `UNI_FLUSH_STREAM_TIMEOUT`; see [Environment Variables](#environment-variables)); a general `UNI_*` mapping is not implemented
3. **Configuration File** — Planned (`uni.toml` or JSON)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       CONFIGURATION HIERARCHY                                │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│   Defaults (Code)                                                           │
│       ↓ overridden by                                                       │
│   Configuration File (uni.toml) [planned]                                   │
│       ↓ overridden by                                                       │
│   Environment Variables (UNI_*) [planned]                                   │
│       ↓ overridden by                                                       │
│   Programmatic Config (Rust API)                                            │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Main Configuration

### UniConfig

```rust
pub struct UniConfig {
    /// Maximum adjacency cache size in bytes (default: 1GB)
    pub cache_size: usize,

    /// Partitions per query plan (DataFusion `target_partitions`)
    pub parallelism: usize,

    /// Rows per page a query cursor hands back (default: 1024)
    pub batch_size: usize,

    /// Rows per batch inside the query engine (default: `None`, i.e. 8192)
    pub execution_batch_size: Option<usize>,

    /// Maximum size of traversal frontier before pruning
    pub max_frontier_size: usize,

    /// Auto-flush threshold for L0 buffer (default: 10_000 mutations)
    pub auto_flush_threshold: usize,

    /// Auto-flush interval for L0 buffer (default: 5 seconds).
    /// Flush triggers if time elapsed AND mutation count >= auto_flush_min_mutations.
    /// Set to None to disable time-based flush.
    pub auto_flush_interval: Option<Duration>,

    /// Minimum mutations required before time-based flush triggers (default: 1).
    /// Prevents unnecessary flushes when there's minimal activity.
    pub auto_flush_min_mutations: usize,

    /// Enable write-ahead logging (default: true)
    pub wal_enabled: bool,

    /// Compaction configuration
    pub compaction: CompactionConfig,

    /// Write throttling configuration
    pub throttle: WriteThrottleConfig,


    /// File sandbox configuration for BACKUP/COPY commands
    pub file_sandbox: FileSandboxConfig,

    /// Default query execution timeout (default: 30s)
    pub query_timeout: Duration,

    /// Maximum time a commit waits for the writer's flush lock before failing
    /// with the retriable `CommitTimeout` (default: 5s). Only that wait is
    /// bounded; the commit's own work runs to completion.
    pub commit_timeout: Duration,

    /// Default maximum memory per query (default: 1GB)
    pub max_query_memory: usize,

    /// Backtracking steps one `=~` match may take (default: 10,000,000)
    pub regex_backtrack_limit: usize,

    /// Maximum transaction buffer memory in bytes (default: 1GB)
    pub max_transaction_memory: usize,

    /// Maximum rows allowed for in-memory compaction (default: 5M)
    pub max_compaction_rows: usize,


    /// Object store resilience configuration
    pub object_store: ObjectStoreConfig,

    /// Single-writer lease and lock timing (see "Writer lease" below).
    pub writer_lease: WriterLeaseConfig,

    /// Maximum iterations for recursive CTE evaluation (default: 1000)
    pub max_recursive_cte_iterations: usize,

    /// Neighbors a `~=` vector search returns when no LIMIT sizes it (default: 100)
    pub vector_knn_default_k: usize,

    /// Lance metadata cache capacity in bytes (default: None = Lance's 1 GiB)
    pub lance_metadata_cache_bytes: Option<usize>,

    /// Lance index cache capacity in bytes (default: None = Lance's 6 GiB)
    pub lance_index_cache_bytes: Option<usize>,

    /// Background index rebuild configuration
    pub index_rebuild: IndexRebuildConfig,

    /// When true, reject writes with undeclared labels or edge types (default: false).
    pub strict_schema: bool,

    /// Deprecated no-op (default: false); see the table below.
    #[deprecated]
    pub partial_lance_writes: bool,

    /// Defer per-row auto-embedding to the next L1 flush, where the whole
    /// batch is embedded in one model call (default: false).
    pub defer_embeddings: bool,

    /// Per-fork L1 fragment-count threshold above which a warning fires once
    /// per crossing during fork flush (default: 256).
    pub fork_fragment_warn_threshold: usize,

    /// Per-transaction VID/EID reservoir refill size (default: 16).
    pub tx_id_reservoir_batch: usize,

    /// Dispatch commit-path flushes via the async path (rotate L0, then
    /// stream + finalize on a background task). Defaults to `true` unless
    /// overridden by the `UNI_ASYNC_FLUSH` env var.
    pub async_flush_enabled: bool,

    /// Maximum number of L0→L1 flushes in flight simultaneously when
    /// `async_flush_enabled` is true (default: 2).
    pub max_pending_flushes: usize,

    /// Async flush stream's time without a table commit (default: 60s, at most
    /// 15x that in all; UNI_FLUSH_STREAM_TIMEOUT override).
    pub flush_stream_timeout: Duration,

    /// Maximum time without progress draining async flushes (default: 900s).
    pub flush_drain_timeout: Duration,

    /// How often a read-only handle looks for a newer published manifest
    /// (default `None`: every query for a local store, 1s for an object
    /// store; zero checks at every query).
    pub read_cut_refresh: Option<Duration>,

    /// Commit stream broadcast capacity (default: 256).
    pub commit_channel_capacity: usize,

    /// Eventual-consistency trigger coalescing window (default: 1s).
    pub ec_flush_interval: Duration,

    /// Rows triggering early coalesced fire (default: 10_000).
    pub ec_flush_threshold: usize,

    /// How property reads treat a stored CRDT that fails to decode or
    /// validate (default: Strict, a typed error). Lenient quarantines it:
    /// logged and returned unchanged. Writes always reject an invalid CRDT.
    pub crdt_decode_mode: CrdtDecodeMode,

    /// Ceilings on one call into a guest plugin (default: none set, so each
    /// runtime's own default applies). See "Plugin limits".
    pub plugin_limits: PluginLimits,

    /// Exceptions to `plugin_limits` for the plugins of one runtime
    /// (default: none).
    pub plugin_runtime_limits: PluginRuntimeLimits,

    /// Maximum time `drop_fork` waits for the fork's live sessions to be
    /// released, failing with `ForkInUse`, and for its pending async flushes
    /// to drain, failing with `PendingFlushTimeout` (default: 10s).
    pub drop_fork_drain_timeout: Duration,

    /// Cap on total fork count (Active + Pending + Tombstoned). `None` =
    /// unbounded (default: None).
    pub max_forks: Option<usize>,

    /// Default TTL applied to forks when the user does not supply one.
    /// `None` = no TTL (default: None).
    pub fork_default_ttl: Option<Duration>,

    /// How often the background TTL sweeper polls for expired forks
    /// (default: 60s).
    pub fork_sweeper_interval: Duration,

    /// Skip spawning the TTL sweeper (default: false). Useful in tests.
    pub disable_fork_sweeper: bool,

    /// Minimum per-fork row count (per label) before the background index
    /// builder schedules a fork-local index build (default: 10,000).
    pub fork_index_build_threshold: u64,

    /// How often the background fork index builder polls active forks
    /// (default: 30s).
    pub fork_index_builder_interval: Duration,

    /// Skip spawning the background fork index builder (default: false).
    pub disable_fork_index_builder: bool,

    /// Enable Serializable Snapshot Isolation and optimistic concurrency
    /// control (default: true). When false, reverts to last-writer-wins.
    pub ssi_enabled: bool,
}
```

### Parameter Reference

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `cache_size` | bytes | 1 GB | Byte budget for cached adjacency CSRs no running query is reading (shared by forks and pinned views; evicted least recently used first), and separately for cached property values. See [Adjacency Cache](../guides/performance-tuning.md#adjacency-cache) |
| `parallelism` | count | CPU cores | Partitions per query plan (DataFusion `target_partitions`) |
| `batch_size` | rows | 1,024 | Rows per page a query cursor hands back; does not affect execution |
| `execution_batch_size` | rows | `None` (8,192) | Rows per batch inside the query engine. Never changes results; smaller values bound per-batch memory |
| `max_frontier_size` | count | 1,000,000 | Vertices a variable-length traversal may hold in one BFS frontier. Past it the search stops and the query carries a warning that its results are incomplete |
| `auto_flush_threshold` | count | 10,000 | Mutations triggering auto-flush |
| `auto_flush_interval` | duration | 5s | Time-based flush interval (`None` to disable) |
| `auto_flush_min_mutations` | count | 1 | Minimum mutations for time-based flush |
| `wal_enabled` | bool | true | Enable write-ahead logging |
| `flush_drain_timeout` | duration | 900s | Max time `flush()` waits for in-flight async flushes to drain. Exceeding it is an **error**, never a silent partial flush |
| `query_timeout` | duration | 30s | Default query execution timeout. An exact (`Flat`) scan over ~1M vectors runs past this — raise it for brute-force vector work |
| `commit_timeout` | duration | 5s | Max wait for the writer's flush lock (another commit in progress) before the retriable `CommitTimeout`; the commit's own work is not time-bounded |
| `max_query_memory` | bytes | 1 GB | Maximum memory per query. An output whose size an argument sets, such as `range()` or `lpad()`, is charged before it is built; past the limit the query fails with `UniError::MemoryLimitExceeded` |
| `regex_backtrack_limit` | steps | 10,000,000 | Backtracking steps one `=~` match may take on the backtracking matcher (patterns with look-around, backreferences, atomic groups, possessive quantifiers, `\b`, `\X`, `\b{g}`, `(?c)`, a quantified `\R` or an anchor away from the pattern's ends or under `(?m)`). Past it the query fails with `UniError::RegexBacktrackLimit`. Also settable from Python: `config({"regex_backtrack_limit": 5_000_000})` |
| `max_transaction_memory` | bytes | 1 GB | Maximum memory per transaction |
| `max_compaction_rows` | rows | 5,000,000 | OOM guard for in-memory compaction |
| `max_recursive_cte_iterations` | count | 1,000 | Maximum iterations for recursive CTE evaluation |
| `vector_knn_default_k` | count | 100 | `K` for an `n.prop ~= q` search that no `LIMIT` sizes (a residual filter, a traversal, a non-score `ORDER BY`, or no `LIMIT` at all). A search that returns exactly this many rows adds a warning to the result. Also settable from Python: `config({"vector_knn_default_k": 500})` |
| `lance_metadata_cache_bytes` | bytes | `None` (Lance: 1 GiB) | Capacity of the storage engine's metadata cache (manifests, fragment and file metadata). One cache per database, shared by every table and every fork. It fills as tables are flushed and read and is trimmed only when full, so it is the main memory a long-running, often-flushing process retains. `Some(0)` disables it. Python: `config({"lance_metadata_cache_bytes": 64 << 20})` |
| `lance_index_cache_bytes` | bytes | `None` (Lance: 6 GiB) | Capacity of the storage engine's index cache (opened scalar, vector and full-text index structures). Keep it above a vector index's size if ANN latency matters: a vector index evicted from it is re-read and re-decoded on each search. Python: `config({"lance_index_cache_bytes": 512 << 20})` |
| `strict_schema` | bool | false | Reject writes with undeclared labels or edge types |
| `ssi_enabled` | bool | true | Serializable Snapshot Isolation / OCC (false = last-writer-wins) |
| `partial_lance_writes` | bool | false | **Deprecated, no-op.** Accepted so existing Rust configurations still build; setting it to `true` logs one warning per process when a database opens. Every vertex and edge write is stored as a full row; the partial `MergeInsert` path lost or resurrected properties and was removed. Not available from Python (`config()` rejects the key). |
| `defer_embeddings` | bool | false | Defer per-row auto-embedding to the next L1 flush |
| `fork_fragment_warn_threshold` | count | 256 | Per-fork L1 fragment count that triggers a warning |
| `tx_id_reservoir_batch` | count | 16 | Per-transaction VID/EID reservoir refill size |
| `async_flush_enabled` | bool | true | Dispatch commit-path flushes via the async path |
| `max_pending_flushes` | count | 2 | Max in-flight L0→L1 flushes when async flush is enabled |
| `drop_fork_drain_timeout` | duration | 10s | Max wait in `drop_fork` for the fork's live sessions to be released (`ForkInUse`) and its pending flushes to drain (`PendingFlushTimeout`) |
| `max_forks` | count | None | Cap on total fork count (None = unbounded) |
| `fork_default_ttl` | duration | None | Default fork TTL (None = no TTL) |
| `fork_sweeper_interval` | duration | 60s | TTL sweeper poll interval |
| `disable_fork_sweeper` | bool | false | Skip spawning the TTL sweeper |
| `fork_index_build_threshold` | rows | 10,000 | Min per-fork rows before a fork-local index build |
| `fork_index_builder_interval` | duration | 30s | Fork index builder poll interval |
| `disable_fork_index_builder` | bool | false | Skip spawning the fork index builder |
| `flush_stream_timeout` | duration | 60s | How long an async flush may go without committing a table before it fails; at most 15 times that in all. Its commits stay in the WAL. `UNI_FLUSH_STREAM_TIMEOUT` sets the default |
| `read_cut_refresh` | duration | `None` | How often a read-only handle looks for newer data: `None` means at every query for a local store and once a second for an object store; zero means at every query. See [Read cut](#read-cut-uniconfigread_cut_refresh) |
| `commit_channel_capacity` | count | 256 | Commits a `watch()` stream may fall behind before it loses the oldest, which `CommitNotification::dropped_before` reports |
| `ec_flush_interval` | duration | 1s | How long an eventually consistent trigger collects rows before it fires |
| `ec_flush_threshold` | rows | 10,000 | Rows at which such a trigger fires earlier |
| `crdt_decode_mode` | enum | `Strict` | What reading a damaged stored CRDT does: `Strict` is an error, `Lenient` logs it and returns it unchanged. Python: `config({"crdt_decode_mode": "lenient"})` |
| `compaction`, `throttle`, `file_sandbox`, `object_store`, `index_rebuild` | struct | see below | One section each below |
| `writer_lease` | struct | see [Writer lease](#writer-lease-uniconfigwriter_lease) | Timing of the single-writer lease and lock |
| `plugin_limits`, `plugin_runtime_limits` | struct | none set | Bounds on one call into a plugin, and exceptions by runtime. See [Plugin limits](#plugin-limits-uniconfigplugin_limits) |

The interval of a background task (`auto_flush_interval`, `compaction.check_interval`,
`index_rebuild.worker_check_interval`, `fork_sweeper_interval`,
`fork_index_builder_interval`) must be more than zero and at most a century. Opening a
database with another value fails with `UniError::InvalidArgument`, which names the
option. Zero does not mean "off": use `auto_flush_interval: None`,
`compaction.enabled = false`, `disable_fork_sweeper` or `disable_fork_index_builder`.

### strict_schema

When `strict_schema` is `true`, CREATE and MERGE operations reject any label or edge type not previously declared via `db.schema()`. This catches typos and enforces schema-first discipline. Properties are not affected — unknown properties are still stored in overflow.

=== "Rust"
    ```rust
    let config = UniConfig { strict_schema: true, ..UniConfig::default() };
    let db = Uni::in_memory().config(config).build().await?;
    ```

=== "Python"
    ```python
    import uni_db

    db = uni_db.UniBuilder.in_memory().strict_schema(True).build()
    # or via config dict:
    db = uni_db.UniBuilder.in_memory().config({"strict_schema": True}).build()
    ```

Error messages include the undeclared name and suggest using `db.schema()` to declare it.

### Concurrency & Isolation

Serializable Snapshot Isolation (SSI) with optimistic concurrency control is **enabled by default** (`ssi_enabled = true`). Each read-write transaction reads from a pinned snapshot and validates its read/write set at commit. When a concurrent commit has landed since the transaction's snapshot, the commit aborts with `UniError::SerializationConflict` (and a duplicate concurrent `MERGE` on a unique key aborts with `UniError::ConstraintConflict`). Contended writers should be wrapped in the Rust retry helpers `Session::transact_with_retry` (or the single-statement convenience `Session::execute_with_retry`), which run the transaction again after a retriable conflict. In Python they are `uni_db.transact_with_retry(session, fn)`, `uni_db.async_transact_with_retry` and `Session.execute_with_retry`. See [Retrying](errors.md#retrying).

Setting `ssi_enabled = false` reverts to last-writer-wins: concurrent read-modify-write transactions can silently lose updates, concurrent `MERGE` can create duplicate unique keys, and `FOR UPDATE` becomes a no-op (a warning is logged when a query requests it). This reproduces the pre-SSI behavior and is appropriate only for single-writer workloads or callers that guard read-modify-write externally.

### CompactionConfig

```rust
pub struct CompactionConfig {
    /// Enable background compaction (default: true)
    pub enabled: bool,

    /// Max uncompacted flush generations before triggering compaction (default: 8).
    /// The flush that reaches it starts a pass at once.
    pub max_l1_runs: usize,

    /// Max L1 size in bytes before compaction (default: 256MB)
    pub max_l1_size_bytes: u64,

    /// Max age of oldest L1 run before compaction (default: 1 hour)
    pub max_l1_age: Duration,

    /// Background check interval (default: 10s)
    pub check_interval: Duration,

    /// Deprecated. Only 1 is accepted: compaction runs as one background
    /// task. Any other value fails `build()` with `InvalidArgument` naming
    /// `compaction.worker_threads`. Will be removed.
    #[deprecated]
    pub worker_threads: usize,

    /// Number of frozen L0-csr overlay segments that must accumulate before
    /// post-flush compaction is spawned (default: 2). Each flush that wrote
    /// anything freezes one segment, so this counts flushes.
    pub frozen_segments_compact_threshold: usize,

    /// How long old table versions are kept before compaction may delete
    /// them; nothing is reclaimed until a version is older than this
    /// (default: 7 days). Versions a live fork starts from are kept
    /// regardless of age.
    pub version_retention: Duration,
}
```

### WriteThrottleConfig

```rust
pub struct WriteThrottleConfig {
    /// Uncompacted flush generations to start throttling (default: 16)
    pub soft_limit: usize,

    /// Uncompacted flush generations to stop writes entirely (default: 32)
    pub hard_limit: usize,

    /// Base delay when throttling (default: 10ms)
    pub base_delay: Duration,
}
```

Between `soft_limit` and `hard_limit` a write waits up to
`min(base_delay × 2^(runs − soft_limit), 100 ms × (hard_limit − soft_limit))`
(1.6 s at the defaults), re-checking every 100 ms and resuming as soon as
compaction brings the count below `soft_limit`. At `hard_limit` and above,
writes stop until a compaction lowers the count. Background compaction and a
full manual compaction (`CALL uni.admin.compact()`) both
lower it the same way: by the number of generations counted when the pass
*started*, so generations flushed while it ran stay counted. A scoped
compaction (`db.compaction().compact(name)`) does not change the count, because it
does not fold every generation. A statement's `timeout` ends either
wait with a `Timeout` error; the transaction's bulk inserts
(`bulk_insert_vertices`, `bulk_insert_edges`) are bounded by
`query_timeout` the same way. The wait is charged once per statement or bulk
batch, however many rows it writes (a direct `Writer` call outside a
transaction pays per call).

With `compaction.enabled = false` nothing lowers the count, so the soft band
does not wait at all and a write at `hard_limit` fails at once with
`UniError::WriteStalled { l1_runs, hard_limit }` (Python:
`UniWriteStalledError`, with `l1_runs` and `hard_limit` attributes). The
error is not retriable as is: run `CALL uni.admin.compact()` through
`session.run()`, which lowers the count and resumes writes, or re-enable
compaction.

From Python both nested configs are set through the `config()` dict, as
nested dicts; only the keys given change, and an unknown key is a
`ValueError`. Durations take seconds (a number) or a `datetime.timedelta`:

```python
db = (uni_db.UniBuilder.temporary()
      .config({"compaction": {"enabled": False},
               "throttle": {"soft_limit": 2, "hard_limit": 4}})
      .build())
```
`DatabaseMetrics` reports `write_throttle_pressure`, `write_throttle_waits`,
`write_throttle_wait_time` and `writes_stalled`.

### FileSandboxConfig (Security-Critical)

```rust
pub struct FileSandboxConfig {
    /// If true, file operations are restricted to allowed_paths
    /// MUST be enabled for server mode with untrusted clients
    pub enabled: bool,

    /// List of allowed base directories for file operations
    pub allowed_paths: Vec<PathBuf>,
}
```

**Security Note:** File sandbox MUST be enabled in server mode to prevent path traversal attacks (CWE-22).

"Server mode" is a server of yours that embeds the database: Uni itself runs none. The Rust
type `ServerConfig` (`allowed_origins`, `api_key`) is read by nothing, so setting it protects
nothing. It is deprecated since 7.0.0 and goes away in 8.0.0; check origins and credentials in
your server.

With no allowed path every local file is refused. A path is checked after its links
are followed, `COPY` then opens it without following any, and a link to a path that
does not exist is refused.

### ObjectStoreConfig

```rust
pub struct ObjectStoreConfig {
    pub connect_timeout: Duration,    // Default: 10s
    pub read_timeout: Duration,       // Default: 30s
    pub write_timeout: Duration,      // Default: 60s
    pub max_retries: u32,             // Default: 3
    pub retry_backoff_base: Duration, // Default: 100ms
    pub retry_backoff_max: Duration,  // Default: 10s
}
```

### IndexRebuildConfig

```rust
pub struct IndexRebuildConfig {
    /// Maximum retry attempts for failed builds (default: 3)
    pub max_retries: u32,

    /// Delay between retry attempts (default: 60s)
    pub retry_delay: Duration,

    /// Check interval for pending tasks (default: 5s)
    pub worker_check_interval: Duration,

    /// Row growth ratio to trigger rebuild (default: 0.5)
    pub growth_trigger_ratio: f64,

    /// Max index age before rebuild (default: None/disabled)
    pub max_index_age: Option<Duration>,

    /// Enable post-flush automatic rebuild scheduling (default: false)
    pub auto_rebuild_enabled: bool,
}
```

---

## Locy Configuration

### LocyConfig

Configuration for the Locy (Datalog) rule engine. These settings control fixpoint evaluation, probabilistic reasoning, abductive inference, and other Locy-specific behavior.

```rust
pub struct LocyConfig {
    /// Maximum fixpoint iterations per recursive stratum (default: 1000)
    pub max_iterations: usize,

    /// Overall evaluation timeout. None (default) evaluates strata under a
    /// 300s budget while operators keep the database `query_timeout`
    pub timeout: Option<Duration>,

    /// When false (default), exceeding `timeout` or `max_iterations` returns
    /// `UniError::LocyIncomplete`; when true the partial result is returned
    /// with its `incomplete` diagnostics populated
    pub allow_partial: bool,

    /// Maximum bytes of derived facts to hold in memory per relation (default: 256MB)
    pub max_derived_bytes: usize,

    /// Maximum recursion depth for EXPLAIN derivation trees (default: 100)
    pub max_explain_depth: usize,

    /// Deprecated: no effect, will be removed (default: 1000)
    #[deprecated]
    pub max_slg_depth: usize,

    /// Maximum candidate modifications to generate during ABDUCE (default: 20)
    pub max_abduce_candidates: usize,

    /// Maximum validated results to return from ABDUCE (default: 10)
    pub max_abduce_results: usize,

    /// When true, MNOR/MPROD reject values outside [0,1] with an error
    /// instead of clamping (default: false)
    pub strict_probability_domain: bool,

    /// Underflow threshold for MPROD log-space switch (default: 1e-15)
    pub probability_epsilon: f64,

    /// When true, use exact BDD-based probability computation for groups
    /// with shared dependencies instead of independence assumption (default: false)
    pub exact_probability: bool,

    /// Maximum BDD variables per aggregation group (default: 1000)
    pub max_bdd_variables: usize,

    /// Top-k proof filtering: retain at most k proofs per derived fact.
    /// 0 means unlimited (default: 0)
    pub top_k_proofs: usize,

    /// When true, BEST BY applies secondary sort for deterministic
    /// tie-breaking (default: true)
    pub deterministic_best_by: bool,

    /// Parameters bound to $name references inside rules and
    /// QUERY/RETURN expressions (default: empty)
    pub params: HashMap<String, Value>,

    /// Probability semiring: AddMultProb (default), MaxMinProb, BddExact or
    /// TopKProofs { k }. exact_probability promotes AddMultProb to BddExact
    pub semiring: SemiringKind,

    /// Accept CREATE MODEL statements; false rejects them at compile time
    /// (default: true)
    pub neural_predicates_preview: bool,

    /// Model name -> classifier used by neural predicates (default: empty)
    pub classifier_registry: ClassifierRegistry,

    /// Shared memoization cache for classifier outputs; None creates a
    /// fresh per-query cache (default: None)
    pub classifier_cache: Option<Arc<ModelInvocationCache>>,

    /// Maximum entries in the per-query classifier cache (default: 100_000)
    pub classifier_cache_max: usize,

    /// Store of per-invocation classifier provenance read by EXPLAIN
    /// (default: None)
    pub classifier_provenance_store: Option<Arc<NeuralProvenanceStore>>,

    /// Whether QUERY commands are answered goal-directed (magic sets):
    /// Auto (default), On, Off or Shadow (as On, but every rule is
    /// still evaluated, to verify the rewrite). Answers are the same in every mode
    pub goal_directed: GoalDirected,

    /// Which rules' facts the result carries: All (default), Nothing or
    /// Only(names)
    pub returned_rules: ReturnedRules,
}
```

### Locy Parameter Reference

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `max_iterations` | count | 1,000 | Maximum fixpoint iterations per recursive stratum |
| `timeout` | duration | unset (300s) | Overall Locy evaluation timeout. When set, it is the whole budget and replaces `query_timeout` for the program's operators, as `query_with(..).timeout(..)` does for Cypher. When unset, strata get 300s while operators keep the database `query_timeout` |
| `allow_partial` | bool | false | Return a partial result (with `incomplete` diagnostics) instead of `LocyIncomplete` when `timeout` or `max_iterations` is exceeded |
| `max_derived_bytes` | bytes | 256 MB | Maximum derived facts memory per relation |
| `max_explain_depth` | count | 100 | Maximum recursion depth for EXPLAIN trees |
| `max_slg_depth` | count | 1,000 | Deprecated, no effect; will be removed. Setting or reading it warns (a Rust deprecation warning, a Python `DeprecationWarning`) |
| `max_abduce_candidates` | count | 20 | Maximum candidate modifications for ABDUCE |
| `max_abduce_results` | count | 10 | Maximum validated ABDUCE results |
| `strict_probability_domain` | bool | false | Reject MNOR/MPROD values outside [0,1] instead of clamping |
| `probability_epsilon` | float | 1e-15 | Underflow threshold for MPROD log-space switch |
| `exact_probability` | bool | false | Use BDD-based exact probability for shared-dependency groups |
| `max_bdd_variables` | count | 1,000 | Maximum BDD variables per aggregation group |
| `top_k_proofs` | count | 0 (unlimited) | Retain at most k proofs per derived fact (0 = all) |
| `deterministic_best_by` | bool | true | Deterministic tie-breaking for BEST BY |
| `params` | map | empty | Named parameters bound to `$name` references |
| `semiring` | enum | `AddMultProb` | Probability semiring (`AddMultProb`, `MaxMinProb`, `BddExact`, `TopKProofs { k }`) |
| `neural_predicates_preview` | bool | true | Accept `CREATE MODEL`; false rejects it at compile time |
| `classifier_registry` | map | empty | Model name to classifier for neural predicates |
| `classifier_cache` | cache | None | Shared classifier-output cache (None = fresh per query) |
| `classifier_cache_max` | count | 100,000 | Maximum entries in the per-query classifier cache |
| `classifier_provenance_store` | store | None | Per-invocation classifier provenance read by EXPLAIN |
| `goal_directed` | enum | `Auto` | Goal-directed (magic-set) answering of `QUERY` commands: `Auto`, `On`, `Off`, or `Shadow`, which answers as `On` does and still evaluates every rule, to verify the answers |
| `returned_rules` | enum | `All` | Which rules' facts the result carries: `All`, `Nothing`, `Only(names)` |

`max_iterations` is also the backstop for a recursive `FOLD` over an aggregate
that is monotone but unbounded — `COUNT`, `MSUM` and `MCOUNT`, for example, are
accepted in a recursive stratum but have no top element, so such a rule can run
to the iteration cap instead of converging. (`COLLECT` is likewise unbounded but
is assembled after the fixpoint, so it does not itself keep the loop iterating.)

---

## Query and Index Tuning

Query limits and timeouts are configured via `UniConfig` (or per-query via `QueryBuilder.timeout()` / `QueryBuilder.max_memory()`).

Index tuning is **not** controlled by `UniConfig`. It is set per index: in Cypher through `OPTIONS` on `CREATE VECTOR INDEX`, or through the Rust/Python schema builders (`VectorIndexCfg`, `VectorAlgo`). The indexed property must be declared as `VECTOR(N)`:

```cypher
CREATE LABEL Doc (title STRING, embedding VECTOR(768))

CREATE VECTOR INDEX doc_embedding FOR (d:Doc) ON (d.embedding)
OPTIONS {type: 'hnsw_sq', metric: 'cosine', m: 32, ef_construction: 400}
```

| Option | Values / default |
|--------|------------------|
| `type` | `flat`, `ivf_flat`, `ivf_pq` (default), `ivf_sq`, `ivf_rq`, `hnsw` / `hnsw_sq`, `hnsw_flat`, `hnsw_pq`, `muvera`; `sparse` on a `SPARSE_VECTOR(N)` property |
| `metric` | `cosine` (default), `l2` (`euclidean`), `dot`, `l1` (`manhattan`). `hamming` and `jaccard` are refused: no index serves them. `VECTOR_DISTANCE(a, b, 'hamming')` computes them row by row |
| `partitions` | IVF partitions (default 256); optional for the HNSW types |
| `m`, `ef_construction` | HNSW graph degree and build beam (defaults 16 and 200) |
| `sub_vectors` | PQ sub-vectors for `ivf_pq` / `hnsw_pq` (default derived from the dimension); an explicit value must divide it |
| `num_bits` | Bits per PQ sub-vector for `ivf_pq` (default 8), or the quantization bits for `ivf_rq` |
| `k_sim`, `reps`, `d_proj`, `seed`, `inner` | `muvera` only (defaults 4, 20, 16, a fixed seed, and `ivf_pq`) |
| `embedding` | Auto-embedding configuration |

---

## Environment Variables

Environment variables in use today:

| Variable | Used For |
|----------|----------|
| `UNI_ASYNC_FLUSH` | Default of `async_flush_enabled` |
| `UNI_FLUSH_STREAM_TIMEOUT` | Default of `flush_stream_timeout`, in seconds |
| `UNI_DECORRELATE=0` | Diagnostic: turns off subquery decorrelation |
| `UNI_EXISTS_JOIN=0` | Diagnostic: plans every `[NOT] EXISTS` per row instead of as a join |
| `UNI_DUMP_PHYSICAL` | Diagnostic: when set, prints each statement's physical plan to stderr |
| `UNI_GC_TRACE` | Diagnostic: when set, records recent GraphCompute handle resolutions for error reports |
| `UNI_FORK_INJECT_FAIL_AFTER`, `UNI_FORK_INJECT_FAIL_DELETE_AFTER` | Test fault injection for fork branch create/delete; leave unset |
| `RUST_LOG` | Log level filter |
| `AWS_*` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, `AWS_ENDPOINT_URL`, `AWS_ENDPOINT_URL_S3`, `AWS_ALLOW_HTTP`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_PROFILE`, `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, …) | Every S3 store's client, below the typed configuration and storage options |
| `GOOGLE_*`, `GOOGLE_APPLICATION_CREDENTIALS`, `SERVICE_ACCOUNT` | Every GCS store's client |
| `AZURE_*` (`AZURE_STORAGE_ACCOUNT`, `AZURE_STORAGE_ACCESS_KEY`, `AZURE_STORAGE_SAS_TOKEN`, …), `IDENTITY_ENDPOINT` | Every Azure store's client. `AZURE_STORAGE_ACCOUNT_NAME` and `AZURE_STORAGE_ACCOUNT_KEY` are accepted too |

---

## Cloud Storage Configuration

A store lives in a local directory or in an object store. In hybrid mode the WAL and ID allocator stay in a local directory and everything else goes to the object store. [Storage & Cloud Durability](../features/storage-cloud.md) covers the layout, and stores written before 6.0.

### Supported Backends

| Backend | URI | Status |
|---------|-----|--------|
| Local filesystem | `/path` or `file:///path` | Fully supported |
| Amazon S3 | `s3://bucket/prefix` (also `s3a://`) | Supported |
| S3-compatible (MinIO, R2, LocalStack) | `s3://` with an endpoint | Supported |
| Google Cloud Storage | `gs://bucket/prefix` (also `gcs://`) | Supported |
| Azure Blob Storage | `az://container/prefix`, `abfss://container@account.dfs.core.windows.net/prefix` | Supported |

### Builder methods

| Method | Effect |
|---|---|
| `Uni::open(uri)` | Local directory, or a remote-only store for an object-store URI |
| `.cloud_storage(CloudStorageConfig)` | Typed endpoint, credentials and region. Unset fields fall back to the environment |
| `.storage_option(key, value)` / `.storage_options(map)` | Raw `object_store` options for both storage clients. These win over everything else |
| `.hybrid(remote_uri)` | Hybrid mode: data at `remote_uri`, WAL and ID allocator in the opened directory |
| `.set_aside_stale_wal()` | Hybrid mode: move a WAL from an earlier writer of the store to `wal_set_aside/` instead of failing with `StaleWal` |
| `.remote_storage(uri, config)` | Deprecated. Same as `.hybrid(uri).cloud_storage(config)` |

Python mirrors these as `cloud_config(dict)`, `storage_options(dict)` and `hybrid(local_path, remote_uri)`. The CLI takes `--path <uri>` and `--storage-option KEY=VALUE`.

Precedence, lowest first: environment, URI, typed configuration, storage options. A bucket in the URI that differs from the configuration's fails the open.

### Hybrid Mode

```rust
use uni_db::Uni;

let db = Uni::open("./local_wal")
    .hybrid("s3://my-bucket/graph-data")
    .build()
    .await?;
```

Commits are durable in the local WAL and reach the object store at the next flush (`auto_flush_interval`, default 5 s). The store has one host at a time: a second host's writable open fails with `StoreLocked`. `shutdown()` flushes, so a clean close leaves every commit in the object store.

A host that crashed with unflushed commits and comes back after another host has opened the store fails with `StaleWal`, since replaying its WAL would corrupt the newer data. `.set_aside_stale_wal()` moves that WAL to `wal_set_aside/` and opens. See [Hybrid mode](../features/storage-cloud.md#hybrid-mode).

### S3 Configuration

```rust
use uni_db::{CloudStorageConfig, Uni};

// From the environment (recommended): no configuration needed.
let db = Uni::open("s3://my-bucket/data").build().await?;

// Or explicit configuration; `None` fields fall back to the environment.
let config = CloudStorageConfig::S3 {
    bucket: "my-bucket".to_string(),
    region: Some("us-west-2".to_string()),
    endpoint: None,           // AWS default
    access_key_id: None,      // environment / IAM
    secret_access_key: None,
    session_token: None,
    virtual_hosted_style: true,
};

let db = Uni::open("s3://my-bucket/data")
    .cloud_storage(config)
    .build()
    .await?;
```

**For S3-compatible services (MinIO, LocalStack, R2):**

```rust
let config = CloudStorageConfig::S3 {
    bucket: "test-bucket".to_string(),
    region: Some("us-east-1".to_string()),
    endpoint: Some("http://localhost:9000".to_string()),
    access_key_id: Some("minioadmin".to_string()),
    secret_access_key: Some("minioadmin".to_string()),
    session_token: None,
    virtual_hosted_style: false,  // Path-style for MinIO
};
```

The writer lease and the ID allocator use conditional writes. On a service without them, a writable open is refused with `LeaseUnsupported`; set the `aws_conditional_put` storage option to the mechanism the service supports.

### GCS Configuration

```rust
use uni_db::CloudStorageConfig;

// From the environment (GOOGLE_APPLICATION_CREDENTIALS, GOOGLE_SERVICE_ACCOUNT, ...)
let db = Uni::open("gs://my-gcs-bucket/data").build().await?;

// Or explicit configuration
let config = CloudStorageConfig::Gcs {
    bucket: "my-gcs-bucket".to_string(),
    service_account_path: Some("/path/to/service-account.json".to_string()),
    service_account_key: None,
};

// Another endpoint (fake-gcs-server reads but rejects object_store's
// writes, so it cannot host a store)
let db = Uni::open("gs://my-gcs-bucket/data")
    .storage_option("google_base_url", "http://localhost:4443")
    .build()
    .await?;
```

### Azure Configuration

```rust
use uni_db::CloudStorageConfig;

// From the environment; returns an error if no account is set
let config = CloudStorageConfig::azure_from_env("my-container")?;

// Or explicit configuration
let config = CloudStorageConfig::Azure {
    container: "my-container".to_string(),
    account: "mystorageaccount".to_string(),
    access_key: Some("account-key".to_string()),
    sas_token: None,
};
let db = Uni::open("az://my-container/data")
    .cloud_storage(config)
    .build()
    .await?;

// Azurite
let db = Uni::open("az://my-container/data")
    .storage_option("azure_storage_use_emulator", "true")
    .build()
    .await?;
```

Managed identity, workload identity and client-secret credentials are configured with their `object_store` keys (`azure_msi_endpoint`, `azure_federated_token_file`, `azure_storage_client_id`, `azure_storage_client_secret`, `azure_storage_tenant_id`), either as storage options or through the environment.

### Writer lease (`UniConfig::writer_lease`)

| Field | Default | Meaning |
|---|---|---|
| `ttl` | 30 s | Object-store lease lifetime without renewal. A crashed writer blocks others this long plus `clock_skew` (about 35 s at the defaults). |
| `renew_interval` | 10 s | Lease renewal and `WriteLeaseProvider::heartbeat` period. Must be above zero and below `ttl`. |
| `acquire_grace` | 5 s | How long a writable open waits for a held store before `StoreLocked`. |
| `clock_skew` | 5 s | Allowance added before a takeover, and subtracted from a holder's own deadline. |

`renew_interval` must be below `ttl` for every store, and `clock_skew + renew_interval` below `ttl` for an object store's lease (the open fails otherwise). Local stores use an OS lock, so of the timings only `acquire_grace` affects them. In Python these are `config({"writer_lease": {"acquire_grace": 0.5, ...}})`, in seconds.

### Plugin limits (`UniConfig::plugin_limits`)

What one call into a plugin loaded from Rhai, WebAssembly, Extism or Python may use. Every field is optional and unset by default, which leaves the default of the runtime in force. A field that is set is the default and the ceiling of every load.

| Field | Default by runtime |
|---|---|
| `call_timeout` | 30 s |
| `fuel_per_call` | Rhai 10,000,000 operations; WebAssembly not metered; Python cannot enforce it |
| `max_memory_bytes` | WebAssembly 1 GiB per instance; Rhai bounds each value; Python cannot enforce it |
| `max_output_bytes` | 1 GiB |
| `max_call_depth` | Rhai 64, also the most; no other runtime can enforce it |
| `max_concurrent_calls` | WebAssembly the number of cores, at least 16; others not limited. A call over it [waits](../plugins/trust-and-capabilities.md#waiting-for-a-place) |

A load fails when it asks for more, or when its runtime cannot enforce a limit that is set, so `max_call_depth` here refuses every WebAssembly and Python plugin unless `UniConfig::plugin_runtime_limits` lifts it for them. That field has one entry for each runtime (`rhai`, `wasm`, `extism`, `python`), with the same limits: each is inherited, lifted (`LimitOverride::Lift`, in Python `None`) or set to another ceiling ([One runtime apart](../plugins/trust-and-capabilities.md#one-runtime-apart)). Zero is refused at build. In Python this is `config({"plugin_limits": {"call_timeout": 5.0}})`, with the time in seconds. See [Quotas](../plugins/trust-and-capabilities.md#quotas).

### Read cut (`UniConfig::read_cut_refresh`)

Reads see the table versions the latest manifest names (its read cut), not each table's newest version, so a flush becomes visible all at once when its manifest is published. A writable handle moves its cut as it publishes. A read-only handle re-reads `catalog/latest` at the start of a query, at most once per `read_cut_refresh` (by default at every query for a store in a local directory, where it is a file read, and once a second for an object store; zero re-reads it every query), and until then keeps reading the manifest it last saw. In Python: `config({"read_cut_refresh": 0.5})`, in seconds.

### Cloud Storage with BACKUP/COPY

BACKUP and COPY commands support cloud URLs. A URL with the same scheme as a database on an object store inherits its endpoint, credentials and network settings, but not its bucket, nor its region unless the endpoint is custom (an Azure URL naming another account inherits nothing). Inherited credentials go only to the inherited endpoint: when the destination resolves to another endpoint (one named in its options or its environment), they are dropped and the destination's own are used. Other URLs, and URLs from a local database, are configured from the environment. `BACKUP TO <url> WITH {…}` takes raw object-store options for the destination (string, number or boolean values), applied over the inherited ones; they are checked as storage options are (a key that is neither an `object_store` option of the provider nor a Lance storage option is refused, and `lance.<key>` passes `<key>` to Lance unchecked). A local destination takes no options: `WITH {…}` there is refused. Local paths and `file://` URIs are checked against the file sandbox.

```cypher
// Backup to S3
BACKUP TO 's3://backup-bucket/uni-backup-2024'

// Backup to another S3-compatible service
BACKUP TO 's3://backup-bucket/uni-backup' WITH {aws_endpoint: 'http://localhost:9000', aws_allow_http: 'true'}

// Import from S3
COPY Person FROM 's3://data-bucket/people.parquet'

// Export to GCS
COPY Person TO 'gs://export-bucket/people.parquet'
```

### Example

```bash
export RUST_LOG=uni_db=info,uni_store=info,uni_query=info,lance=warn
```

---

## Configuration File (Planned)

Planned support for TOML configuration files (not yet wired into the CLI/server).

### Location

Planned search order:
1. Path specified with `--config`
2. `./uni.toml`
3. `~/.config/uni/config.toml`
4. `/etc/uni/config.toml`

These paths are tentative and may change.

### Format

Configuration file support is planned, but the schema is **TBD**. Do not rely on any specific keys yet.

---

## Schema Configuration

### Schema JSON Format

The metadata fields `created_at` (labels), `state` (labels, edge types, properties) and `added_in` (properties) are optional: a missing `created_at` defaults to the load time, `state` to `"Active"` and `added_in` to `1`. The example shows them for completeness. An index is
refused if its property is not declared or its type cannot have such an index.

```json
{
  "schema_version": 1,

  "labels": {
    "Paper": {
      "id": 1,
      "created_at": "2024-01-01T00:00:00Z",
      "state": "Active"
    },
    "Author": {
      "id": 2,
      "created_at": "2024-01-01T00:00:00Z",
      "state": "Active"
    }
  },

  "edge_types": {
    "CITES": {
      "id": 1,
      "src_labels": ["Paper"],
      "dst_labels": ["Paper"],
      "state": "Active"
    },
    "AUTHORED_BY": {
      "id": 2,
      "src_labels": ["Paper"],
      "dst_labels": ["Author"],
      "state": "Active"
    }
  },

  "properties": {
    "Paper": {
      "title": {
        "type": "String",
        "nullable": false,
        "added_in": 1,
        "state": "Active"
      },
      "year": {
        "type": "Int32",
        "nullable": true,
        "added_in": 1,
        "state": "Active"
      },
      "venue": {
        "type": "String",
        "nullable": true,
        "added_in": 1,
        "state": "Active"
      },
      "embedding": {
        "type": { "Vector": { "dimensions": 768 } },
        "nullable": true,
        "added_in": 1,
        "state": "Active"
      }
    },
    "Author": {
      "name": {
        "type": "String",
        "nullable": false,
        "added_in": 1,
        "state": "Active"
      }
    }
  },

  "indexes": [
    {
      "type": "Vector",
      "name": "paper_embeddings",
      "label": "Paper",
      "property": "embedding",
      "index_type": {
        "HnswSq": {
          "m": 32,
          "ef_construction": 200
        }
      },
      "metric": "Cosine"
    },
    {
      "type": "Scalar",
      "name": "paper_year",
      "label": "Paper",
      "properties": ["year"],
      "index_type": "BTree"
    },
    {
      "type": "Scalar",
      "name": "paper_venue",
      "label": "Paper",
      "properties": ["venue"],
      "index_type": "BTree"
    }
  ]
}
```

**Note on Case Sensitivity:**
The JSON schema parser is generally case-sensitive for enum values. Use PascalCase for types (e.g., `Vector`, `Scalar`, `BTree`, `HnswSq`, `Active`) as shown in the example above. The vector `index_type` variants are `Flat`, `IvfFlat`, `IvfPq`, `IvfSq`, `IvfRq`, `HnswFlat`, `HnswSq`, `HnswPq` and `Muvera`; query-time `ef_search` is not part of the stored index definition.

### Data Types

| Type | JSON `type` value | Description |
|------|-----------|-------------|
| Boolean | `"Bool"` | true/false |
| 32-bit integer | `"Int32"` | -2³¹ to 2³¹-1 |
| 64-bit integer | `"Int64"` | -2⁶³ to 2⁶³-1 |
| 32-bit float | `"Float32"` | IEEE 754 single |
| 64-bit float | `"Float64"` | IEEE 754 double |
| String | `"String"` | UTF-8 text |
| Bytes | `"Bytes"` | Raw byte buffer |
| Vector | `{"Vector": {"dimensions": 768}}` | Float32 array |
| Sparse vector | `{"SparseVector": {"dimensions": 30522}}` | Learned-sparse vector over a term space |
| Binary vector | `{"BinaryVector": {"dimensions": 64}}` | Packed bits (`dimensions` = number of bytes) |
| Timestamp | `"Timestamp"` | UTC datetime |
| Date | `"Date"` | Calendar date |
| Time | `"Time"` | Time of day |
| DateTime | `"DateTime"` | UTC datetime |
| Duration | `"Duration"` | Time interval |
| Btic | `"Btic"` | Bounded temporal interval |
| JSON | `"CypherValue"` | Semi-structured data (DDL `JSON`) |
| Point | `{"Point": "Geographic"}` | Point; also `"Cartesian2D"`, `"Cartesian3D"` |
| CRDT | `{"Crdt": "GCounter"}` | CRDT; also `GSet`, `ORSet`, `LWWRegister`, `LWWMap`, `Rga`, `VectorClock`, `VCRegister` |
| List | `{"List": "String"}` | Homogeneous list of the inner type |
| Map | `{"Map": ["String", "Int64"]}` | Key/value map; the key type is `"String"` |

---

## Performance Profiles

### High Throughput (Batch Processing)

```rust
use std::time::Duration;

let config = UniConfig {
    // Large L0 buffer for batch writes
    auto_flush_threshold: 100_000,
    auto_flush_interval: None,  // Disable time-based flush during batch
    cache_size: 10 * 1024 * 1024 * 1024,  // 10 GB
    parallelism: std::thread::available_parallelism().map_or(1, |n| n.get()),
    execution_batch_size: Some(8192),
    ..Default::default()
};
```

### Low Latency (Interactive)

```rust
use std::time::Duration;

let config = UniConfig {
    // Small L0 for fast flush
    auto_flush_threshold: 1_000,
    auto_flush_interval: Some(Duration::from_secs(1)),  // Flush quickly
    auto_flush_min_mutations: 1,
    cache_size: 5 * 1024 * 1024 * 1024,  // 5 GB
    parallelism: 4,
    batch_size: 2048,
    query_timeout: Duration::from_secs(30),
    ..Default::default()
};
```

### Low-Transaction System

For systems with infrequent writes that still need timely durability:

```rust
use std::time::Duration;

let config = UniConfig {
    auto_flush_threshold: 10_000,
    // Time-based flush ensures data reaches storage
    auto_flush_interval: Some(Duration::from_secs(5)),
    auto_flush_min_mutations: 1,  // Flush even with 1 pending mutation
    ..Default::default()
};
```

### Cloud Storage (Cost Optimized)

For cloud storage backends where minimizing API calls matters:

```rust
use std::time::Duration;
use uni_db::{Uni, UniConfig};

let config = UniConfig {
    // Larger batches = fewer PUT operations
    auto_flush_threshold: 50_000,
    auto_flush_interval: Some(Duration::from_secs(30)),
    auto_flush_min_mutations: 100,  // Don't flush for just a few writes
    ..Default::default()
};

// The remote side is configured from the environment.
let db = Uni::open("./local-wal")
    .hybrid("s3://my-bucket/data")
    .config(config)
    .build()
    .await?;
```

### Memory Constrained

```rust
use std::time::Duration;

let config = UniConfig {
    // Small caches
    cache_size: 512 * 1024 * 1024,  // 512 MB
    // Flush frequently to keep memory low
    auto_flush_threshold: 1_000,
    auto_flush_interval: Some(Duration::from_secs(2)),
    parallelism: 2,
    execution_batch_size: Some(1024),  // Smaller engine batches
    max_query_memory: 256 * 1024 * 1024,  // 256 MB per query
    // Bound the storage engine's caches (Lance defaults: 1 GiB + 6 GiB)
    lance_metadata_cache_bytes: Some(64 * 1024 * 1024),
    lance_index_cache_bytes: Some(256 * 1024 * 1024),
    ..Default::default()
};
```

Current occupancy of both storage caches is reported by `db.metrics()` as
`storage_metadata_cache_bytes` and `storage_index_cache_bytes`.

---

## Next Steps

- [Rust API Reference](rust-api.md) — Complete API documentation
- [Troubleshooting](troubleshooting.md) — Common issues and solutions
- [Performance Tuning](../guides/performance-tuning.md) — Optimization strategies
