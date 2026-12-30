# Uni Rust API Reference

**Crate:** `uni-db` | **Target:** current 7.1.0 source; selected API signatures below

---

## 1. Quick Start

```rust
use uni_db::{Uni, DataType, Value};

#[tokio::main]
async fn main() -> uni_db::Result<()> {
    let db = Uni::open("./my_db").build().await?;
    db.schema()
        .label("Person")
            .property("name", DataType::String)
            .property("age", DataType::Int64)
        .apply().await?;

    let session = db.session();
    let tx = session.tx().await?;
    tx.execute("CREATE (:Person {name: 'Alice', age: 30})").await?;
    tx.commit().await?;

    let result = session.query("MATCH (p:Person) RETURN p.name, p.age").await?;
    for row in result.rows() {
        println!("{}: {}", row.get::<String>("p.name")?, row.get::<i64>("p.age")?);
    }
    db.shutdown().await
}
```

**`.property(name, type)` and `.vector(name, dims)` declare a required value**: every write that creates the vertex or edge must supply it, or it fails with `UniError::Constraint`. Declare an optional one with `.property_nullable(name, type)`, a vector as `.property_nullable("embedding", DataType::Vector { dimensions: 384 })`. (Cypher DDL is the other way round: optional unless `NOT NULL`.)

---

## 2. Architecture Overview

| Scope | Created via | Purpose |
|---|---|---|
| `Uni` | `Uni::open()` etc. | Lifecycle, schema DDL, admin, facade accessors. NO direct query/mutation. |
| `Session` | `db.session()` | Read scope: query, locy, params, hooks, tx factory. Cheap (sync, no I/O). |
| `Transaction` | `session.tx()` | Write scope: execute, bulk, locy DERIVE, commit/rollback. Drop = auto-rollback. |

**Facade accessors** return borrowed views: `params()`, `rules()`, `compaction()`, `indexes()`, `functions()`, `xervo()`.

**Builder pattern** -- `*_with()` returns fluent builder; terminal method executes:

| Builder | Created By | Terminals |
|---|---|---|
| `QueryBuilder` | `session.query_with()` | `.fetch_all()`, `.fetch_one()`, `.cursor()`, `.explain()`, `.profile()` |
| `LocyBuilder` | `session.locy_with()` | `.run()`, `.explain()`, `.profile()` |
| `TxQueryBuilder` | `tx.query_with()` | `.fetch_all()`, `.fetch_one()`, `.cursor()`, `.execute()`, `.profile()` |
| `ExecuteBuilder` | `tx.execute_with()` | `.run()`, `.profile()` |
| `ApplyBuilder` | `tx.apply_with()` | `.run()` |
| `TxLocyBuilder` | `tx.locy_with()` | `.run()`, `.profile()` |
| `TransactionBuilder` | `session.tx_with()` | `.start()` |
| `BulkWriterBuilder` | `tx.bulk_writer()` | `.build()` |
| `AppenderBuilder` | `tx.appender()` | `.build()` |
| `SchemaBuilder` | `db.schema()` | `.apply()` |

---

## 3. UniBuilder

```rust
impl Uni {
    pub fn open(uri: impl Into<String>) -> UniBuilder;      // open or create
    pub fn open_existing(uri: impl Into<String>) -> UniBuilder; // NotFound unless a database is stored there (local or object store)
    pub fn create(uri: impl Into<String>) -> UniBuilder;     // error if a database is stored there (an empty dir is fine)
    pub fn temporary() -> UniBuilder;                        // auto-cleaned on drop
    pub fn in_memory() -> UniBuilder;                        // alias for temporary; uses a temporary directory
}

impl UniBuilder {
    pub fn config(mut self, config: UniConfig) -> Self;
    pub fn schema_file(mut self, path: impl AsRef<Path>) -> Self;     // declared at build like load_schema; strict JSON; refused when read_only
    pub fn xervo_catalog(mut self, catalog: Vec<ModelAliasSpec>) -> Self;
    pub fn cloud_storage(mut self, config: CloudStorageConfig) -> Self;    // remote-only or hybrid
    pub fn storage_option(mut self, key: impl Into<String>, value: impl Into<String>) -> Self; // object_store or Lance key, else refused; `lance.<key>` passes through
    pub fn storage_options<K, V>(mut self, options: impl IntoIterator<Item = (K, V)>) -> Self;
    pub fn hybrid(mut self, remote_url: &str) -> Self;        // WAL + IDs local, data remote
    #[deprecated] pub fn remote_storage(self, remote_url: &str, config: CloudStorageConfig) -> Self;
    pub fn read_only(mut self) -> Self;
    pub fn set_aside_stale_wal(mut self) -> Self; // hybrid: move an earlier writer's WAL aside instead of UniError::StaleWal
    pub fn write_lease(mut self, lease: WriteLease) -> Self;
    pub async fn build(self) -> Result<Uni>;
    pub fn build_sync(self) -> Result<Uni>;       // blocks on the shared process-wide IO runtime; panics inside an async context
}
```

---

## 4. Uni (Database Handle)

```rust
impl Uni {
    // Session factories
    pub fn session(&self) -> Session;
    pub fn session_template(&self) -> SessionTemplateBuilder;
    pub fn session_with_credentials(&self, creds: uni_plugin::traits::connector::Credentials) -> Result<Session>; // via registered auth providers

    // Plugins. add_plugin: trust -> ABI (HOST_ABI_MAJORS) -> scope must be instance ->
    // id not installed -> non-optional depends_on installed -> register() staged ->
    // manifest side_effects/determinism/provides checked -> init() -> atomic commit.
    // Refusals: UniError::PluginRefused { plugin, reason: PluginRefusal, message }.
    // shutdown() runs once per successful init(): remove_plugin, reload (old instance),
    // failed commit, and database teardown (reverse install order).
    pub fn add_plugin<P: uni_plugin::Plugin>(&self, plugin: P) -> Result<()>;
    pub fn plugins(&self) -> Vec<(PluginId, PluginHandle, LifecycleState)>; // also guest-loaded plugins
    pub fn plugin(&self, id: &PluginId) -> Option<PluginHandle>;
    pub fn remove_plugin(&self, handle: &PluginHandle) -> Result<()>;       // InUse if a dependent needs it
    pub fn reload<P: uni_plugin::Plugin>(&self, handle: &PluginHandle, new: P) -> Result<PluginHandle>; // refusal keeps the old one
    // Optimizer rules: physical only. Index kinds, collations, logical types: refused (SurfaceUnsupported).
    // Labels served by label_storage are read-only through Cypher/bulk (writes -> InvalidArgument).

    // Schema DDL
    pub fn schema(&self) -> SchemaBuilder<'_>;
    pub async fn load_schema(&self, path: impl AsRef<Path>) -> Result<()>;
    pub async fn save_schema(&self, path: impl AsRef<Path>) -> Result<()>;

    // Schema inspection
    pub async fn label_exists(&self, name: &str) -> Result<bool>;
    pub async fn edge_type_exists(&self, name: &str) -> Result<bool>;
    pub async fn list_labels(&self) -> Result<Vec<String>>;
    pub async fn list_edge_types(&self) -> Result<Vec<String>>;
    pub async fn get_label_info(&self, name: &str) -> Result<Option<LabelInfo>>;
    pub async fn get_edge_type_info(&self, name: &str) -> Result<Option<EdgeTypeInfo>>;

    // Facade accessors
    pub fn rules(&self) -> RuleRegistry<'_>;       // global rule registry
    pub fn compaction(&self) -> Compaction<'_>;
    pub fn indexes(&self) -> Indexes<'_>;
    pub fn functions(&self) -> Functions<'_>;
    pub fn xervo(&self) -> UniXervo;

    // Storage admin
    pub async fn flush(&self) -> Result<()>;
    pub async fn create_snapshot(&self, name: &str) -> Result<String>;
    pub async fn list_snapshots(&self) -> Result<Vec<SnapshotManifest>>;
    pub async fn restore_snapshot(&self, snapshot_id: &str) -> Result<()>; // RestoreBlockedByForks while forks exist
    pub async fn delete_snapshot(&self, snapshot_id: &str) -> Result<()>;
    pub async fn bulk_load_applied(&self, load_id: &str) -> Result<bool>;

    // Forks: see "Fork API" below

    // Metrics & config
    pub fn metrics(&self) -> DatabaseMetrics;
    pub fn config(&self) -> &UniConfig;

    // Lifecycle
    pub async fn shutdown(self) -> Result<()>;
}
```

---

## 5. Session

```rust
impl Session {
    pub fn params(&self) -> Params<'_>;

    // Cypher reads
    pub async fn query(&self, cypher: &str) -> Result<QueryResult>;   // refuses writes
    pub fn query_with(&self, cypher: &str) -> QueryBuilder<'_>;
    pub async fn run(&self, cypher: impl Into<String>) -> Result<QueryResult>; // any statement; writes auto-commit

    // Locy
    pub async fn locy(&self, program: &str) -> Result<LocyResult>;
    pub fn locy_with(&self, program: &str) -> LocyBuilder<'_>;
    pub fn rules(&self) -> RuleRegistry<'_>;
    pub fn compile_locy(&self, program: &str) -> Result<CompiledProgram>;

    // Transaction factories. A transaction resolves plugins as its session does:
    // session.plugin_registry() first, then the instance registry.
    pub async fn tx(&self) -> Result<Transaction>;
    pub fn tx_with(&self) -> TransactionBuilder<'_>;
    pub async fn scratch(&self) -> Result<Transaction>;   // write-isolated; commit() is refused
    pub async fn transact_with_retry<F, T>(&self, opts: RetryOptions, f: F) -> Result<T>
        where F: for<'a> FnMut(&'a Transaction) -> Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>, T: Send;
    pub async fn execute_with_retry(&self, cypher: &str) -> Result<ExecuteResult>;
    pub async fn flush(&self) -> Result<()>;

    // Version pinning
    pub async fn pin_to_version(&mut self, snapshot_id: &str) -> Result<()>;
    pub async fn pin_to_timestamp(&mut self, ts: chrono::DateTime<chrono::Utc>) -> Result<()>;
    pub async fn refresh(&mut self) -> Result<()>;
    pub fn is_pinned(&self) -> bool;

    // Prepared statements
    pub async fn prepare(&self, cypher: &str) -> Result<PreparedQuery>;
    pub async fn prepare_locy(&self, program: &str) -> Result<PreparedLocy>;

    // Hooks: add_hook / remove_hook / list_hooks / clear_hooks are deprecated.
    // Install hooks with db.add_plugin(BuiltinHookPlugin::new(name, Arc::new(hook))).
    // on_execute_start runs once per statement right before execution (not EXPLAIN);
    // on_abort runs once when a tx ends uncommitted; on_analyze / on_plan are never called.

    // Commit notifications
    pub fn watch(&self) -> CommitStream;           // all commits
    pub fn watch_with(&self) -> WatchBuilder;      // filtered/debounced

    // Observability & cancellation
    pub fn id(&self) -> &str;
    pub fn metrics(&self) -> SessionMetrics;
    pub fn capabilities(&self) -> SessionCapabilities; // can_write, can_pin, isolation, ...
    pub fn cancel(&self);                              // cancels the current token, installs a fresh one
    pub fn cancellation_token(&self) -> CancellationToken;

    // Forks: see "Fork API" below
}
```

### Fork API

Full semantics in `forks.md`. Signatures from `crates/uni/src/api/{session,fork,fork_admin}.rs`:

```rust
impl Session {
    pub fn fork(&self, name: impl Into<String>) -> ForkBuilder<'_>;  // .await opens or creates
    pub fn is_forked(&self) -> bool;
    pub fn fork_schema(&self) -> ForkSchemaBuilder<'_>;             // InvalidArgument on a non-forked session
    pub async fn build_fork_local_index(&self, label: &str, column: &str,
        kind: uni_db::store::fork::ForkLocalIndexKind) -> Result<()>;
}
impl ForkBuilder<'_> {          // implements IntoFuture<Output = Result<Session>>
    pub fn new_(self) -> Self;  // must create: ForkAlreadyExists if the name is taken
    pub fn ttl(self, ttl: Duration) -> Self;
}
impl Uni {
    pub async fn list_forks(&self) -> Vec<ForkInfo>;   // active forks this handle knows
    pub async fn fork_info(&self, name: &str) -> Result<ForkInfo>;
    pub async fn check_forks(&self, name: Option<&str>) -> Result<Vec<ForkCheck>>;   // files inherited are there
    pub async fn drop_fork(&self, name: &str) -> Result<()>;
    pub async fn drop_fork_cascade(&self, name: &str) -> Result<()>;
    pub async fn diff_forks(&self, a: &str, b: &str) -> Result<ForkDiff>;
    pub async fn diff_fork_primary(&self, fork_name: &str) -> Result<ForkDiff>;
    pub async fn promote_from_fork(&self, fork_name: &str, patterns: &[PromotePattern]) -> Result<PromoteReport>;
    pub async fn promote_from_fork_with_options(&self, fork_name: &str, patterns: &[PromotePattern],
        options: &PromoteOptions) -> Result<PromoteReport>;
    pub async fn tag_fork(&self, fork_name: &str, tag: &str) -> Result<()>;
    pub async fn untag_fork(&self, fork_name: &str, tag: &str) -> Result<()>;
    pub async fn list_fork_tags(&self, fork_name: &str) -> Result<Vec<String>>;
}
```

`ForkDiff`, `PromotePattern`, `PromoteOptions`, `PromoteReport`, `ForkCheck`, `ForkTableCheck`, `ForkState` are re-exported from `uni_db`; `ForkInfo` is `uni_db::common::core::fork::ForkInfo`.

---

## 6. Transaction

```rust
impl Transaction {
    // Reads (sees shared DB + uncommitted writes)
    pub async fn query(&self, cypher: &str) -> Result<QueryResult>;
    pub fn query_with(&self, cypher: &str) -> TxQueryBuilder<'_>;

    // Writes
    pub async fn execute(&self, cypher: &str) -> Result<ExecuteResult>;
    pub fn execute_with(&self, cypher: &str) -> ExecuteBuilder<'_>;

    // Apply DerivedFactSet
    pub async fn apply(&self, derived: DerivedFactSet) -> Result<ApplyResult>;
    pub fn apply_with(&self, derived: DerivedFactSet) -> ApplyBuilder<'_>;

    // Bulk
    pub async fn bulk_insert_vertices(&self, label: &str, props: Vec<Properties>) -> Result<Vec<Vid>>;
    pub async fn bulk_insert_edges(&self, edge_type: &str, edges: Vec<(Vid, Vid, Properties)>) -> Result<()>;
    pub fn bulk_writer(&self) -> BulkWriterBuilder;
    pub fn appender(&self, label: &str) -> AppenderBuilder;

    // Locy (DERIVE auto-applies to tx's private L0)
    pub async fn locy(&self, program: &str) -> Result<LocyResult>;
    pub fn locy_with(&self, program: &str) -> TxLocyBuilder<'_>;
    pub fn rules(&self) -> RuleRegistry<'_>;

    // Lifecycle (Drop auto-rollbacks if dirty)
    pub async fn commit(mut self) -> Result<CommitResult>;
    pub fn rollback(mut self);
    pub fn is_dirty(&self) -> bool;
    pub fn id(&self) -> &str;
    pub fn started_at_version(&self) -> u64;
    pub fn cancel(&self);
}
```

---

## 7. Query & Execute Builders

### QueryBuilder (`session.query_with()`)

```rust
impl<'a> QueryBuilder<'a> {
    pub fn param<K: Into<String>, V: Into<Value>>(self, key: K, value: V) -> Self;
    pub fn params<'p>(self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self;
    pub fn timeout(self, duration: Duration) -> Self;
    pub fn max_memory(self, bytes: usize) -> Self;
    pub fn cancellation_token(self, token: CancellationToken) -> Self;
    // Terminals
    pub async fn fetch_all(self) -> Result<QueryResult>;
    pub async fn fetch_one(self) -> Result<Option<Row>>;
    pub async fn cursor(self) -> Result<QueryCursor>;
    pub async fn explain(self) -> Result<ExplainOutput>;
    pub async fn profile(self) -> Result<(QueryResult, ProfileOutput)>;
}
```

### LocyBuilder (`session.locy_with()`)

```rust
impl<'a> LocyBuilder<'a> {
    pub fn param(self, name: impl Into<String>, value: impl Into<Value>) -> Self;
    pub fn params<'p>(self, params: impl IntoIterator<Item = (&'p str, Value)>) -> Self;
    pub fn params_map(self, params: HashMap<String, Value>) -> Self;
    pub fn timeout(self, duration: Duration) -> Self;
    pub fn max_iterations(self, n: usize) -> Self;
    pub fn allow_partial(self, allow: bool) -> Self;   // over timeout/max_iterations: partial LocyResult (see .incomplete) instead of LocyIncomplete
    pub fn max_memory(self, bytes: usize) -> Self;
    pub fn cancellation_token(self, token: CancellationToken) -> Self;
    pub fn with_config(self, config: LocyConfig) -> Self;
    pub async fn run(self) -> Result<LocyResult>;
    pub fn explain(self) -> Result<LocyExplainOutput>;  // synchronous
    pub async fn profile(self) -> Result<(LocyResult, LocyProfileOutput)>; // per stratum / rule / iteration
}
```

`.cancellation_token()` here races the token against the whole evaluation, so a long-running fixpoint is cancellable, not merely at statement boundaries. Cancelling yields `UniError::Cancelled`. The same holds for the enclosing scope: `Transaction::cancel()` reaches `tx.locy()` / `tx.locy_with()` and `tx.apply()` in addition to the transaction's Cypher statements.

### Other builders (tx-level)

- **`ExecuteBuilder`** (`tx.execute_with()`): `.param()`, `.params()`, `.timeout()`, `.max_memory()`, `.cancellation_token()` -> `.run()` -> `ExecuteResult` | `.profile()` -> `(ExecuteResult, ProfileOutput)`
- **`TxQueryBuilder`** (`tx.query_with()`): `.param()`, `.timeout()`, `.max_memory()`, `.cancellation_token()` -> `.execute()` / `.fetch_all()` / `.fetch_one()` / `.cursor()` / `.profile()`
- **`ApplyBuilder`** (`tx.apply_with()`): fresh is the default (any commit since the DERIVE was evaluated -> `StaleDerivedFacts`); `.require_fresh()` (explicit default), `.max_version_gap(n)`, `.allow_stale()` -> `.run()` -> `ApplyResult`
- **`TxLocyBuilder`** (`tx.locy_with()`): same as `LocyBuilder` except `.explain()`; `.run()` auto-applies DERIVE to tx's L0
- **`TransactionBuilder`** (`session.tx_with()`): `.timeout(Duration)`, `.isolation(IsolationLevel)` -> `.start()` -> `Transaction`

---

## 8. Schema Types

```rust
impl<'a> SchemaBuilder<'a> {
    pub fn current(&self) -> Arc<Schema>;
    pub fn with_changes(self, changes: Vec<SchemaChange>) -> Self;
    pub fn label(self, name: &str) -> LabelBuilder<'a>;
    pub fn edge_type(self, name: &str, from: &[&str], to: &[&str]) -> EdgeTypeBuilder<'a>;
    pub async fn apply(self) -> Result<()>;
}

impl<'a> LabelBuilder<'a> {
    pub fn property(self, name: &str, data_type: DataType) -> Self;
    pub fn property_nullable(self, name: &str, data_type: DataType) -> Self;
    pub fn vector(self, name: &str, dimensions: usize) -> Self;
    pub fn index(self, property: &str, index_type: IndexType) -> Self;
    pub fn unique(self, properties: &[&str]) -> Self; // UNIQUE constraint `{label}_{props}_unique`, same draft; refused (UniError::Constraint) over existing duplicates
    pub fn done(self) -> SchemaBuilder<'a>;        // return to parent
    pub fn label(self, name: &str) -> LabelBuilder<'a>;   // chain next label
    pub fn edge_type(self, name: &str, from: &[&str], to: &[&str]) -> EdgeTypeBuilder<'a>;
    pub async fn apply(self) -> Result<()>;        // shortcut
}

// EdgeTypeBuilder: same as LabelBuilder minus .vector()/.index() (keeps .unique()), plus same chaining/apply
```

### DataType

```rust
pub enum DataType {
    String, Int32, Int64, Float32, Float64, Bool,
    Timestamp, Date, Time, DateTime, Duration, CypherValue, Bytes,
    Point(PointType),              // Geographic | Cartesian2D | Cartesian3D
    Vector { dimensions: usize }, SparseVector { dimensions: usize }, BinaryVector { dimensions: usize },
    Btic,
    Crdt(CrdtType),                // GCounter | GSet | ORSet | LWWRegister | LWWMap | Rga | VectorClock | VCRegister
    List(Box<DataType>),
    Map(Box<DataType>, Box<DataType>),
}
```

### IndexType

```rust
pub enum IndexType {
    Vector(VectorIndexCfg),  FullText,  FullTextWithAnalyzer(AnalyzerConfig),
    Scalar(ScalarType),  Inverted(InvertedIndexConfig),
    Sparse { dimensions: usize, quantize: bool, embedding: Option<EmbeddingCfg>, idf: bool },
}
pub struct VectorIndexCfg {
    pub algorithm: VectorAlgo,  // Flat | IvfFlat | IvfPq | IvfSq | IvfRq | HnswFlat | Hnsw | HnswSq | HnswPq | Muvera
    pub metric: VectorMetric,   // Cosine | L2 | Dot | L1
    pub embedding: Option<EmbeddingCfg>,
}
pub enum ScalarType { BTree, Hash, Bitmap, LabelList }
```

### SchemaChange

```rust
pub enum SchemaChange {
    AddLabel { name, description: Option<String> },
    AddProperty { label_or_type, name, data_type: DataType, nullable: bool, description: Option<String> },
    AddIndex(IndexDefinition),
    AddEdgeType { name, from_labels: Vec<String>, to_labels: Vec<String>, description: Option<String> },
    AddUniqueConstraint { target: ConstraintTarget, properties: Vec<String> },   // applied after the other changes
}
```

---

## 9. BulkWriter & StreamingAppender

### BulkWriterBuilder (`tx.bulk_writer()`)

```rust
impl BulkWriterBuilder {
    pub fn defer_vector_indexes(self, defer: bool) -> Self;   // true: background rebuild; unset follows async_indexes
    pub fn defer_scalar_indexes(self, defer: bool) -> Self;   // same, for every non-vector index
    pub fn batch_size(self, size: usize) -> Self;             // default: 10,000
    pub fn on_progress<F: Fn(BulkProgress) + Send + 'static>(self, f: F) -> Self;
    pub fn async_indexes(self, async_: bool) -> Self;         // default for unset defer_* flags; default false
    pub fn validate_constraints(self, validate: bool) -> Self;
    pub fn max_buffer_size_bytes(self, size: usize) -> Self;
    pub fn build(self) -> Result<BulkWriter>;
}
```

### BulkWriter

```rust
impl BulkWriter {
    pub async fn insert_vertices(&mut self, label: &str, vertices: impl IntoArrow) -> Result<Vec<Vid>>;
    pub async fn insert_edges(&mut self, edge_type: &str, edges: Vec<EdgeData>) -> Result<Vec<Eid>>;
    pub async fn commit(mut self) -> Result<BulkStats>;
    pub async fn abort(mut self) -> Result<()>;
    pub fn stats(&self) -> &BulkStats;
}
```

**Gotcha:** `insert_vertices` applies defaults, the declared form (float list -> `Vector`, CRDT validated) and **auto-embedding** as a Cypher `CREATE` does; with an `embedding` index config and no Xervo runtime it errors (supply the vector or configure a runtime). Vector dimensions are checked even with `validate_constraints(false)`. A call refused before it takes its rows has no effect; one that fails while storing them ends the load (`UniError::BulkLoadFailed` from every later call, `commit()` included), as any failed `append` does.

**Gotcha:** BulkWriter rows are staged and become visible only at `commit()`; `abort()` discards everything the load wrote. **A load does not belong to its transaction**: `commit()` (or `finish()` of an appender) alone makes it durable and visible; `tx.commit()` adds nothing to it and `tx.rollback()` does not undo it. `load_id()` names the load; after a crash or an ambiguous commit, `db.bulk_load_applied(id)` says whether it was applied.

### StreamingAppender (`tx.appender(label)`)

```rust
impl AppenderBuilder {
    pub fn batch_size(self, size: usize) -> Self;
    pub fn defer_vector_indexes(self, defer: bool) -> Self;   // default: rebuilt before finish()
    pub fn defer_scalar_indexes(self, defer: bool) -> Self;
    pub fn max_buffer_size_bytes(self, size: usize) -> Self;
    pub fn build(self) -> Result<StreamingAppender>;
}
impl StreamingAppender {
    pub async fn append(&mut self, properties: impl Into<HashMap<String, Value>>) -> Result<()>;
    pub async fn write_batch(&mut self, batch: &RecordBatch) -> Result<()>;
    pub async fn finish(mut self) -> Result<BulkStats>;
    pub async fn abort(mut self) -> Result<()>;
    pub fn buffered_count(&self) -> usize;
}
```

**Supporting types:** `EdgeData { src_vid, dst_vid, properties }`, `BulkStats { vertices_inserted, edges_inserted, indexes_rebuilt, duration, index_build_duration, index_task_ids, indexes_pending, load_id, warnings }`.

---

## 10. Facade Types

### Params (`session.params()`)

```rust
impl<'a> Params<'a> {
    pub fn set<K: Into<String>, V: Into<Value>>(&self, key: K, value: V);
    pub fn get(&self, key: &str) -> Option<Value>;
    pub fn unset(&self, key: &str) -> Option<Value>;
    pub fn get_all(&self) -> HashMap<String, Value>;
    pub fn set_all<I, K, V>(&self, params: I)
        where I: IntoIterator<Item = (K, V)>, K: Into<String>, V: Into<Value>;
}
```

### RuleRegistry (`db.rules()` / `session.rules()` / `tx.rules()`)

```rust
impl<'a> RuleRegistry<'a> {
    pub async fn register(&self, program: &str) -> Result<()>;
    pub async fn remove(&self, name: &str) -> Result<bool>;
    pub fn list(&self) -> Vec<String>;
    pub fn get(&self, name: &str) -> Option<RuleInfo>;   // { name, clause_count, is_recursive }
    pub async fn clear(&self) -> Result<()>;
    pub fn count(&self) -> usize;
}
```

### Compaction (`db.compaction()`)

`.compact(name)` -> `CompactionStats`, `.wait()` -- waits for background tasks.

### Indexes (`db.indexes()`)

`.list(label: Option<&str>)`, `.rebuild(label, background)` -> `Option<task_id>`, `.rebuild_status()`, `.retry_failed()`.

### Functions (`db.functions()`)

`.register(name, |&[Value]| -> Result<Value>)`, `.remove(name)`, `.list()`.

`UniBuilder::function(name, f)` registers one before the open, so trigger predicates calling it compile during WAL recovery; `db.recovery_trigger_skips()` lists the triggers that did not fire for the recovered commits.

### UniXervo (`db.xervo()`)

`.is_available()`, `.embed(alias, texts)` -> `Vec<Vec<f32>>`, `.generate(alias, messages, options)`, `.generate_text(alias, messages, options)`.

---

## 11. Result Types

### QueryResult / Row

```rust
impl QueryResult {
    pub fn columns(&self) -> &[String];
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
    pub fn rows(&self) -> &[Row];
    pub fn into_rows(self) -> Vec<Row>;
    pub fn iter(&self) -> impl Iterator<Item = &Row>;
    pub fn warnings(&self) -> &[QueryWarning];
    pub fn metrics(&self) -> &QueryMetrics;
}
impl Row {
    pub fn get<T: FromValue>(&self, column: &str) -> Result<T>;
    pub fn get_idx<T: FromValue>(&self, index: usize) -> Result<T>;
    pub fn try_get<T: FromValue>(&self, column: &str) -> Option<T>;
    pub fn value(&self, column: &str) -> Option<&Value>;
    pub fn columns(&self) -> &[String];
    pub fn values(&self) -> &[Value];
    pub fn as_map(&self) -> HashMap<&str, &Value>;
    pub fn to_json(&self) -> serde_json::Value;
}
```

### Value / Node / Edge / Path

```rust
pub enum Value {
    Null, Bool(bool), Int(i64), Float(f64), String(String), Bytes(Vec<u8>),
    List(Vec<Value>), Map(HashMap<String, Value>),
    Node(Node), Edge(Edge), Path(Path), Vector(Vec<f32>),
    SparseVector { indices: Vec<u32>, values: Vec<f32> }, BinaryVector(Vec<u8>),
    Temporal(TemporalValue),
}
pub struct Node { pub vid: Vid, pub labels: Vec<String>, pub properties: HashMap<String, Value> }
pub struct Edge { pub eid: Eid, pub edge_type: String, pub src: Vid, pub dst: Vid, pub properties: HashMap<String, Value> }
pub struct Path { pub nodes: Vec<Node>, pub edges: Vec<Edge> }
```

### ExecuteResult

```rust
impl ExecuteResult {
    pub fn affected_rows(&self) -> usize;
    pub fn nodes_created(&self) -> usize;       pub fn nodes_deleted(&self) -> usize;
    pub fn relationships_created(&self) -> usize;  pub fn relationships_deleted(&self) -> usize;
    pub fn properties_set(&self) -> usize;     pub fn properties_removed(&self) -> usize;
    pub fn labels_added(&self) -> usize;        pub fn labels_removed(&self) -> usize;
    pub fn metrics(&self) -> &QueryMetrics;
}
```

### CommitResult / ApplyResult

```rust
pub struct CommitResult {
    pub mutations_committed: usize, pub rules_promoted: usize,
    pub version: u64, pub started_at_version: u64, pub wal_lsn: u64,
    pub duration: Duration, pub rule_promotion_errors: Vec<RulePromotionError>,
}
impl CommitResult { pub fn version_gap(&self) -> u64; }

pub struct ApplyResult {
    pub facts_applied: usize,
    pub facts_unmatched: usize, // changes that matched nothing in the snapshot
    pub version_gap: u64,
    pub warnings: Vec<QueryWarning>,
}
```

### QueryMetrics / QueryCursor

`QueryMetrics` fields: `parse_time`, `plan_time`, `exec_time`, `total_time`, `rows_returned`, `rows_scanned`, `bytes_read`, `plan_cache_hit`, `l0_reads`, `storage_reads`, `cache_hits`.

`QueryCursor`: `.columns()`, `.next_batch()` -> `Option<Result<Vec<Row>>>`, `.collect_remaining()` -> `Result<Vec<Row>>`.

### ProfileOutput / OperatorStats (`.profile()`)

```rust
pub struct ProfileOutput {
    pub explain: ExplainOutput,
    pub runtime_stats: Vec<OperatorStats>,
    pub total_time_ms: u64,
    pub peak_memory_bytes: usize,        // memory reserved from the query's pools, not RSS
    pub logical_planning_ms: f64,        // not part of total_time_ms
    pub physical_planning_ms: f64,       // includes execution-time sub-plans
    pub physical_plans: u64,
}
pub struct OperatorStats {
    pub operator: String,
    pub actual_rows: Option<usize>,      // None = not measured; never a stand-in for 0
    pub time_ms: Option<f64>,            // own compute time, children excluded; None = unmeasured or known wrong
    pub memory_bytes: usize,             // always 0 for now; use peak_memory_bytes
    pub index_hits: Option<usize>,
    pub index_misses: Option<usize>,
}
```

Treat `None` as "unknown", not zero: an operator that ran and produced nothing reports `Some(0)`. `time_ms` is `None` for a full sort and for hash, cross and nested-loop joins, whose figures would include their build side.

---

## 12. Locy Types

### LocyResult (API wrapper -- Deref to inner)

```rust
// API wrapper
impl LocyResult {
    pub fn metrics(&self) -> &QueryMetrics;
    pub fn derived(&self) -> Option<&DerivedFactSet>;
    pub fn into_inner(self) -> uni_locy::LocyResult;
    pub fn into_parts(self) -> (uni_locy::LocyResult, QueryMetrics);
}
// Inner (via Deref)
impl LocyResult {
    pub async fn derived_rules(&self) -> Result<&HashMap<String, Vec<FactRow>>>;
    pub async fn derived_rule(&self, rule: &str) -> Result<Option<&Vec<FactRow>>>;
    pub fn evaluated_rules(&self) -> &HashMap<String, Vec<FactRow>>;
    pub fn lazily_derived_rules(&self) -> &[String];
    pub fn rows(&self) -> Option<&Vec<FactRow>>;
    pub fn columns(&self) -> Option<Vec<String>>;
    pub fn stats(&self) -> &LocyStats;
    pub fn iterations(&self) -> usize;
    pub fn warnings(&self) -> &[RuntimeWarning];
    pub fn has_warning(&self, code: &RuntimeWarningCode) -> bool;
}
// Inner public fields include:
//   compile_warnings: Vec<CompilerWarning>        compiler warnings carried onto the result
//   approximate_groups: HashMap<String, Vec<String>>  groups where BDD fell back to independence
//   derived_fact_set: Option<DerivedFactSet>      session-level DERIVE, not yet applied
//   incomplete: Option<LocyIncomplete>            Some only on the allow_partial path
pub type FactRow = HashMap<String, Value>;
```

### DerivedFactSet

```rust
pub struct DerivedFactSet {
    pub vertices: HashMap<String, Vec<Properties>>,
    pub edges: Vec<DerivedEdge>,
    pub stats: LocyStats,
    pub evaluated_at_version: u64,
}
impl DerivedFactSet { pub fn fact_count(&self) -> usize; pub fn is_empty(&self) -> bool; }
```

### LocyStats

```rust
pub struct LocyStats {
    pub strata_evaluated: usize, pub total_iterations: usize,
    pub derived_nodes: usize, pub derived_edges: usize,
    pub evaluation_time: Duration, pub queries_executed: usize,
    pub mutations_executed: usize, pub peak_memory_bytes: usize,
    // ASSUME / ABDUCE re-evaluations, summed
    pub hypothetical_strata_evaluated: usize, pub hypothetical_strata_reused: usize,
    pub hypothetical_facts_derived: usize,
    // re-derivations after an earlier command in the program wrote
    pub sequenced_strata_evaluated: usize, pub sequenced_strata_reused: usize,
}
```

### CommandResult

Variants: `Query(Vec<FactRow>)`, `Assume { results: Vec<CommandResult>, derived: HashMap<String, Vec<FactRow>> }`, `Explain(DerivationNode)`, `Abduce(AbductionResult)`, `Derive { affected }`, `Cypher(Vec<FactRow>)`, `Calibrate(CalibrationResult)`, `Validate(ValidationResult)`. Accessors: `.as_explain()`, `.as_query()`, `.as_abduce()`, `.as_assume()`, `.rows()` (searches an `Assume` depth first).

### DerivationNode

Fields: `rule`, `clause_index`, `priority`, `bindings: HashMap<String, Value>`, `along_values`, `children: Vec<DerivationNode>`, `graph_fact`, `approximate`, `proof_probability`, `neural_calls: Vec<NeuralProvenance>`.

### RuntimeWarning

Fields: `code: RuntimeWarningCode`, `message`, `rule_name`, `variable_count: Option<usize>`, `key_group: Option<String>`, `probability: Option<ProbabilityDiagnostic>` (shared-dependency codes only). Codes: `SharedProbabilisticDependency`, `SharedDependencyResolved` (informational), `BddLimitExceeded`, `CrossGroupCorrelationNotExact`, `FuzzyNotProbabilistic`, `EntityHydrationIncomplete`, `TopKPruningCrossedDependency`, `ProbabilityReadNotFactor`.

---

## 13. Configuration

`partial_lance_writes` is a deprecated no-op. Defaults and field semantics are
documented in `crates/uni-common/src/config.rs` and the website configuration
reference. `Uni::in_memory()` is an alias for a temporary-directory database.

`cache_size` is a byte budget for cached adjacency CSRs no running query is
reading (evicted least recently used first, shared with forks and pinned
views; watch `db.metrics().adjacency_cache_*`), and separately for cached
property values. `max_frontier_size` caps one variable-length BFS frontier
(default 1,000,000; past it the query warns its results are incomplete).

```rust
pub struct UniConfig {
    pub cache_size: usize,
    pub parallelism: usize,
    pub batch_size: usize,
    pub execution_batch_size: Option<usize>,
    pub max_frontier_size: usize,
    pub auto_flush_threshold: usize,
    pub commit_channel_capacity: usize,
    pub auto_flush_interval: Option<Duration>,
    pub auto_flush_min_mutations: usize,
    pub wal_enabled: bool,
    pub compaction: CompactionConfig,
    pub throttle: WriteThrottleConfig,
    pub file_sandbox: FileSandboxConfig,
    pub query_timeout: Duration,
    pub commit_timeout: Duration,
    pub max_query_memory: usize,
    pub regex_backtrack_limit: usize,
    pub max_transaction_memory: usize,
    pub max_compaction_rows: usize,
    pub max_recursive_cte_iterations: usize,
    pub vector_knn_default_k: usize,
    pub lance_metadata_cache_bytes: Option<usize>,
    pub lance_index_cache_bytes: Option<usize>,
    pub object_store: ObjectStoreConfig,
    pub writer_lease: WriterLeaseConfig, // single-writer lease and lock timing
    pub index_rebuild: IndexRebuildConfig,
    pub strict_schema: bool,
    pub partial_lance_writes: bool,
    pub defer_embeddings: bool,
    pub fork_fragment_warn_threshold: usize,
    pub tx_id_reservoir_batch: usize,
    pub async_flush_enabled: bool,
    pub max_pending_flushes: usize,
    pub flush_stream_timeout: Duration,
    pub drop_fork_drain_timeout: Duration,
    pub flush_drain_timeout: Duration,
    pub read_cut_refresh: Option<Duration>, // read-only handles: how often to pick up new flushes (None: every query locally, 1 s remote)
    pub max_forks: Option<usize>,
    pub fork_default_ttl: Option<Duration>,
    pub fork_sweeper_interval: Duration,
    pub disable_fork_sweeper: bool,
    pub fork_index_build_threshold: u64,
    pub fork_index_builder_interval: Duration,
    pub disable_fork_index_builder: bool,
    pub ssi_enabled: bool,
    pub ec_flush_interval: Duration,
    pub ec_flush_threshold: usize,
    pub crdt_decode_mode: CrdtDecodeMode, // Strict (default): invalid stored CRDT errors; Lenient: logged, returned unchanged
    pub plugin_limits: PluginLimits, // default and ceiling of each guest plugin call (time, fuel, memory, output, depth, concurrency); unset: runtime defaults
    pub plugin_runtime_limits: PluginRuntimeLimits, // per runtime (rhai, wasm, extism, python): inherit, lift or replace each limit of plugin_limits
}
```

| Sub-config | Key fields |
|---|---|
| `CompactionConfig` | `enabled`, `max_l1_runs`, `max_l1_size_bytes`, `max_l1_age`, `check_interval`, `frozen_segments_compact_threshold`, `version_retention`; `worker_threads` is deprecated and only `1` is accepted |
| `WriteThrottleConfig` | `soft_limit`, `hard_limit`, `base_delay` |
| `IndexRebuildConfig` | `max_retries`, `retry_delay`, `growth_trigger_ratio`, `max_index_age`, `auto_rebuild_enabled` |
| `ObjectStoreConfig` | `connect_timeout`, `read_timeout`, `write_timeout`, `max_retries` |
| `FileSandboxConfig` | `enabled`, `allowed_paths: Vec<PathBuf>` |
| `CloudStorageConfig` | `S3 { bucket, region, endpoint, ... }`, `Gcs { bucket, ... }`, `Azure { container, account, ... }` |

Convenience: `CloudStorageConfig::s3_from_env(bucket)`, `::gcs_from_env(bucket)`, `::azure_from_env(container) -> anyhow::Result<Self>`. None is needed to open a store: unset fields fall back to the environment.

---

## 14. Blocking API

Entry point: `UniSync::new(Uni::open("./db").build_sync()?)?` or `UniSync::in_memory()`.

| Async | Sync |
|---|---|
| `Uni` | `UniSync` |
| `Session` | `SessionSync<'a>` |
| `Transaction` | `TransactionSync<'a>` |
| `QueryBuilder` | `QueryBuilderSync<'s, 'a>` |
| `LocyBuilder` | `LocyBuilderSync<'s, 'a>` |
| `ExecuteBuilder` | `ExecuteBuilderSync<'t, 'a>` |
| `TxQueryBuilder` | `TxQueryBuilderSync<'t, 'a>` |
| `SchemaBuilder` / `LabelBuilder` / `EdgeTypeBuilder` | `*Sync<'a>` variants |

All sync types mirror their async counterpart; `async fn` becomes `fn`.

---

## 15. Error Types

```rust
#[non_exhaustive]
pub enum UniError {
    // Resource
    NotFound { path }, LabelNotFound { label, similar }, EdgeTypeNotFound { edge_type, similar },   // similar: Option<String>, the name in another case
    PropertyNotFound { property, entity_type, label }, IndexNotFound { index },
    SnapshotNotFound { snapshot_id },
    // Schema
    Schema { message }, LabelAlreadyExists { label }, EdgeTypeAlreadyExists { edge_type },
    InvalidIdentifier { name, reason },
    // Query
    Parse { message, position, line, column, context },
    Query { message, query }, Type { expected, actual }, InvalidArgument { arg, message },
    // Transaction
    Transaction { message }, TransactionConflict { message }, TransactionAlreadyCompleted,
    TransactionExpired { tx_id, hint }, CommitTimeout { tx_id, hint },
    SerializationConflict { message }, ConstraintConflict { message }, TransactionRollbackOnly,
    LockTimeout { timeout_ms }, StoreRestored,
    // Schema: ALTER .. RENAME / DROP PROPERTY refused; blockers name what is in the way
    PropertyChangeBlocked { entity, property, change, blockers },
    // Access control
    ReadOnly { operation }, PermissionDenied { action }, DatabaseLocked /* never raised */,
    // Single writer and hybrid lineage
    StoreLocked { store, holder }, WriterFenced { reason }, StaleWal { store, wal, segments },
    WriteContextAlreadyActive { session_id, hint },
    // Resource limits
    MemoryLimitExceeded { limit_bytes, message }, Timeout { timeout_ms }, Cancelled,
    // Locy
    StaleDerivedFacts { version_gap }, RuleConflict { rule_name }, LocyIncomplete { detail },
    // Other
    HookRejected { message }, Constraint { message },
    Storage { message, source }, Io(std::io::Error), Internal(anyhow::Error),
    // ... plus fork (ForkNotFound, ForkInUse, ...), bulk-load, trigger, auth and
    // other variants: see crates/uni-common/src/api/error.rs
}
```

---

## 16. Examples

### Schema + parameterized query

```rust
let db = Uni::open("./products").build().await?;
db.schema()
    .label("Product")
        .property("name", DataType::String)
        .property("price", DataType::Float64)
        .property_nullable("embedding", DataType::Vector { dimensions: 384 })
        .index("name", IndexType::Scalar(ScalarType::BTree))
    .apply().await?;

let session = db.session();
let tx = session.tx().await?;
tx.execute_with("CREATE (:Product {name: $name, price: $price})")
    .param("name", "Widget").param("price", 9.99).run().await?;
tx.commit().await?;

let result = session.query_with("MATCH (p:Product) WHERE p.price < $max RETURN p.name, p.price")
    .param("max", 20.0).timeout(Duration::from_secs(5)).fetch_all().await?;
```

### Bulk loading

```rust
let tx = session.tx().await?;
let mut writer = tx.bulk_writer()
    .batch_size(50_000)
    .defer_vector_indexes(true)
    .on_progress(|p| eprintln!("Loaded {} rows", p.rows_processed))
    .build()?;
writer.insert_vertices("Product", rows).await?;
let stats = writer.commit().await?;
println!("Inserted {} vertices in {:?}", stats.vertices_inserted, stats.duration);
```

### Locy with parameters

Bind parameters on the builder (`$threshold` below). Session parameters set with `session.params().set(..)` are visible to every statement and Locy program of the session as `$session.<key>`, in its transactions too; a `session` map bound on the builder wins key by key.

```rust
let result = session.locy_with(r#"
    CREATE RULE high_score AS
        MATCH (n:Product) WHERE n.score > $threshold
        YIELD KEY n
    QUERY high_score RETURN n
"#).param("threshold", 0.8).timeout(Duration::from_secs(30)).max_iterations(100).run().await?;
for fact in result.rows().unwrap_or(&vec![]) {
    println!("{:?}", fact["n"]);
}
```
