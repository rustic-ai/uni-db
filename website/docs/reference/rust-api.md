# Rust API Reference

Reference for the current Uni 7.1.1 source API. Consult Rustdoc for the full
public surface; this page explains the main types and workflows. [Errors](errors.md) lists every
variant of `UniError`, [Configuration](configuration.md) every field of `UniConfig`.

## Quick Start

```rust
use uni_db::{Uni, Value};

#[tokio::main]
async fn main() -> uni_db::Result<()> {
    // Open or create a database
    let db = Uni::open("./my-graph").build().await?;

    // Define the schema. `property` declares a value that every write must
    // supply, `property_nullable` one that may be left out.
    db.schema()
        .label("Person")
            .property("name", uni_db::DataType::String)
            .property_nullable("age", uni_db::DataType::Int64)
        .edge_type("KNOWS", &["Person"], &["Person"])
            .property_nullable("since", uni_db::DataType::Date)
        .apply()
        .await?;

    // All data access goes through Sessions
    let session = db.session();

    // Read with Cypher
    let results = session.query("MATCH (p:Person) RETURN p.name, p.age").await?;
    for row in results.rows() {
        let name: String = row.get("p.name")?;
        println!("{name}");
    }

    // Write through Transactions
    let tx = session.tx().await?;
    tx.execute("CREATE (:Person {name: 'Alice', age: 30})").await?;
    let result = tx.commit().await?;
    println!("Committed {} mutations at version {}", result.mutations_committed, result.version);

    db.shutdown().await?;
    Ok(())
}
```

---

## Architecture Overview

Uni uses a three-tier access model:

```
Uni  (lifecycle / admin)
 |
 +-- Session  (read scope, cheap to create)
      |
      +-- Transaction  (write scope, ACID)
```

- **`Uni`** -- lifecycle handle. Creates sessions, manages schema, provides database-level metrics. Does **not** execute queries directly.
- **`Session`** -- primary read scope. Executes Cypher queries, evaluates Locy programs, holds scoped parameters and rule registries, creates transactions. Cheap, synchronous, infallible to create.
- **`Transaction`** -- explicit write scope. Executes mutations in a private L0 buffer with commit-time serialization. Changes are isolated until `commit()`.

---

## Uni

The top-level database handle. Created via builder methods.

### Opening a Database

```rust
// Open or create at path
let db = Uni::open("./my-graph").build().await?;

// Open existing only: fails with NotFound when no database is stored there
// (a missing or empty directory, or an empty object-store prefix)
let db = Uni::open_existing("./my-graph").build().await?;

// Create new: fails when a database is already stored there (an empty
// directory or prefix is fine)
let db = Uni::create("./new-graph").build().await?;

// In-memory / temporary database
let db = Uni::in_memory().build().await?;
let db = Uni::temporary().build().await?;
```

### Factory Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `session()` | `Session` | Create a new session. Cheap, sync, infallible. |
| `session_template()` | `SessionTemplateBuilder` | Create a pre-configured session factory. |
| `session_with_credentials(creds)` | `Result<Session>` | A session for the principal that the registered `AuthProvider`s make of `Credentials`. `AuthenticationFailed` if none accepts them. Authorization policies judge its statements by that principal. |
| `schema()` | `SchemaBuilder` | Start building schema changes. |
| `rules()` | `RuleRegistry` | Access global Locy rule registry. |

### Admin / Lifecycle

| Method | Returns | Description |
|--------|---------|-------------|
| `metrics()` | `DatabaseMetrics` | Snapshot database-level metrics (sync, cheap). |
| `flush()` | `Result<()>` | Flush L0 buffer to persistent L1 storage. |
| `create_snapshot(name)` | `Result<String>` | Create a named point-in-time snapshot. Returns snapshot ID. |
| `list_snapshots()` | `Result<Vec<SnapshotManifest>>` | List all available snapshots. |
| `restore_snapshot(id)` | `Result<()>` | Restore the database (data and schema) to a snapshot taken with `create_snapshot`, at once and on disk. |
| `delete_snapshot(id)` | `Result<()>` | Delete a snapshot and release the storage versions it pins, so compaction reclaims them. |
| `shutdown()` | `Result<()>` | Graceful shutdown: flush data, stop background tasks, release the writer lease. Consumes the handle. Returns a failed final flush's error (the commits stay in the WAL); the tasks stop and the lease is released either way. |
| `shutdown_in_place()` | `Result<()>` | As `shutdown()`, without consuming the handle (for a shared `Arc<Uni>`). |
| `uri()` | `&str` | Path or URI backing the database (the scratch directory for `temporary()`). |
| `background_task_count()` | `usize` | Number of tracked background tasks still running. |
| `bulk_load_applied(load_id)` | `Result<bool>` | Whether the bulk load `load_id` reached its commit point. |
| `xervo()` | `UniXervo` | Access embedding, generation and NLP operations. |
| `config()` | `&UniConfig` | Get current configuration. |
| `write_lease()` | `Option<&WriteLease>` | Get write lease configuration, if any. |
| `compaction()` | `Compaction` | Access compaction operations. |
| `indexes()` | `Indexes` | Access index management operations. |
| `functions()` | `Functions` | Access custom Cypher function management. |
| `recovery_trigger_skips()` | `Vec<RecoveryTriggerSkip>` | Triggers that did not fire for the commits this open recovered from the write-ahead log, and why. |
| `periodic_schedule(id, schedule)` | `Result<()>` | Run a registered `BackgroundJobProvider` on a `Schedule`, as `CALL uni.periodic.schedule` does. |
| `periodic_cancel(&id)` | `Result<bool>` | Cancel a scheduled job; whether there was one. |
| `periodic_list()` | `Vec<SchedulerJobRecord>` | Every known job and its state. |

### Forks (admin)

All `async`. Forks are created and opened through `Session::fork`.

| Method | Returns | Description |
|--------|---------|-------------|
| `list_forks()` | `Vec<ForkInfo>` | Every known fork. |
| `fork_info(name)` | `Result<ForkInfo>` | One fork's metadata (`UniError::ForkNotFound` if absent). |
| `check_forks(name)` | `Result<Vec<ForkCheck>>` | Whether the fork `name`, or with `None` every active fork, finds the files it inherited. Opens no fork and changes nothing. A read of a fork that needs a missing file fails with `UniError::ForkDamaged { name, state, tables, missing }`. See [Moving and copying a store](../features/forks.md#moving-and-copying-a-store). |
| `drop_fork(name)` / `drop_fork_cascade(name)` | `Result<()>` | Drop a leaf fork / a fork and its subtree. A tagged fork (anywhere in the subtree) is refused with `UniError::ForkTagged { name, tags }`, and nothing is tombstoned. |
| `tag_fork(fork, tag)` / `untag_fork(fork, tag)` | `Result<()>` | Flush the fork and pin its current version / remove the fork's own tag. A tagged fork cannot be dropped: untag first. `tag_fork` errors with `ForkLifecycle { stage: "tag" }` on a fork with no branched datasets. |
| `list_fork_tags(fork)` | `Result<Vec<String>>` | This fork's tags; never another fork's tag of the same name. |
| `diff_fork_primary(fork)` / `diff_forks(a, b)` | `Result<ForkDiff>` | Content diff against primary or another fork. Edited rows pair into `changed` by `(label, ext_id)`, and by inherited VID / EID when one side is the other's ancestor. |
| `promote_from_fork(fork, &patterns)` | `Result<PromoteReport>` | Apply fork changes to primary in one transaction. `ReadOnly` on a read-only handle. |
| `promote_from_fork_with_options(fork, &patterns, &options)` | `Result<PromoteReport>` | As above, with `PromoteOptions`. |

`PromotePattern::label(name)` and `PromotePattern::edge_type(name)` select rows;
`.where_clause(expr)` narrows them by a Cypher condition over `n`, or over `r`, `a` and `b`.

**`PromoteOptions`:**

| Constructor or setter | Effect |
|--------|-------------|
| `insert_only()`, `default()` | Only add rows that primary lacks. What `promote_from_fork` does. |
| `with_upsert()` | Update a vertex that primary has under the same label and `ext_id`. The fork's row wins. |
| `with_merge()` | As `with_upsert()`; also delete on primary what the fork deleted, and find rows that both sides changed since the fork. |
| `on_conflict(policy)` | For such a row: `ConflictPolicy::Skip` (default) keeps primary's, `ConflictPolicy::Overwrite` takes the fork's. |

### Plugins

| Method | Description |
|--------|-------------|
| `add_plugin(plugin)` | Install a compiled-in `uni_plugin::Plugin`: trust, ABI, `scope = instance`, duplicate-id and dependency checks, `register()`, manifest checks, `init()`, atomic commit. A refusal is `UniError::PluginRefused { plugin, reason, message }` and installs nothing. See [Lifecycle](../plugins/authoring-rust.md#lifecycle). |
| `plugins()` | `Vec<(PluginId, PluginHandle, LifecycleState)>` of installed plugins, guest-loaded ones included (built-ins are not listed). |
| `plugin(id)` | `Option<PluginHandle>` for an installed id. |
| `remove_plugin(handle)` | Unregister a plugin and run its `shutdown()`. Refused (`InUse`) while another plugin depends on it; `NotInstalled` for an unknown id. |
| `reload(handle, plugin)` | Swap in a new instance under the same id; returns the new `PluginHandle`. Any refusal leaves the old plugin installed and active. A guest-loaded plugin cannot be reloaded this way (`GuestReload`). |
| `load_rhai_plugin(loader, script, registrar_caps)` | Load a Rhai script plugin (`rhai-plugins` feature). |
| `load_wasm_component(loader, bytes, host_grants, registrar_caps)` | Load a WASM component plugin (`wasm-plugins` feature). |
| `load_wasm_extism(loader, bytes, host_grants, registrar_caps)` | Load an Extism plugin (`extism-plugins` feature). |
| `load_python_plugin(py, loader, module_src, module_name, registrar_caps)` | Load a Python plugin (`pyo3-plugins` feature). |

### Schema Introspection

| Method | Returns | Description |
|--------|---------|-------------|
| `label_exists(name)` | `Result<bool>` | Check if a label exists in the schema. |
| `edge_type_exists(name)` | `Result<bool>` | Check if an edge type exists. |
| `list_labels()` | `Result<Vec<String>>` | List all label names (schema + data). |
| `list_edge_types()` | `Result<Vec<String>>` | List all edge type names. |
| `get_label_info(name)` | `Result<Option<LabelInfo>>` | Detailed label info (properties, indexes, constraints, count). |
| `get_edge_type_info(name)` | `Result<Option<EdgeTypeInfo>>` | Detailed edge type info. |
| `load_schema(path)` | `Result<()>` | Declare the schema in a JSON file (the form of `catalog/schema.json`). Decoded strictly: a key the format lacks is refused, naming its path. |
| `save_schema(path)` | `Result<()>` | Save current schema to a JSON file. |

---

## UniBuilder

Returned by `Uni::open()`, `Uni::create()`, etc. Configures the database before opening.

```rust
let db = Uni::open("./my-graph")
    .schema_file("schema.json")
    .config(UniConfig::default())
    .read_only()
    .write_lease(WriteLease::Local)
    .hybrid("s3://bucket/data")
    .cloud_storage(cloud_config)
    .build()
    .await?;
```

| Method | Description |
|--------|-------------|
| `schema_file(path)` | Declare the schema in a JSON file (the form of `catalog/schema.json`) when the database opens, as `load_schema` does. The file is decoded strictly: a key the format lacks fails `build()`, as do an unreadable file, a refused declaration, and a `read_only()` handle. |
| `config(config)` | Set `UniConfig` options (includes `strict_schema`, timeouts, cache, etc.). |
| `function(name, f)` | Register a scalar function before the database opens, as `db.functions().register(name, f)` does afterwards. Needed when the predicate of a trigger calls it: recovery fires triggers during the open. |
| `read_only()` | Open in read-only mode (no writer created). |
| `set_aside_stale_wal()` | Hybrid mode: when the local WAL belongs to an earlier writer of the store (`UniError::StaleWal`), move it to `wal_set_aside/` and open. |
| `write_lease(lease)` | Set write lease strategy for multi-agent access. |
| `xervo_catalog(catalog)` | Set Uni-Xervo model catalog. |
| `xervo_runtime(runtime)` | Set pre-built Xervo `ModelRuntime` directly (for testing or advanced use). |
| `cloud_storage(config)` | Typed object-store configuration (endpoint, credentials, region) for a remote-only or hybrid store. |
| `storage_option(key, value)` / `storage_options(map)` | Raw storage options for an object-store URI, passed to both storage clients; highest precedence. A key must be an `object_store` option of the URI's provider (aliases included) or a Lance storage option (`allow_http`, `block_size`, `download_retry_count`, `client_max_retries`, `client_retry_timeout`, `expires_at_millis`, `refresh_offset_millis`, `use_opendal`, `google_storage_token`, `dynamodb_endpoint`); any other key is refused, since neither client would read it. `lance.<key>` passes `<key>` to Lance alone, unchecked. A local path takes no storage options. |
| `hybrid(remote_url)` | Hybrid mode: data at `remote_url`, WAL and ID allocator in the opened directory. |
| `remote_storage(url, config)` | Deprecated: `hybrid(url).cloud_storage(config)`. |
| `skip_invalid_locy_rules(bool)` | Skip persisted Locy rules that no longer compile instead of failing the open. |
| `plugin_trust(cfg)` | `PluginTrustConfig` for externally loaded plugins (signature policy, trust roots, artifact pins). Default: signatures not checked. |
| `build()` | `async` -- Open the database. Returns `Result<Uni>`. |
| `build_sync()` | Open from synchronous code on a process-wide runtime. Panics inside an async context. |

!!! note "Python spelling"
    The Python builder exposes these as `.hybrid(local, remote)`,
    `.cloud_config(dict)` and `.storage_options(dict)`.

**Concurrency control — `UniConfig::ssi_enabled`**

`ssi_enabled` defaults to **`true`**: Uni runs Serializable Snapshot Isolation,
so two concurrent writers that would produce a lost update cause one to **abort
and retry** rather than silently last-writer-wins.

```rust
// Opt out only when writes never conflict, or the caller guards
// read-modify-write externally. Silent lost updates are the trade.
let db = Uni::open("./my_db")
    .config(UniConfig { ssi_enabled: false, ..Default::default() })
    .build()
    .await?;
```

---

## Session

The primary read scope. Created via `db.session()`. Cheap, synchronous, infallible. Implements `Clone` (clones share the plan cache).

`session.query()` is **read-only** — mutation clauses (CREATE, SET, DELETE, MERGE, REMOVE, FOREACH) return an error, at any depth: inside a `FOREACH` body, a `CALL { }` body or a `UNION` arm too. Use `session.tx()` for writes.

```rust
let session = db.session();

// Queries (read-only)
let rows = session.query("MATCH (n:Person) RETURN n.name").await?;

// Parameterized queries
let rows = session.query_with("MATCH (n) WHERE n.age > $min RETURN n")
    .param("min", 21)
    .timeout(Duration::from_secs(5))
    .fetch_all()
    .await?;

// Transactions for writes
let tx = session.tx().await?;
tx.execute("CREATE (:Person {name: 'Bob'})").await?;
tx.commit().await?;

// Cloning (shares plan cache, independent params/metrics)
let session2 = session.clone();
```

### Cypher Reads

| Method | Returns | Description |
|--------|---------|-------------|
| `query(cypher)` | `Result<QueryResult>` | Execute a read-only Cypher query. Rejects mutations with an error. Uses transparent plan cache. |
| `query_with(cypher)` | `QueryBuilder` | Build a parameterized read query with `.param()`, `.timeout()`, `.max_memory()`. |
| `run(cypher)` | `Result<QueryResult>` | Run one statement: a read as `query()`, a write in its own auto-committed transaction. |

### Locy Evaluation

| Method | Returns | Description |
|--------|---------|-------------|
| `locy(program)` | `Result<LocyResult>` | Evaluate a Locy program with default configuration. |
| `locy_with(program)` | `LocyBuilder` | Build a parameterized Locy evaluation. |
| `compile_locy(program)` | `Result<CompiledProgram>` | Compile without executing (uses session's rule registry). |
| `compile_locy_with_config(program, &config)` | `Result<CompiledProgram>` | The same under a `LocyConfig`, whose compile-time settings such as `neural_predicates_preview` then apply. |

### Rule Management

| Method | Returns | Description |
|--------|---------|-------------|
| `rules()` | `RuleRegistry` | Access the session-scoped rule registry. |

### Transaction Factory

| Method | Returns | Description |
|--------|---------|-------------|
| `tx()` | `Result<Transaction>` | Create a new transaction. Fails if session is pinned or another write context is active. |
| `tx_with()` | `TransactionBuilder` | Build a transaction with `.timeout()` and `.isolation()` options. |
| `scratch()` | `Result<Transaction>` | Like `tx()`, but `commit()` is refused, so its writes are always discarded. |
| `transact_with_retry(opts, f)` | `Result<T>` | Run `f` (`\|tx\| Box::pin(async move { ... })`) in a fresh transaction and commit, retrying on a [retriable error](errors.md#retrying) per `RetryOptions`. |
| `execute_with_retry(cypher)` | `Result<ExecuteResult>` | One mutation with the default retry policy. |

**`RetryOptions`:**

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_attempts` | `u32` | 5 | Attempts, the first included. 1 switches retrying off. |
| `base_backoff` | `Duration` | 200 µs | Wait before the second attempt; doubles with each one. |
| `max_backoff` | `Duration` | 50 ms | Longest wait. |
| `jitter` | `f64` | 0.5 | Random part of each wait, as a fraction from 0 to 1. |

### Forks and Maintenance

| Method | Returns | Description |
|--------|---------|-------------|
| `fork(name)` | `ForkBuilder` | Open or create a fork, then `.await`. `.new_()` demands a new one (`ForkAlreadyExists` otherwise), `.ttl(duration)` limits the life of a new one. Returns a forked `Session`. |
| `fork_schema()` | `ForkSchemaBuilder` | Fork-local schema additions on a forked session. |
| `is_forked()` | `bool` | Whether this session is scoped to a fork. |
| `flush()` | `Result<()>` | Flush this session's database (on a fork, the fork's) to storage. Needs the `write` verb when an `AuthzPolicy` is registered. |

### Scoped Parameters

```rust
let session = db.session();
session.params().set("tenant", 42);
session.params().set("region", "us-east");

// Every statement of the session reads them as $session.tenant, $session.region
let rows = session.query("MATCH (n) WHERE n.tenant = $session.tenant RETURN n").await?;
```

Statements of a transaction, prepared statements and Locy programs read them too, each as they are when it starts. A map bound as the parameter `session` wins key by key; another value under that name is refused with `InvalidArgument` while the session has parameters.

| Method | Returns | Description |
|--------|---------|-------------|
| `params()` | `Params` | Access the session-scoped parameter store. |

**`Params` methods:**

| Method | Description |
|--------|-------------|
| `set(key, value)` | Set a parameter. |
| `get(key)` | Get a parameter value. Returns `Option<Value>`. |
| `unset(key)` | Remove a parameter. Returns previous value. |
| `get_all()` | Snapshot all parameters as `HashMap<String, Value>`. |
| `set_all(iter)` | Set multiple parameters from an iterator. |

### Version Pinning

```rust
let mut session = db.session();

// Pin to a snapshot by ID (read-only after pinning). `create_snapshot`
// returns the ID; the snapshot's name is not accepted here.
let snapshot_id = db.create_snapshot("before-import").await?;
session.pin_to_version(&snapshot_id).await?;

// Pin to a timestamp
session.pin_to_timestamp(chrono::Utc::now() - chrono::Duration::hours(1)).await?;

// Unpin and return to live state
session.refresh().await?;
```

| Method | Description |
|--------|-------------|
| `pin_to_version(snapshot_id)` | Pin session to the snapshot with this ID (as returned by `create_snapshot` / `list_snapshots`, not its name). Writes rejected while pinned. |
| `pin_to_timestamp(ts)` | Pin to the closest snapshot at or before the given timestamp. |
| `refresh()` | Unpin and return to the live database state. |
| `is_pinned()` | Returns `true` if pinned. |

### Prepared Statements

| Method | Returns | Description |
|--------|---------|-------------|
| `prepare(cypher)` | `Result<PreparedQuery>` | Prepare a Cypher query for repeated execution. |
| `prepare_locy(program)` | `Result<PreparedLocy>` | Prepare a Locy program for repeated evaluation. |

### Notifications

| Method | Returns | Description |
|--------|---------|-------------|
| `watch()` | `CommitStream` | Watch for all commit notifications. |
| `watch_with()` | `WatchBuilder` | Build a filtered commit notification stream. |

### Hooks

Deprecated: register hooks with `Uni::add_plugin(uni_plugin_host::hooks::BuiltinHookPlugin::new(...))`.

| Method | Description |
|--------|-------------|
| `add_hook(name, hook)` | Add a named session hook. Takes `&mut self`. |
| `remove_hook(name)` | Remove a hook by name. Returns `true` if it existed. |
| `list_hooks()` | List names of all registered hooks. |
| `clear_hooks()` | Remove all hooks. |

### Lifecycle & Observability

| Method | Returns | Description |
|--------|---------|-------------|
| `id()` | `&str` | Session ID (UUID). |
| `metrics()` | `SessionMetrics` | Snapshot session-level metrics. |
| `capabilities()` | `SessionCapabilities` | Query what the session can do in its current mode. |
| `cancel()` | `()` | Cancel all in-flight queries and Locy evaluations. Session remains usable after. |
| `cancellation_token()` | `CancellationToken` | Get a clone of the session's cancellation token. |
| `cancel_handle()` | `SessionCancelHandle` | A handle that cancels the session's queries without access to the session, for a session kept behind a lock. |
| `with_principal(principal)` | `Self` | The session for a `Principal` that your own code has authenticated. |
| `principal()` | `Option<&Arc<Principal>>` | Whom the session acts for; `None` is anonymous. |
| `set_replacement_scans(enabled)` | `()` | Whether reads of this session, and of its clones, find labels that a plugin's `ReplacementScanProvider` serves. |

---

## QueryBuilder

Fluent builder for parameterized Cypher queries within a session. Created by `session.query_with(cypher)`.

```rust
let result = session.query_with("MATCH (n:Person) WHERE n.age > $min RETURN n")
    .param("min", 25)
    .param("limit", 100)
    .timeout(Duration::from_secs(10))
    .max_memory(512 * 1024 * 1024) // 512 MB
    .fetch_all()
    .await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `param(name, value)` | `Self` | Bind a named parameter (no `$` prefix). |
| `params(iter)` | `Self` | Bind multiple parameters from an iterator. |
| `timeout(duration)` | `Self` | Set maximum execution time. |
| `max_memory(bytes)` | `Self` | Set maximum memory per query. |
| `cancellation_token(token)` | `Self` | Attach a cancellation token. |
| `fetch_all()` | `Result<QueryResult>` | Execute and return all rows. |
| `fetch_one()` | `Result<Option<Row>>` | Execute and return first row. |
| `cursor()` | `Result<QueryCursor>` | Execute and return a streaming cursor. |
| `explain()` | `Result<ExplainOutput>` | Explain the query plan without executing. |
| `profile()` | `Result<(QueryResult, ProfileOutput)>` | Execute with profiling. |

**Option semantics (every builder, every terminal).** The same rules hold for the session
`QueryBuilder`, the transaction `TxQueryBuilder` (`tx.query_with`) and `ExecuteBuilder`
(`tx.execute_with`), and for each of their executing terminals (`fetch_all`, `fetch_one`,
`cursor`, `execute`, `run`, `profile`):

- `timeout(d)` **replaces** `UniConfig::query_timeout` for that statement, in both
  directions: a value above the database setting lets through a statement the setting
  alone would stop. Unset, the database setting applies. An elapsed deadline is
  `UniError::Timeout`.
- `max_memory(bytes)` replaces `UniConfig::max_query_memory` for that statement (`0`
  disables the ceiling). A refusal is `UniError::MemoryLimitExceeded` carrying the
  effective limit.
- `cancellation_token(token)` aborts the statement with `UniError::Cancelled`, in addition
  to the session's (or transaction's) own cancellation scope.
- `profile()` runs under exactly the limits `fetch_all()` does.

---

## Transaction

The explicit write scope. Created via `session.tx()`. Provides ACID guarantees with commit-time serialization.

Each transaction owns a private L0 buffer. Reads within the transaction see both committed data and the transaction's own uncommitted writes. Changes are isolated from other transactions and sessions until `commit()`.

```rust
let tx = session.tx().await?;

// Reads see uncommitted writes
tx.execute("CREATE (:Person {name: 'Alice', age: 30})").await?;
let rows = tx.query("MATCH (p:Person {name: 'Alice'}) RETURN p.age").await?;

// Parameterized mutations
tx.execute_with("CREATE (:Person {name: $name, age: $age})")
    .param("name", "Bob")
    .param("age", 25)
    .run()
    .await?;

let result = tx.commit().await?;
println!("Version: {}, Mutations: {}", result.version, result.mutations_committed);
```

### Cypher Reads (sees uncommitted writes)

| Method | Returns | Description |
|--------|---------|-------------|
| `query(cypher)` | `Result<QueryResult>` | Execute a Cypher query within the transaction. |
| `query_with(cypher)` | `TxQueryBuilder` | Build a parameterized query. |

**`TxQueryBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `param(name, value)` | `Self` | Bind a parameter. |
| `cancellation_token(token)` | `Self` | Attach a cancellation token. |
| `timeout(duration)` | `Self` | Set maximum execution time. |
| `max_memory(bytes)` | `Self` | Set maximum memory for the statement. |
| `execute()` | `Result<ExecuteResult>` | Execute as mutation; returns affected rows. |
| `fetch_all()` | `Result<QueryResult>` | Execute as query; returns rows. |
| `fetch_one()` | `Result<Option<Row>>` | Execute and return first row. |
| `cursor()` | `Result<QueryCursor>` | Execute and return a streaming cursor. |
| `profile()` | `Result<(QueryResult, ProfileOutput)>` | Execute with profiling. |

### Cypher Writes

| Method | Returns | Description |
|--------|---------|-------------|
| `execute(cypher)` | `Result<ExecuteResult>` | Execute a Cypher mutation. |
| `execute_with(cypher)` | `ExecuteBuilder` | Build a parameterized mutation. |

**`ExecuteBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `param(key, value)` | `Self` | Bind a parameter. |
| `params(iter)` | `Self` | Bind multiple parameters. |
| `timeout(duration)` | `Self` | Set maximum execution time. |
| `max_memory(bytes)` | `Self` | Set maximum memory for the mutation. |
| `cancellation_token(token)` | `Self` | Attach a cancellation token. |
| `run()` | `Result<ExecuteResult>` | Execute the mutation. |
| `profile()` | `Result<(ExecuteResult, ProfileOutput)>` | Execute the mutation with profiling. |

```rust
// Profile a transaction write end-to-end
let tx = session.tx().await?;
let (res, prof) = tx
    .execute_with("CREATE (p:Person {name: $name}) RETURN p")
    .param("name", "Alice")
    .profile()
    .await?;
tx.commit().await?;
println!("nodes_created = {}, total_time_ms = {}", res.nodes_created(), prof.total_time_ms);
```

### DerivedFactSet Application

Apply Locy DERIVE results to the transaction.

```rust
// Evaluate a Locy DERIVE at session level (collects derived facts)
let result = session.locy("
    CREATE RULE reachable AS
    MATCH (a:Node)-[:KNOWS]->(b:Node)
    YIELD KEY a, KEY b

    CREATE RULE reachable AS
    MATCH (a:Node)-[:KNOWS]->(mid:Node)
    WHERE mid IS reachable TO b
    YIELD KEY a, KEY b

    // DERIVE writes only through a rule with a DERIVE head
    CREATE RULE reach_edge AS
    MATCH (a:Node)
    WHERE a IS reachable TO b
    DERIVE (a)-[:REACHABLE]->(b)

    DERIVE reach_edge
").await?;

// Apply the derived facts inside a transaction
let tx = session.tx().await?;
let apply_result = tx.apply(result.derived().unwrap().clone()).await?;
println!("Applied {} facts, version gap: {}", apply_result.facts_applied, apply_result.version_gap);
tx.commit().await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `apply(derived)` | `Result<ApplyResult>` | Apply a `DerivedFactSet` to this transaction. |
| `apply_with(derived)` | `ApplyBuilder` | Build with staleness controls. |

**`ApplyBuilder` methods:**

| Method | Description |
|--------|-------------|
| `require_fresh()` | Reject if any commits occurred between evaluation and apply (the default; `apply()` behaves this way). |
| `allow_stale()` | Apply whatever the version gap. |
| `max_version_gap(n)` | Reject if gap exceeds `n` versions. |
| `run()` | Execute the apply operation. Returns `Result<ApplyResult>`. |

**`ApplyResult`:**

| Field | Type | Description |
|-------|------|-------------|
| `facts_applied` | `usize` | Number of changes replayed, without the unmatched ones. A `MERGE` that found what it would create counts. |
| `facts_unmatched` | `usize` | Number of changes that did nothing, because what they match is not in the transaction's snapshot. A change that calls a procedure or subquery before it writes is never counted here. |
| `version_gap` | `u64` | Versions committed between DERIVE and apply. 0 = fresh. |
| `warnings` | `Vec<QueryWarning>` | Warnings of the replayed statements, each once, and one that says how many changes matched nothing. |

### Locy Evaluation (within Transaction)

DERIVE commands and Cypher write commands apply to the transaction's private L0 and commit or roll back with it. Commands run in sequence: a later command reads what an earlier one wrote.

| Method | Returns | Description |
|--------|---------|-------------|
| `locy(program)` | `Result<LocyResult>` | Evaluate a Locy program. DERIVE auto-applies to tx. |
| `locy_with(program)` | `TxLocyBuilder` | Build a parameterized Locy evaluation. |

### Rule Management

| Method | Returns | Description |
|--------|---------|-------------|
| `rules()` | `RuleRegistry` | Access the transaction-scoped rule registry. Rules promoted to session on commit. |

### Bulk Loading (within Transaction)

| Method | Returns | Description |
|--------|---------|-------------|
| `bulk_writer()` | `BulkWriterBuilder` | Create a bulk writer that writes directly to storage. |
| `appender(label)` | `AppenderBuilder` | Create a streaming appender for a single label. |
| `bulk_insert_vertices(label, props)` | `Result<Vec<Vid>>` | Bulk insert vertices to the tx L0. Returns allocated VIDs. |
| `bulk_insert_edges(type, edges)` | `Result<()>` | Bulk insert edges to the tx L0. |
| `bulk_insert_vertices_labeled(&labels, props)` | `Result<Vec<Vid>>` | As `bulk_insert_vertices`, for vertices with several labels. |
| `update_vertex_properties(label, vid, props)` | `Result<()>` | Replace all properties of one vertex. |
| `delete_vertex_by_vid(label, vid)` | `Result<()>` | Delete one vertex. |

### Prepared Statements

| Method | Returns | Description |
|--------|---------|-------------|
| `prepare(cypher)` | `Result<PreparedQuery>` | Prepare a Cypher query. |
| `prepare_locy(program)` | `Result<PreparedLocy>` | Prepare a Locy program. Each execution runs as `tx.locy` does: it reads the transaction's uncommitted writes and snapshot, writes into the transaction, and is cancelled with it. |

### Lifecycle

| Method | Returns | Description |
|--------|---------|-------------|
| `commit()` | `Result<CommitResult>` | Commit all changes. Consumes the transaction. |
| `rollback()` | `()` | Rollback all changes. Consumes the transaction. Infallible. |
| `is_dirty()` | `bool` | Whether the transaction has uncommitted changes. |
| `id()` | `&str` | Transaction ID (UUID). |
| `started_at_version()` | `u64` | Database version when the transaction was created. |
| `cancel()` | `()` | Cancel all in-flight queries, Locy evaluations, and `apply()` calls in this transaction. |

### Drop Behavior

If a transaction is dropped without calling `commit()` or `rollback()`, the private L0 buffer is silently discarded. A warning is logged if the transaction was dirty.

---

## CommitResult

Returned by `Transaction::commit()`.

```rust
let result = tx.commit().await?;
println!("Version: {}", result.version);
println!("Mutations: {}", result.mutations_committed);
println!("Duration: {:?}", result.duration);
println!("Version gap: {}", result.version_gap());
```

| Field | Type | Description |
|-------|------|-------------|
| `mutations_committed` | `usize` | Number of mutations committed. |
| `rules_promoted` | `usize` | Number of rules promoted from tx to session. |
| `version` | `u64` | Database version after commit. |
| `started_at_version` | `u64` | Database version when the transaction started. |
| `wal_lsn` | `u64` | WAL log sequence number (0 when no WAL). |
| `duration` | `Duration` | Time for the commit operation (lock + WAL + merge). |
| `rule_promotion_errors` | `Vec<RulePromotionError>` | Errors from best-effort rule promotion. |

| Method | Returns | Description |
|--------|---------|-------------|
| `version_gap()` | `u64` | Number of concurrent commits between tx start and commit. 0 = no contention. |

---

## IsolationLevel

```rust
pub enum IsolationLevel {
    Serialized, // default — commit-time serialization with private L0 per tx
}
```

Used with `session.tx_with().isolation(IsolationLevel::Serialized).start().await?`.

---

## Schema Management

### SchemaBuilder

Define labels, edge types, properties, and indexes with a fluent API. Changes are batched and applied atomically.

```rust
db.schema()
    .label("Person")
        .property("name", DataType::String)
        .property_nullable("age", DataType::Int64)
        .property_nullable("email", DataType::String)
        .property_nullable("embedding", DataType::Vector { dimensions: 1536 })
        .index("name", IndexType::Scalar(ScalarType::BTree))
    .label("Document")
        .property("title", DataType::String)
        .index("title", IndexType::FullText)
    .edge_type("KNOWS", &["Person"], &["Person"])
        .property("since", DataType::Date)
        .property_nullable("weight", DataType::Float64)
    .apply()
    .await?;
```

`property` and `vector` declare a value that every write must supply: a node without it is
refused with `UniError::Constraint`. Declare one that may be missing with
`property_nullable`.

**`SchemaBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `label(name)` | `LabelBuilder` | Start defining a label. |
| `edge_type(name, from, to)` | `EdgeTypeBuilder` | Start defining an edge type. |
| `current()` | `Arc<Schema>` | Get the current schema (read-only snapshot). |
| `with_changes(changes)` | `Self` | Add pre-built schema changes. |
| `apply()` | `Result<()>` | Apply all batched changes atomically. |

**`LabelBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `property(name, data_type)` | `Self` | Add a required property. |
| `property_nullable(name, data_type)` | `Self` | Add a nullable property. |
| `vector(name, dimensions)` | `Self` | Add a required vector property (shorthand for `property` with `DataType::Vector`). |
| `index(property, index_type)` | `Self` | Add an index on a property. |
| `unique(&[properties])` | `Self` | Declare a UNIQUE constraint `{label}_{properties}_unique`, recorded with the rest of the batch; `apply` fails with `UniError::Constraint` and records nothing when existing vertices break it. Applying it again is a no-op. |
| `done()` | `SchemaBuilder` | Return to the parent builder. |
| `label(name)` | `LabelBuilder` | Chain to another label (calls `done()` first). |
| `edge_type(name, from, to)` | `EdgeTypeBuilder` | Chain to an edge type. |
| `apply()` | `Result<()>` | Apply (calls `done()` then `apply()`). |

**`EdgeTypeBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `property(name, data_type)` | `Self` | Add a required property. |
| `property_nullable(name, data_type)` | `Self` | Add a nullable property. |
| `unique(&[properties])` | `Self` | Declare a UNIQUE constraint `{edge_type}_{properties}_unique`; checked against existing edges as for labels. |
| `done()` | `SchemaBuilder` | Return to the parent builder. |
| `label(name)` | `LabelBuilder` | Chain to a label. |
| `edge_type(name, from, to)` | `EdgeTypeBuilder` | Chain to another edge type. |
| `apply()` | `Result<()>` | Apply. |

### DataType Enum

```rust
#[non_exhaustive]
pub enum DataType {
    String,
    Int32,
    Int64,
    Float32,
    Float64,
    Bool,
    Timestamp,
    Date,
    Time,
    DateTime,
    Duration,
    CypherValue,                 // schemaless/JSON-like value (DDL `JSON`)
    Bytes,
    Point(PointType),
    Vector { dimensions: usize },
    SparseVector { dimensions: usize },
    BinaryVector { dimensions: usize },
    Btic,
    Crdt(CrdtType),
    List(Box<DataType>),
    Map(Box<DataType>, Box<DataType>),
}
```

### IndexType Enum

```rust
#[non_exhaustive]
pub enum IndexType {
    Vector(VectorIndexCfg),
    FullText,
    FullTextWithAnalyzer(AnalyzerConfig),   // build with IndexType::full_text_with_analyzer
    Scalar(ScalarType),
    Inverted(InvertedIndexConfig),
    Sparse { dimensions: usize, quantize: bool, embedding: Option<EmbeddingCfg>, idf: bool },
}

#[non_exhaustive]
pub enum ScalarType {
    BTree,
    Hash,
    Bitmap,
    LabelList,
}

pub struct VectorIndexCfg {
    pub algorithm: VectorAlgo,
    pub metric: VectorMetric,
    pub embedding: Option<EmbeddingCfg>,
}

#[non_exhaustive]
pub enum VectorAlgo {
    Flat,
    IvfFlat { partitions: u32 },
    IvfPq { partitions: u32, sub_vectors: u32 },     // default algorithm
    IvfSq { partitions: u32 },
    IvfRq { partitions: u32, num_bits: Option<u8> },
    Hnsw { m: u32, ef_construction: u32, partitions: Option<u32> },      // alias for HnswSq
    HnswFlat { m: u32, ef_construction: u32, partitions: Option<u32> },
    HnswSq { m: u32, ef_construction: u32, partitions: Option<u32> },
    HnswPq { m: u32, ef_construction: u32, sub_vectors: u32, partitions: Option<u32> },
    // Multi-vector (ColBERT / MaxSim): encodes a List<Vector> column into a derived
    // FDE column indexed by `inner`. Use on a `DataType::List(Vector { .. })` property.
    Muvera { k_sim: u32, reps: u32, d_proj: u32, seed: u64, inner: Box<VectorAlgo> },
}

#[non_exhaustive]
pub enum VectorMetric {
    Cosine,
    L2,
    Dot,
    L1,   // exact search only; an L1 column cannot build an ANN index
}
```

### Schema Info Types

**`LabelInfo`:**

| Field | Type |
|-------|------|
| `name` | `String` |
| `count` | `usize` |
| `properties` | `Vec<PropertyInfo>` |
| `indexes` | `Vec<IndexInfo>` |
| `constraints` | `Vec<ConstraintInfo>` |
| `description` | `Option<String>` |

**`EdgeTypeInfo`:**

| Field | Type |
|-------|------|
| `name` | `String` |
| `count` | `usize` |
| `source_labels` | `Vec<String>` |
| `target_labels` | `Vec<String>` |
| `properties` | `Vec<PropertyInfo>` |
| `indexes` | `Vec<IndexInfo>` |
| `constraints` | `Vec<ConstraintInfo>` |
| `description` | `Option<String>` |

On both `LabelInfo` and `EdgeTypeInfo`, `count` is obtained with a Cypher
`count(...)` over the element, so it includes rows still buffered in L0 and
excludes tombstoned or superseded versions. The
element name is backtick-quoted (a backtick inside it doubled), so names
containing punctuation (such as `.` or a backtick), leading digits, or non-ASCII
characters count correctly. Counting failures propagate as an `Err` rather than
being reported as `count: 0`.

**`PropertyInfo`:** `name: String`, `data_type: String`, `nullable: bool`, `is_indexed: bool`, `description: Option<String>`. `nullable` is whether a write may leave the property null: `false` for a property declared `NOT NULL`, including one declared over rows that already existed (those rows read null; every later write must supply it).

**`IndexInfo`:** `name: String`, `index_type: String`, `properties: Vec<String>`, `status: String`

**`ConstraintInfo`:** `name: String`, `constraint_type: String`, `properties: Vec<String>`, `enabled: bool`

---

## Bulk Loading

Two bulk loading mechanisms are available on `Transaction`:

### BulkWriter

High-throughput bulk writer that writes directly to storage, bypassing the L0 buffer. Supports deferred index building, constraint validation, progress callbacks, and automatic checkpointing.

```rust
let tx = session.tx().await?;

let mut writer = tx.bulk_writer()
    .batch_size(10_000)
    .defer_vector_indexes(true)
    .async_indexes(false)
    .validate_constraints(true)
    .max_buffer_size_bytes(1_073_741_824) // 1 GB
    .on_progress(|p| println!("{:?}", p.phase))
    .build()?;

let vids = writer.insert_vertices("Person", vec![
    HashMap::from([("name".into(), Value::from("Alice")), ("age".into(), Value::from(30))]),
    HashMap::from([("name".into(), Value::from("Bob")), ("age".into(), Value::from(25))]),
]).await?;

writer.insert_edges("KNOWS", vec![
    EdgeData::new(vids[0], vids[1], HashMap::from([("since".into(), Value::from("2020-01-01"))])),
]).await?;

let stats = writer.commit().await?;
println!("Inserted {} vertices, {} edges", stats.vertices_inserted, stats.edges_inserted);

tx.commit().await?;
```

**`BulkWriterBuilder` methods:**

| Method | Description |
|--------|-------------|
| `batch_size(n)` | Rows to buffer before flush (default: 10,000). |
| `defer_vector_indexes(bool)` | `true`: vector, multi-vector and sparse-vector indexes are marked stale at commit and rebuilt by the background index worker; `false`: rebuilt before `commit()` returns. Unset: follows `async_indexes`. |
| `defer_scalar_indexes(bool)` | The same for every other index (scalar, full-text, JSON full-text, inverted). |
| `async_indexes(bool)` | Rebuild every index kind whose `defer_*` flag is unset in the background after commit (default: false). |
| `validate_constraints(bool)` | Validate NOT NULL, UNIQUE, CHECK constraints (default: true). |
| `max_buffer_size_bytes(n)` | Trigger checkpoint when buffer exceeds this (default: 1 GB). |
| `on_progress(callback)` | Set progress callback. |
| `skip_before_triggers(bool)` | Load even though a synchronous before-trigger watches what the load writes, without running it. By default such a load is refused with `BulkLoadBlockedByTrigger`. |
| `build()` | Build the `BulkWriter`. Returns `Result<BulkWriter>`. |

**`BulkWriter` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `insert_vertices(label, data)` | `Result<Vec<Vid>>` | Insert vertices. Accepts `Vec<HashMap>` or `RecordBatch`. Applies defaults, the declared form and auto-embedding as a Cypher `CREATE` does; errors if auto-embedding fails (e.g. no Xervo runtime), a CRDT is invalid or a vector has the wrong length. A failed call stages nothing. |
| `insert_edges(type, edges)` | `Result<Vec<Eid>>` | Insert edges via `Vec<EdgeData>`. |
| `commit()` | `Result<BulkStats>` | Flush and commit. Rebuilds deferred indexes. |
| `abort()` | `Result<()>` | Discard all changes and roll back. |
| `stats()` | `&BulkStats` | Current statistics snapshot. |

**`BulkStats`:**

| Field | Type | Description |
|-------|------|-------------|
| `vertices_inserted` | `usize` | Total vertices inserted. |
| `edges_inserted` | `usize` | Total edges inserted. |
| `indexes_rebuilt` | `usize` | Indexes rebuilt at commit. |
| `duration` | `Duration` | Total elapsed time. |
| `index_build_duration` | `Duration` | Time spent rebuilding indexes. |
| `index_task_ids` | `Vec<String>` | Background index task IDs (async mode). |
| `indexes_pending` | `bool` | True if index builds are running in background. |
| `load_id` | `String` | The load's id, for `Uni::bulk_load_applied`. |
| `warnings` | `Vec<String>` | Steps after the commit that failed. The load is applied; the next open or the index worker completes them. |

### StreamingAppender

Buffered, single-label row-by-row data loading.

```rust
let tx = session.tx().await?;

let mut appender = tx.appender("Person")
    .batch_size(5000)
    .defer_vector_indexes(true)
    .build()?;

appender.append(HashMap::from([("name".into(), Value::from("Alice"))])).await?;
appender.append(HashMap::from([("name".into(), Value::from("Bob"))])).await?;

// Also supports Arrow RecordBatch
// appender.write_batch(&record_batch).await?;

let stats = appender.finish().await?;

tx.commit().await?;
```

**`AppenderBuilder` methods:**

| Method | Description |
|--------|-------------|
| `batch_size(n)` | Auto-flush threshold (default: 5000). |
| `defer_vector_indexes(bool)` | `true`: the label's vector indexes are rebuilt in the background after `finish()` (default: before `finish()` returns). |
| `defer_scalar_indexes(bool)` | The same for every other index. |
| `max_buffer_size_bytes(n)` | Max buffer size before checkpoint. |
| `skip_before_triggers(bool)` | As on `BulkWriterBuilder`. |
| `build()` | Build the `StreamingAppender`. Returns `Result<StreamingAppender>`. |

**`StreamingAppender` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `append(properties)` | `Result<()>` | Append a single row. Auto-flushes when buffer is full. |
| `write_batch(record_batch)` | `Result<()>` | Append an Arrow `RecordBatch`. |
| `finish()` | `Result<BulkStats>` | Flush remaining rows and commit. Consumes self. |
| `abort()` | `Result<()>` | Discard all data. `async`; consumes self. |
| `buffered_count()` | `usize` | Number of rows currently buffered. |

---

## Locy Integration

### LocyBuilder (Session-level)

Created by `session.locy_with(program)`. Fluent builder for Locy evaluation with parameters.

```rust
let result = session.locy_with("
    CREATE RULE edge_rule AS
    MATCH (a:Node)-[:KNOWS]->(b:Node)
    YIELD KEY a, KEY b

    QUERY edge_rule RETURN a, b
")
    .param("threshold", 0.5)
    .timeout(Duration::from_secs(30))
    .max_iterations(1000)
    .run()
    .await?;

if let Some(rows) = result.rows() {
    for row in rows {
        println!("{:?}", row);
    }
}
```

| Method | Returns | Description |
|--------|---------|-------------|
| `param(name, value)` | `Self` | Bind a parameter. |
| `params(iter)` | `Self` | Bind multiple parameters. |
| `params_map(map)` | `Self` | Bind from a `HashMap`. |
| `timeout(duration)` | `Self` | Override evaluation timeout. |
| `max_iterations(n)` | `Self` | Override max fixpoint iterations. |
| `max_memory(bytes)` | `Self` | Cap the memory this evaluation may use. |
| `allow_partial(bool)` | `Self` | Return the partial result (with `incomplete` diagnostics) instead of `UniError::LocyIncomplete` when the evaluation exceeds `timeout` or `max_iterations`. |
| `cancellation_token(token)` | `Self` | Attach a cancellation token. |
| `with_config(config)` | `Self` | Apply a full `LocyConfig`. |
| `run()` | `Result<LocyResult>` | Evaluate and return results. |
| `explain()` | `Result<LocyExplainOutput>` | Explain without executing. |
| `profile()` | `Result<(LocyResult, LocyProfileOutput)>` | Evaluate with profiling. |

Cancellation is enforced against the whole evaluation, not just the Cypher
statements the program dispatches, so a long-running fixpoint is interruptible.
A cancelled evaluation returns `UniError::Cancelled`. The session's own token
(`Session::cancel()`) applies in addition to any token passed to
`cancellation_token(...)`.

### TxLocyBuilder (Transaction-level)

Created by `tx.locy_with(program)`. Same API as `LocyBuilder` except that it has no `explain()` (explain the program from the session with `session.locy_with(program).explain()`), and it sees the transaction's uncommitted writes. DERIVE commands and Cypher writes apply to the private L0, and later commands of the program read them.

### LocyResult

Wraps `uni_locy::LocyResult` with additional accessors.

```rust
let result = session.locy("
    CREATE RULE edge_rule AS
    MATCH (a:Node)-[:KNOWS]->(b:Node)
    YIELD KEY a, KEY b

    QUERY edge_rule RETURN a, b
").await?;

// Access rows (via Deref to inner LocyResult); `rows()` is `Option<&Vec<FactRow>>`
if let Some(rows) = result.rows() {
    for row in rows { /* ... */ }
}

// Execution metrics
let metrics = result.metrics();
println!("Duration: {:?}", metrics.total_time);

// Derived facts (from DERIVE commands)
if let Some(derived) = result.derived() {
    let tx = session.tx().await?;
    tx.apply(derived.clone()).await?;
    tx.commit().await?;
}

// Warnings (from inner LocyResult via Deref)
for warning in result.warnings() {
    println!("Warning: {}", warning.message);
}
```

| Method | Returns | Description |
|--------|---------|-------------|
| `metrics()` | `&QueryMetrics` | Execution metrics (timing, row counts). |
| `derived()` | `Option<&DerivedFactSet>` | Derived facts from DERIVE commands. |
| `notices()` | `Vec<String>` | Texts beside `warnings()`: a bound that cut an `ABDUCE`, and the warnings of the Cypher statements. |
| `into_inner()` | `uni_locy::LocyResult` | Unwrap, discarding metrics. |
| `into_parts()` | `(LocyResult, QueryMetrics)` | Decompose into parts. |
| *Deref* | `uni_locy::LocyResult` | All inner fields/methods (`rows()`, `stats`, `warnings()`, etc.). |

### LocyExplainOutput

Returned by `session.locy_with(program).explain()`.

| Field | Type | Description |
|-------|------|-------------|
| `plan_text` | `String` | Human-readable evaluation plan. |
| `strata_count` | `usize` | Number of evaluation strata. |
| `rule_names` | `Vec<String>` | Names of rules in the program. |
| `has_recursive_strata` | `bool` | Whether fixpoint iteration is needed. |
| `warnings` | `Vec<String>` | Compiler warnings from static analysis. |
| `command_count` | `usize` | Number of commands (QUERY, DERIVE, ASSUME, etc.). |

For full Locy language documentation, see the [Locy Overview](../locy/index.md).

---

## Prepared Statements

Cache parse/plan results for repeated execution. Auto-replan on schema changes.

### PreparedQuery

```rust
let prepared = session.prepare("MATCH (n:Person) WHERE n.age > $min RETURN n").await?;

// Execute with positional params
let result = prepared.execute(&[("min", Value::from(21))]).await?;

// Or use the fluent binder
let result = prepared.bind()
    .param("min", 21)
    .execute()
    .await?;

// Can be shared across threads via Arc
let shared = Arc::new(prepared);

// SKIP / LIMIT parameters stay parameters until execution
let page = session
    .prepare("MATCH (n:Person) RETURN n.name AS name ORDER BY name SKIP $s LIMIT $k")
    .await?;
let first = page.execute(&[("s", Value::from(0)), ("k", Value::from(10))]).await?;
let second = page.execute(&[("s", Value::from(10)), ("k", Value::from(10))]).await?;
```

A prepared statement plans under the same configuration as `query_with`:
the database's catalog providers, the session's replacement-scan setting, and
deferred `SKIP`/`LIMIT` parameters resolved per execution. A missing parameter
fails `execute` with `UniError::ParameterMissing { names }`.

| Method | Returns | Description |
|--------|---------|-------------|
| `execute(params)` | `Result<QueryResult>` | Execute with `&[(&str, Value)]` params. |
| `bind()` | `PreparedQueryBinder` | Fluent parameter binder. |
| `query_text()` | `&str` | Original query text. |

### PreparedLocy

```rust
let prepared = session.prepare_locy("
    CREATE RULE edge_rule AS
    MATCH (a:Node)-[:KNOWS]->(b:Node)
    YIELD KEY a, KEY b

    QUERY edge_rule RETURN a, b
").await?;

let result = prepared.execute(&[("threshold", Value::from(0.5))]).await?;

let result = prepared.bind()
    .param("threshold", 0.5)
    .execute()
    .await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `execute(params)` | `Result<LocyResult>` | Execute with `&[(&str, Value)]` params. |
| `bind()` | `PreparedLocyBinder` | Fluent parameter binder. |
| `program_text()` | `&str` | Original program text. |

---

## Notifications

Reactive awareness of database changes. Sessions can subscribe to commit events.

### CommitNotification

| Field | Type | Description |
|-------|------|-------------|
| `version` | `u64` | Database version after commit. |
| `mutation_count` | `usize` | Number of mutations in the transaction. |
| `labels_affected` | `Vec<String>` | Vertex labels affected. |
| `edge_types_affected` | `Vec<String>` | Edge types affected. |
| `rules_promoted` | `usize` | Rules promoted from tx to session. |
| `timestamp` | `DateTime<Utc>` | Commit timestamp. |
| `tx_id` | `String` | Transaction ID. |
| `session_id` | `String` | Session ID that committed. |
| `causal_version` | `u64` | Version when the transaction started (for causal ordering). |
| `dropped_before` | `u64` | Commits this stream lost just before this one because the reader was too slow. |
| `redacted` | `bool` | Whether an `AuthzPolicy` hides labels or edge types of the commit. |
| `mutations` | `Option<Arc<RecordBatch>>` | The changed rows, for CDC outputs; `None` without one. |
| `mutation_stream` | `Option<u64>` | For a bulk load: the CDC stream that carries its rows instead. |
| `cdc_active` | `bool` | Whether a CDC output was registered at the commit. |
| `mutations_failed` | `bool` | Whether the rows could not be collected; the CDC stream then halts. |

### CommitStream

Async stream of commit notifications.

```rust
let mut stream = session.watch();
while let Some(notif) = stream.next().await {
    println!("Version {} committed with {} mutations", notif.version, notif.mutation_count);
}
```

| Method | Returns | Description |
|--------|---------|-------------|
| `next()` | `Option<CommitNotification>` | Wait for the next matching notification. `None` if channel closed. |

#### Delivery: best-effort, not a feed

`watch()` is a **notification** stream, not a change feed. It runs over a
bounded broadcast channel (`UniConfig::commit_channel_capacity`, default 256).
A consumer that falls behind loses the **oldest** commits — it always still
receives the newest.

That is deliberate, and correct for the intended use. A consumer that
invalidates a cache and re-reads is unaffected by lag: the final notification
always arrives, so the re-read picks up whatever the lost commits did.
`debounce()` drops notifications for the same reason.

A consumer doing **non-idempotent per-commit work** — an audit mirror, a
counter, anything that appends once per commit — must check
`CommitNotification::dropped_before`, which reports how many commits were lost
immediately before the one you are holding. Filtered skips are never counted
there, so a `labels()` or `debounce()` filter cannot raise a false alarm.

```rust
while let Some(n) = stream.next().await {
    if n.dropped_before > 0 {
        // These commits cannot be redelivered.
        return Err(anyhow!("lost {} commits before version {}", n.dropped_before, n.version));
    }
    audit_log.append(&n)?;
}
```

**If you need a contiguous feed, use CDC instead.** A `CdcOutputProvider`
guarantees contiguity, checkpoints its position, and halts on a gap rather
than silently continuing past one. `watch()` will never provide that
guarantee; `dropped_before` exists so you find out you need it.
See [Triggers & CDC](../features/triggers-cdc.md) for the CDC surface,
its event rows and its costs.

With an `AuthzPolicy` registered the stream shows only labels and edge types the
session's principal may `read`. A commit that also touched others arrives with
their names left out, `redacted == true` and `mutation_count == 0`.

The checkpoint is persisted asynchronously, off the commit path, and may lag
the last delivered commit. On reopen the provider's `start` receives the
persisted position; the host delivers only commits made after the stream
starts, so any replay of commits between that position and the restart has to
come from the provider itself.
A provider whose `start` ignores `from_lsn` should return `false` from
`resumes_from_checkpoint()` so the host does not persist a checkpoint nothing
reads.

No CDC provider is registered by default, so a database without one does no
per-commit CDC work. For tests and authoring, the built-in in-memory provider
is available as an opt-in plugin. It keeps every batch it receives until the
database shuts down, so do not leave it on in a long-running process:

```rust
use uni_plugin_builtin::extras::{MemoryCdcOutputProvider, MemoryCdcPlugin};

let captured = MemoryCdcOutputProvider::new();
db.add_plugin(MemoryCdcPlugin::with_provider(captured.clone()))?;
// ... commit ...
let batches = captured.delivered();
```

### WatchBuilder

Build a filtered commit stream. Created by `session.watch_with()`.

```rust
let mut stream = session.watch_with()
    .labels(&["Person", "Document"])
    .edge_types(&["KNOWS"])
    .exclude_session(session.id())
    .debounce(Duration::from_millis(100))
    .build();
```

| Method | Returns | Description |
|--------|---------|-------------|
| `labels(labels)` | `Self` | Only receive notifications affecting these labels. |
| `edge_types(types)` | `Self` | Only receive notifications affecting these edge types. |
| `exclude_session(id)` | `Self` | Exclude notifications from a specific session. |
| `debounce(interval)` | `Self` | Collapse notifications within interval. |
| `build()` | `CommitStream` | Build the filtered stream. |

---

## Session Hooks

Intercept queries and commits at the session level. Useful for audit logging, authorization, and metrics.

### SessionHook Trait

```rust
pub trait SessionHook: Send + Sync {
    /// Called before every statement. Return Err to reject.
    fn before_query(&self, ctx: &HookContext) -> Result<()> { Ok(()) }

    /// Called when a statement ends, also by failing. Panics are caught and logged.
    fn after_query(&self, ctx: &HookContext, metrics: &QueryMetrics) {}

    /// The same, with how it ended: Completed, Failed or Cancelled. This is the
    /// method that is called; the default calls `after_query`.
    fn after_query_outcome(
        &self, ctx: &HookContext, metrics: &QueryMetrics, outcome: StatementOutcome,
    ) { self.after_query(ctx, metrics) }

    /// Called before commit. Return Err to reject.
    fn before_commit(&self, ctx: &CommitHookContext) -> Result<()> { Ok(()) }

    /// Called after commit succeeds. Panics are caught and logged.
    fn after_commit(&self, ctx: &CommitHookContext, result: &CommitResult) {}
}
```

### Hook Context Types

**`HookContext`:**

| Field | Type |
|-------|------|
| `session_id` | `String` |
| `query_text` | `String` |
| `query_type` | `QueryType` (`Cypher`, `Locy`, `Execute`) |
| `params` | `HashMap<String, Value>` |

**`CommitHookContext`:**

| Field | Type |
|-------|------|
| `session_id` | `String` |
| `tx_id` | `String` |
| `mutation_count` | `usize` |

### Usage Example

```rust
struct AuditHook;

impl SessionHook for AuditHook {
    fn before_query(&self, ctx: &HookContext) -> uni_db::Result<()> {
        tracing::info!(session = %ctx.session_id, query = %ctx.query_text, "Query started");
        Ok(())
    }

    fn before_commit(&self, ctx: &CommitHookContext) -> uni_db::Result<()> {
        if ctx.mutation_count > 10_000 {
            return Err(uni_db::UniError::HookRejected {
                message: "Too many mutations in one commit".into(),
            });
        }
        Ok(())
    }
}

let mut session = db.session();
#[allow(deprecated)]
session.add_hook("audit", AuditHook);
```

`Session::add_hook` and the other hook methods are deprecated; a hook registered
as a plugin (`Uni::add_plugin(uni_plugin_host::hooks::BuiltinHookPlugin::new(...))`)
fires for every session.

The query hooks run once for every statement that the authorization policies
allowed: queries, writes, cursors, EXPLAIN, PROFILE, prepared statements and
Locy programs, in a session or a transaction. `Transaction::apply` is one
statement with the text `<locy-apply>`. For a statement that fails or is
cancelled, the hook gets its duration and no other metrics. Implement
`after_query_outcome` instead of `after_query` to learn how a statement ended; a
phased hook reads `ctx.outcome`.

A plugin can also implement the phased `uni_plugin::traits::hook::SessionHook`
directly. Its `on_execute_start` runs once per statement, after parse and logical
planning and right before execution (also for plan-cache hits, cursors and
PROFILE; once per Locy program; not for EXPLAIN, and not when parse or planning
fails); `HookOutcome::Reject` stops the statement with `UniError::HookRejected`.
`on_abort` runs once when a transaction ends without committing, with
`ctx.reason` set to `"rollback"`, `"dropped without commit"` or
`"commit failed: <error>"`. `on_analyze` and `on_plan` are deprecated and never
called.

---

## Multi-Agent Access

Coordinate write access across multiple processes sharing the same database.

### WriteLease

```rust
pub enum WriteLease {
    Local,                          // Default: OS lock (local) or renewed lease (object store)
    DynamoDB { table: String },     // Not implemented: the open fails
    Custom(Box<dyn WriteLeaseProvider>),  // Your provider: acquire, heartbeat, release
    Unenforced,                     // No lock or lease: one writer by convention
}
```

`Local` (the default) holds a local store with an OS lock and an object store with a renewed lease. A second writable open fails with `UniError::StoreLocked`, and a handle that loses its lease (or was closed) fails writes with `UniError::WriterFenced`. Read-only handles take no lease. `DynamoDB` is not implemented, so the open fails. Timing is in `UniConfig::writer_lease` (`ttl` 30 s, `renew_interval` 10 s, `acquire_grace` 5 s, `clock_skew` 5 s). Reads see the table versions the latest manifest names; a read-only handle picks up newer ones at most once per `UniConfig::read_cut_refresh` (by default every query for a local store, once a second for an object store).

### WriteLeaseProvider Trait

```rust
#[async_trait]
pub trait WriteLeaseProvider: Send + Sync {
    async fn acquire(&self) -> Result<LeaseGuard>;
    async fn heartbeat(&self, guard: &LeaseGuard) -> Result<()>;
    async fn release(&self, guard: LeaseGuard) -> Result<()>;
}
```

**`LeaseGuard`:**

| Field | Type | Description |
|-------|------|-------------|
| `lease_id` | `String` | Unique lease acquisition ID. |
| `expires_at` | `DateTime<Utc>` | Expiration time (renew via heartbeat before this). |

### Configuration

```rust
let db = Uni::open("./shared-db")
    .write_lease(WriteLease::Local)
    .build()
    .await?;

// Or with read-only mode (no writer)
let db = Uni::open("./shared-db")
    .read_only()
    .build()
    .await?;
```

---

## Synchronous Wrappers

Blocking API wrappers for non-async contexts. Each wraps the corresponding async type with a Tokio runtime.

### UniSync

```rust
let db = UniSync::in_memory()?;
let session = db.session();
let rows = session.query("MATCH (n) RETURN count(n)")?;
db.shutdown()?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `UniSync::new(uni)` | `Result<Self>` | Wrap an existing `Uni` in a blocking runtime. |
| `UniSync::in_memory()` | `Result<Self>` | Open a temporary-directory database (blocking). |
| `session()` | `SessionSync` | Create a sync session. |
| `schema()` | `SchemaBuilderSync` | Access schema builder (sync). |
| `schema_meta()` | `Arc<Schema>` | Get current schema snapshot. |
| `shutdown()` | `Result<()>` | Graceful shutdown (blocking). |

### SessionSync

Mirrors the `Session` API, with all async methods wrapped in `block_on()`.

| Method | Returns | Notes |
|--------|---------|-------|
| `query(cypher)` | `Result<QueryResult>` | |
| `query_with(cypher)` | `QueryBuilderSync` | `.param().fetch_all()` |
| `locy(program)` | `Result<LocyResult>` | |
| `locy_with(program)` | `LocyBuilderSync` | `.param().run()` |
| `rules()` | `RuleRegistrySync` | |
| `compile_locy(program)` | `Result<CompiledProgram>` | |
| `tx()` | `Result<TransactionSync>` | |
| `tx_with()` | `TransactionBuilderSync` | |
| `watch()` | `CommitStream` | |
| `watch_with()` | `WatchBuilder` | |
| `add_hook(name, hook)` | | Deprecated. Takes `&mut self` |
| `remove_hook(name)` | `bool` | Deprecated |
| `pin_to_version(id)` | `Result<()>` | Takes `&mut self` |
| `pin_to_timestamp(ts)` | `Result<()>` | Takes `&mut self` |
| `refresh()` | `Result<()>` | Takes `&mut self` |
| `prepare(cypher)` | `Result<PreparedQuery>` | |
| `prepare_locy(program)` | `Result<PreparedLocy>` | |
| `params()` | `Params` | |
| `id()` | `&str` | |
| `capabilities()` | `SessionCapabilities` | |
| `metrics()` | `SessionMetrics` | |
| `cancel()` | | |

### TransactionSync

| Method | Returns | Notes |
|--------|---------|-------|
| `query(cypher)` | `Result<QueryResult>` | |
| `query_with(cypher)` | `TxQueryBuilderSync` | |
| `execute(cypher)` | `Result<ExecuteResult>` | |
| `execute_with(cypher)` | `ExecuteBuilderSync` | `.param()`, `.params()`, `.timeout()`, `.max_memory()`, then `.run()` |
| `locy(program)` | `Result<LocyResult>` | |
| `locy_with(program)` | `TxLocyBuilderSync` | `.param().run()` |
| `apply(derived)` | `Result<ApplyResult>` | |
| `apply_with(derived)` | `ApplyBuilderSync` | |
| `prepare(cypher)` | `Result<PreparedQuery>` | |
| `prepare_locy(program)` | `Result<PreparedLocy>` | |
| `bulk_writer()` | `BulkWriterBuilder` | |
| `appender(label)` | `AppenderBuilder` | |
| `bulk_insert_vertices(label, props)` | `Result<Vec<Vid>>` | |
| `bulk_insert_edges(type, edges)` | `Result<()>` | |
| `commit()` | `Result<CommitResult>` | Consumes self |
| `rollback()` | `()` | Consumes self |
| `is_dirty()` | `bool` | |
| `id()` | `&str` | |

---

## Session Templates

Pre-configured session factories for per-request session creation.

```rust
let template = db.session_template()
    .param("tenant", 42)
    .rules("CREATE RULE edge_rule AS MATCH (a:Node)-[:KNOWS]->(b:Node) YIELD KEY a, KEY b")?
    .hook("audit", AuditHook)
    .query_timeout(Duration::from_secs(30))
    .transaction_timeout(Duration::from_secs(60))
    .build()?;

// Cheap per-request session creation (sync, no recompilation)
let session = template.create();
```

**`SessionTemplateBuilder` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `param(key, value)` | `Self` | Bind a parameter for all sessions. |
| `rules(program)` | `Result<Self>` | Pre-compile Locy rules (eager compilation). |
| `hook(name, hook)` | `Self` | Attach a named session hook (a `SessionHook`; see [Session Hooks](#session-hooks)). |
| `query_timeout(duration)` | `Self` | Default query timeout of the sessions it creates, in place of `UniConfig::query_timeout`: applies to `query`, `run`, `query_with`, `locy` / `locy_with` (as the Locy timeout when none is set), statements in their transactions, prepared queries and profiles. An explicit `.timeout(..)` on a builder wins. |
| `transaction_timeout(duration)` | `Self` | Default timeout of the transactions its sessions open, through `tx()`, `tx_with()` (unless `.timeout(..)` is given) and `scratch()`. |
| `build()` | `Result<SessionTemplate>` | Build the template. |

**`SessionTemplate` methods:**

| Method | Returns | Description |
|--------|---------|-------------|
| `create()` | `Session` | Create a new session. Cheap: rules cloned, params cloned, hooks Arc-cloned. |

---

## Database Metrics

Snapshot of database-level metrics. Returned by `db.metrics()`.

```rust
let m = db.metrics();
println!("L0 mutations: {}", m.l0_mutation_count);
println!("Active sessions: {}", m.active_sessions);
println!("Uptime: {:?}", m.uptime);
println!("Total queries: {}", m.total_queries);
```

| Field | Type | Description |
|-------|------|-------------|
| `l0_mutation_count` | `usize` | Cumulative L0 mutations since last flush. |
| `l0_estimated_size_bytes` | `usize` | Estimated L0 buffer size. |
| `schema_version` | `u64` | Current schema version number. |
| `uptime` | `Duration` | Time since database instance was created. |
| `active_sessions` | `usize` | Currently active sessions. |
| `l1_run_count` | `usize` | Uncompacted flush generations (the count the write throttle compares with its limits). |
| `write_throttle_pressure` | `ThrottlePressure` | Write back-pressure: 0.0 below `soft_limit`, rising through the soft band, 1.0 at `hard_limit`. |
| `write_throttle_waits` | `u64` | Writes (statements, batches) that waited on the throttle. |
| `write_throttle_wait_time` | `Duration` | Total time spent in those waits. |
| `writes_stalled` | `u64` | Writes refused with `WriteStalled` (hard limit, compaction disabled). |
| `compaction_status` | `CompactionStatus` | Current compaction state. |
| `wal_size_bytes` | `u64` | WAL size in bytes. |
| `wal_lsn` | `u64` | Highest flushed WAL log sequence number. |
| `total_queries` | `u64` | Cypher statements run by all sessions and their transactions, failed ones included. |
| `total_commits` | `u64` | Total committed transactions. |
| `storage_metadata_cache_bytes` | `u64` | Bytes held by the storage engine's (Lance) metadata cache; bounded by `UniConfig::lance_metadata_cache_bytes`. |
| `storage_index_cache_bytes` | `u64` | Bytes held by the storage engine's index cache; bounded by `UniConfig::lance_index_cache_bytes`. |
| `adjacency_cache_bytes` | `u64` | Bytes of cached adjacency CSRs across the database, its forks and pinned views (one shared budget); at or under `adjacency_cache_max_bytes` whenever no running query holds a CSR. |
| `adjacency_cache_max_bytes` | `u64` | The adjacency cache budget, `UniConfig::cache_size`. |
| `adjacency_cache_evictions` | `u64` | Cached CSRs evicted to stay within the budget. |
| `adjacency_cache_warms` | `u64` | CSRs built from storage (cache misses); rising steadily under a repeated workload means the working set does not fit. |
| `adjacency_cache_oversize_admissions` | `u64` | CSRs built although each alone exceeded the budget (admitted for the query, evicted after). |
| `adjacency_overlay_bytes` | `u64` | Estimated bytes of edges in the in-memory overlay not yet folded into a CSR; not charged to the budget. |
| `adjacency_shadow_bytes` | `u64` | Estimated bytes of deleted-edge history kept for pinned readers; not charged to the budget. |
| `property_cache_bytes` | `u64` | Estimated bytes held by the property cache, bounded by `UniConfig::cache_size`. |

### SessionMetrics

Returned by `session.metrics()`.

| Field | Type | Description |
|-------|------|-------------|
| `session_id` | `String` | The session ID. |
| `active_since` | `Instant` | When the session was created. |
| `queries_executed` | `u64` | Cypher statements of the session and its transactions, failed ones and EXPLAIN included. |
| `locy_evaluations` | `u64` | Locy programs of the session and its transactions, and calls of `apply`. |
| `total_query_time` | `Duration` | Cumulative query execution time. |
| `transactions_committed` | `u64` | Committed transactions. |
| `transactions_rolled_back` | `u64` | Rolled-back transactions. |
| `total_rows_returned` | `u64` | Rows returned across all queries. |
| `total_rows_scanned` | `u64` | Rows scanned. |
| `plan_cache_hits` | `u64` | Plan cache hits. |
| `plan_cache_misses` | `u64` | Plan cache misses. |
| `plan_cache_size` | `usize` | Current plan cache entries. |

### SessionCapabilities

Returned by `session.capabilities()`.

| Field | Type | Description |
|-------|------|-------------|
| `can_write` | `bool` | Can create transactions and execute writes. |
| `can_pin` | `bool` | Supports version pinning. |
| `isolation` | `IsolationLevel` | Isolation level for transactions. |
| `has_notifications` | `bool` | Commit notifications available. |
| `write_lease` | `Option<WriteLeaseSummary>` | Write lease strategy summary. |

---

## Result Types

### QueryResult

Returned by `session.query()`, `tx.query()`, and builder terminals.

```rust
let result = session.query("MATCH (n:Person) RETURN n.name, n.age").await?;

// Iterate rows
for row in result.rows() {
    let name: String = row.get("n.name")?;
    let age: i64 = row.get("n.age")?;
}

// Metadata
println!("Columns: {:?}", result.columns());
println!("Row count: {}", result.len());
println!("Empty: {}", result.is_empty());

// Metrics (parse_time, plan_time, exec_time, total_time, rows_returned, ...)
let metrics = result.metrics();
println!("Duration: {:?}", metrics.total_time);

// Warnings, such as a declared index that could not serve the query
if result.has_warnings() {
    for warning in result.warnings() {
        println!("{warning:?}");
    }
}

// Consume into owned rows
let rows: Vec<Row> = result.into_rows();
```

### ExecuteResult

Returned by `tx.execute()` and `ExecuteBuilder::run()`.

```rust
let result = tx.execute("CREATE (:Person {name: 'Alice'})").await?;
println!("Affected rows: {}", result.affected_rows());
println!("Nodes created: {}", result.nodes_created());
```

The other counters are `nodes_deleted()`, `relationships_created()`,
`relationships_deleted()`, `properties_set()`, `properties_removed()`, `labels_added()` and
`labels_removed()`; `metrics()` has the times.

The counters are the statement's side effects in the openCypher TCK's terms:
`properties_set` (`+properties`) counts properties added or overwritten with a
different value, `properties_removed` (`-properties`) counts properties
removed, set to null, or overwritten; assigning a property the value it
already has counts nothing. A `SET`, `REMOVE` or `MERGE` action on an
existing node is not a node creation. An entity created and changed in one
statement reports only its final state. `properties_removed` counts explicit
`REMOVE` / `SET ... = null` (and overwrites) only: the properties of a deleted
node or relationship are not counted. `labels_added` /
`labels_removed` count per node whose label set actually changes
(`labelsAdded`). The TCK's side effects are a graph diff taken by its harness,
not these counters. See [Write Counters](../guides/cypher-querying.md#write-counters).

### Row

```rust
let row: &Row = result.rows().first().unwrap();

// Typed access by column name
let name: String = row.get("n.name")?;
let age: i64 = row.get("n.age")?;
let maybe_email: Option<String> = row.get("n.email").ok();

// Access by index, or untyped
let first: String = row.get_idx(0)?;
let raw: Option<&Value> = row.value("n.name");
let all: &[Value] = row.values();
```

### QueryCursor

Streaming cursor for large result sets.

```rust
let mut cursor = session.query_with("MATCH (n) RETURN n")
    .cursor()
    .await?;

while let Some(batch) = cursor.next_batch().await {
    for row in batch? {
        // Process a page of rows without loading the entire result set
    }
}

// Or drain what is left: cursor.collect_remaining().await?
```

---

## Value Types

The `Value` enum represents all data types in Uni:

```rust
#[non_exhaustive]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Bytes(Vec<u8>),
    List(Vec<Value>),
    Map(HashMap<String, Value>),
    Node(Node),        // Node { vid, labels, properties }
    Edge(Edge),        // Edge { eid, edge_type, src, dst, properties }
    Path(Path),        // Path { nodes: Vec<Node>, edges: Vec<Edge> }
    Vector(Vec<f32>),
    SparseVector { indices: Vec<u32>, values: Vec<f32> },
    BinaryVector(Vec<u8>),
    Temporal(TemporalValue),   // Date, Time, DateTime, Duration, ...
}
```

Conversions from Rust types are provided via `Into<Value>`:

```rust
Value::from(42_i64)        // Int
Value::from(3.14_f64)      // Float
Value::from("hello")       // String
Value::from(true)          // Bool
Value::from(vec![1.0_f32, 2.0, 3.0])  // Vector
```

---

## Compaction & Index Management

### Compaction

Accessed via `db.compaction()`.

```rust
// Compact a specific label or edge type
let stats = db.compaction().compact("Person").await?;

// Wait for all background compaction
db.compaction().wait().await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `compact(name)` | `Result<CompactionStats>` | Compact data for a label or edge type. |
| `wait()` | `Result<()>` | Wait for all background compaction. |

### Index Management

Accessed via `db.indexes()`.

```rust
// List all indexes
let all_indexes = db.indexes().list(None);

// List indexes for a label
let person_indexes = db.indexes().list(Some("Person"));

// Rebuild indexes (blocking)
db.indexes().rebuild("Person", false).await?;

// Rebuild indexes (background)
let task_id = db.indexes().rebuild("Person", true).await?;

// Check rebuild status
let status = db.indexes().rebuild_status().await?;

// Retry failed rebuilds
let retried = db.indexes().retry_failed().await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `list(label)` | `Vec<IndexDefinition>` | List index definitions. `None` for all indexes. |
| `rebuild(label, background)` | `Result<Option<String>>` | Rebuild indexes. Returns task ID if background. |
| `rebuild_status()` | `Result<Vec<IndexRebuildTask>>` | Status of all rebuild tasks. |
| `retry_failed()` | `Result<Vec<String>>` | Retry failed rebuild tasks. Returns retried IDs. |

---

## Models (UniXervo)

`db.xervo()` gives access to the models of the catalog. It never fails; without a catalog
`is_available()` is `false` and the calls return `UniError::Internal`. An `alias` is the name
of a model in the catalog.

| Method | Returns | Description |
|--------|---------|-------------|
| `is_available()` | `bool` | Whether a catalog or a runtime is configured. |
| `embed(alias, &texts)` | `Result<Vec<Vec<f32>>>` | One vector per text. |
| `embed_multivector(alias, &texts)` | `Result<Vec<Vec<Vec<f32>>>>` | One vector per token of each text, for a `List(Vector)` property. |
| `embed_hybrid(alias, &texts)` | `Result<(Option<..>, Option<..>)>` | Both in one pass of the model; `None` for a head it lacks. |
| `rerank(alias, query, &documents)` | `Result<Vec<ScoredDoc>>` | Documents by relevance to the query, best first. |
| `generate(alias, &messages, options)` | `Result<GenerationResult>` | Answer a conversation of `Message`s under `GenerationOptions`. |
| `generate_text(alias, &texts, options)` | `Result<GenerationResult>` | The same with plain strings, each a message of the user. |
| `extract_facts(&input, &options)` | `Result<Vec<ExtractedFact>>` | The rows of `uni.nlp.extract`. |
| `extract_entities(&input, &options)` | `Result<Vec<ExtractedEntity>>` | The rows of `uni.nlp.entities`. |
| `analyze_words(&input, &options)` | `Result<Vec<AnalyzedWord>>` | The rows of `uni.nlp.words`. |
| `analyze_sentences(&input, &options)` | `Result<Vec<AnalyzedSentence>>` | The rows of `uni.nlp.sentences`. |
| `nlp(alias, requests)` | `Result<Vec<NlpResult>>` | The model's full analysis. |
| `raw_tensor_model(alias)` | `Result<Arc<dyn RawTensorModel>>` | Tensors in, tensors out (`provider-onnx` feature). |
| `prefetch(&aliases)`, `prefetch_all()` | `Result<()>` | Load models now instead of on first use. |
| `raw_runtime()` | `Option<&Arc<ModelRuntime>>` | The runtime, to share it with another database through `UniBuilder::xervo_runtime`. |

---

## Snapshots

Named point-in-time snapshots for time travel and backup.

```rust
// Create a snapshot
let snapshot_id = db.create_snapshot("before_migration").await?;

// List snapshots
let snapshots = db.list_snapshots().await?;
for s in &snapshots {
    println!("{}: {:?}", s.snapshot_id, s.created_at);
}

// Pin a session to a snapshot
let mut session = db.session();
session.pin_to_version(&snapshot_id).await?;
let old_data = session.query("MATCH (n) RETURN count(n)").await?;
session.refresh().await?;  // Return to live state

// Restore to a snapshot taken with create_snapshot (takes effect at once)
db.restore_snapshot(&snapshot_id).await?;

// Delete it; the next compaction reclaims the versions only it kept
db.delete_snapshot(&snapshot_id).await?;
```

---

## Rule Registry

Manage pre-compiled Locy rules at database, session, or transaction scope. Rules registered at the database level are cloned into every new session.

Database-level rules are durable: their source is persisted to
`catalog/locy_rules.json` and recompiled on open, so they survive restarts.
A change is made only once it is stored: when the write fails, the call returns
the error and the rules are as they were.
Session-, transaction-, and fork-scoped rules are ephemeral. Mutating methods
are `async` because the database-level variants persist.

Registered rules are compiled against the database's plugin aggregate registry,
so an aggregate supplied by a plugin and declared monotone is accepted in a
recursive stratum. Database-level rules are recompiled against the same
registry when the database is reopened.

```rust
// Database-level (global, durable across restarts)
db.rules().register("CREATE RULE edge_rule AS MATCH (a:Node)-[:KNOWS]->(b:Node) YIELD KEY a, KEY b").await?;

// Session-level (ephemeral)
let session = db.session();
session.rules().register("
    CREATE RULE path_rule AS
    MATCH (a:Node)-[:KNOWS]->(mid:Node)
    WHERE mid IS edge_rule TO c
    YIELD KEY a, KEY c
").await?;

// Query registered rules
let names = session.rules().list();
let info = session.rules().get("edge_rule");
println!("Rules: {:?}, count: {}", names, session.rules().count());

// Remove and clear (path_rule depends on edge_rule, so remove it first)
session.rules().remove("path_rule").await?;
session.rules().clear().await?;
```

| Method | Returns | Description |
|--------|---------|-------------|
| `register(program)` | `Result<()>` | Compile and register rules from a Locy program. |
| `remove(name)` | `Result<bool>` | Remove a rule by name. Recompiles remaining rules. |
| `list()` | `Vec<String>` | List all rule names. |
| `get(name)` | `Option<RuleInfo>` | Get metadata about a rule. |
| `count()` | `usize` | Number of registered rules. |
| `clear()` | `Result<()>` | Clear all rules. |

**`RuleInfo`:**

| Field | Type | Description |
|-------|------|-------------|
| `name` | `String` | Rule name. |
| `clause_count` | `usize` | Number of clauses. |
| `is_recursive` | `bool` | Whether the rule is recursive. |
