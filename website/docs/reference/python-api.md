# Python API Reference

Reference for the `uni_db` Python bindings (v7.1.0), by task. [Python Symbols](python-api-symbols.md)
lists every class and method with its signature, [Errors](errors.md) every exception. All operations go through the **Session** (reads, Locy) or **Transaction** (writes, bulk loading) obtained from a `Uni` instance.

## Installation

```bash
pip install uni-db
```

Or build from source:

```bash
cd bindings/uni-db
pip install maturin
maturin develop --release
```

## Quick Start (Sync)

```python
import uni_db

# Open or create a database
db = uni_db.Uni.open("./people")

# Define the schema. property() declares a value that every write must supply,
# property_nullable() one that may be left out.
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()

# Create a session for reads
session = db.session()

# Write data in a transaction
with session.tx() as tx:
    tx.execute("CREATE (a:Person {name: 'Alice', age: 30})")
    tx.execute("CREATE (b:Person {name: 'Bob', age: 25})")
    tx.execute("""
        MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'})
        CREATE (a)-[:KNOWS {since: 2020}]->(b)
    """)
    tx.commit()

# Query through the session
result = session.query("MATCH (n:Person) WHERE n.age > 20 RETURN n.name AS name, n.age AS age")
for row in result:
    print(row["name"], row["age"])

# Parameterized query
result = session.query(
    "MATCH (n:Person) WHERE n.name = $name RETURN n",
    {"name": "Alice"}
)

# Release the database, so that it can be opened again
db.shutdown()
```

## Async Quick Start

```python
import uni_db
import asyncio

async def main():
    db = await uni_db.AsyncUni.open("./people")
    async with db:
        session = db.session()

        # Reads work on the session
        result = await session.query("MATCH (n:Person) RETURN n.name AS name")
        for row in result:
            print(row["name"])

        # Writes go through a transaction
        tx = await session.tx()
        await tx.execute("CREATE (:Person {name: 'Carol', age: 28})")
        await tx.commit()

asyncio.run(main())
```

---

## Core Classes

### Uni

The main synchronous entry point. Exposed as `uni_db.Uni` in Python.

#### Factory Methods (static)

| Method | Description |
|--------|-------------|
| `Uni.open(path)` | Open or create a database at the given path |
| `Uni.create(path)` | Create a new database (fails if a database is already stored there; an empty directory or prefix is fine) |
| `Uni.open_existing(path)` | Open an existing database (fails with `UniNotFoundError` when none is stored there: a missing or empty directory, or an empty object-store prefix) |
| `Uni.temporary()` | Create an ephemeral database in a scratch directory that is removed on shutdown |
| `Uni.in_memory()` | Alias for `temporary()` |
| `Uni.builder()` | Return a `UniBuilder` for advanced configuration |

```python
# Simplest usage
db = uni_db.Uni.open("./my_graph")
db.shutdown()

# In-memory for tests
db = uni_db.Uni.temporary()

# Context manager (shuts the database down on exit)
with uni_db.Uni.open("./my_graph") as db:
    session = db.session()
    ...
```

#### Instance Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `db.session()` | `Session` | Create a new query session |
| `db.session_template()` | `SessionTemplateBuilder` | Create a reusable session factory |
| `db.schema()` | `SchemaBuilder` | Start a fluent schema definition |
| `db.rules()` | `RuleRegistry` | Access the database-level Locy rule registry |
| `db.xervo()` | `Xervo` | Access embedding, generation and NLP extraction operations |
| `db.indexes()` | `Indexes` | Access index management |
| `db.compaction()` | `Compaction` | Access compaction operations |
| `db.metrics()` | `DatabaseMetrics` | Database-wide metrics snapshot |
| `db.config()` | `dict` | Current database configuration |
| `db.flush()` | `None` | Flush committed in-memory (L0) data to persistent storage |
| `db.shutdown()` | `None` | Flush, stop background tasks and release the writer lock or lease. Raises if the final flush failed (the commits stay in the WAL); the tasks stop and the lease is released either way. On a `with` block's exit the failure is raised, or, when the block is already raising, issued as a `RuntimeWarning` |
| `db.label_exists(name)` | `bool` | Check if a label exists |
| `db.edge_type_exists(name)` | `bool` | Check if an edge type exists |
| `db.list_labels()` | `list[str]` | The declared labels, and the undeclared ones that some vertex has. For an undeclared one `label_exists()` is `False` and `get_label_info()` is `None` |
| `db.list_edge_types()` | `list[str]` | List all edge type names |
| `db.get_label_info(name)` | `LabelInfo \| None` | Detailed label metadata |
| `db.get_edge_type_info(name)` | `EdgeTypeInfo \| None` | Detailed edge type metadata |
| `db.load_schema(path)` | `None` | Load schema from a JSON file |
| `db.save_schema(path)` | `None` | Save schema to a JSON file |
| `db.create_snapshot(name)` | `str` | Create a named snapshot, returns snapshot ID |
| `db.list_snapshots()` | `list[SnapshotInfo]` | List all snapshots |
| `db.restore_snapshot(snapshot_id)` | `None` | Restore database to a snapshot |
| `db.delete_snapshot(snapshot_id)` | `None` | Delete a snapshot and release the storage versions it pins |
| `db.write_lease()` | `WriteLease \| None` | Write lease set with `UniBuilder.write_lease()`, or `None` if none was set |
| `db.uri` | `str` | Path or URI backing the database (property) |
| `db.bulk_load_applied(load_id)` | `bool` | Whether the bulk load `load_id` reached its commit point |
| `db.background_task_count()` | `int` | Number of background tasks attached to the database |
| `db.recovery_trigger_skips()` | `list[dict]` | Triggers that did not fire for the commits this open recovered from the write-ahead log: `trigger`, `reason`, `recovered_commits` |

The `Uni` methods for forks are under [Forks](#forks), those for plugins under
[Plugins](#plugins).

The `count` returned by `db.get_label_info()` / `db.get_edge_type_info()` is
obtained with a Cypher `count(...)`, so it includes rows still buffered in L0
and excludes tombstoned
or superseded versions. The element name is backtick-quoted (a backtick inside it
doubled), so names containing punctuation (such as `.` or a backtick), leading
digits, or non-ASCII characters count correctly. Counting failures raise rather
than being reported as `count == 0`.

#### Metrics of the database

`db.metrics()` returns a `DatabaseMetrics`, a snapshot of these attributes:

| Attributes | Meaning |
|---|---|
| `uptime_secs`, `active_sessions`, `total_queries`, `total_commits`, `schema_version` | The handle as a whole |
| `l0_mutation_count`, `l0_estimated_size_bytes` | Committed changes in memory, not flushed yet |
| `l1_run_count`, `compaction_in_progress` | Flushed generations that wait for compaction |
| `wal_lsn`, `wal_size_bytes` | The write-ahead log |
| `write_throttle_pressure` (0 to 1), `write_throttle_waits`, `write_throttle_wait_time_secs`, `writes_stalled` | Writes slowed down or refused because compaction lags |
| `storage_metadata_cache_bytes`, `storage_index_cache_bytes`, `property_cache_bytes` | Caches of the storage |
| `adjacency_cache_bytes`, `adjacency_cache_max_bytes`, `adjacency_cache_evictions`, `adjacency_cache_warms`, `adjacency_cache_oversize_admissions`, `adjacency_overlay_bytes`, `adjacency_shadow_bytes` | Caches of the relationships |

#### Session templates

`db.session_template()` prepares what every session shall start with. Rules are compiled
once, by `rules()`.

<!-- doc-run: setup
db = uni_db.Uni.temporary()
db.schema().label("Person").property("name", "string").property_nullable("age", "int").apply()
db.session().run("CREATE (:Person {name: 'Alice', age: 30})")
db.flush()
-->

```python
template = (
    db.session_template()
    .param("tenant", "acme")
    .rules("CREATE RULE adult AS MATCH (p:Person) WHERE p.age >= 18 YIELD KEY p")
    .query_timeout(10.0)
    .build()
)
session = template.create()
print(session.params().get("tenant"), session.rules().list())
```

| `SessionTemplateBuilder` | Description |
|---|---|
| `.param(name, value)` | A session parameter, read as `$session.<name>` |
| `.rules(program)` | Locy rules that are registered on the session |
| `.hook(name, hook)` | A [session hook](#session-hooks) |
| `.query_timeout(seconds)`, `.transaction_timeout(seconds)` | The timeouts of its statements and transactions |
| `.build()` | The `SessionTemplate`; its `create()` opens a session |

#### Indexes and compaction

```python
db.schema().label("Person").property("name", "string").index("name", "btree").apply()

for index in db.indexes().list("Person"):
    print(index.name, index.index_type, index.properties, index.state)

db.indexes().rebuild("Person")                          # waits for the build
task = db.indexes().rebuild("Person", background=True)  # the id of a task
print([(t.id, t.status) for t in db.indexes().rebuild_status()])

stats = db.compaction().compact("Person")
print(stats.fragments_removed, stats.bytes_reclaimed)
db.compaction().wait()
```

| Method | Returns | Description |
|---|---|---|
| `db.indexes().list(label=None)` | `list[IndexDefinitionInfo]` | The indexes of one label, or all: `name`, `index_type`, `label`, `properties`, `state` |
| `db.indexes().rebuild(label, background=False)` | `str \| None` | Build the label's indexes again; the task's id in the background |
| `db.indexes().rebuild_status()` | `list[IndexRebuildTaskInfo]` | The background builds |
| `db.indexes().retry_failed()` | `list[str]` | Start the failed builds again; the ids of their tasks |
| `db.compaction().compact(name)` | `CompactionStats` | Compact the tables of a label or relationship type |
| `db.compaction().wait()` | `None` | Wait for a compaction that is running |

---

### UniBuilder

Fluent builder for advanced database configuration. Exposed as `uni_db.UniBuilder`.

#### Factory Methods (static)

| Method | Description |
|--------|-------------|
| `UniBuilder.open(path)` | Open or create |
| `UniBuilder.create(path)` | Create new (fails if a database is stored there) |
| `UniBuilder.open_existing(path)` | Open existing (fails if no database is stored there) |
| `UniBuilder.temporary()` | Ephemeral, in a scratch directory removed on shutdown |
| `UniBuilder.in_memory()` | Alias for `temporary()` |

#### Configuration Methods (chainable)

| Method | Description |
|--------|-------------|
| `.cache_size(bytes)` | Maximum cache size in bytes |
| `.parallelism(n)` | Partitions per query plan, so how many cores one query uses; default: the number of cores |
| `.schema_file(path)` | Declare the schema in a JSON file (the form of `catalog/schema.json`) when the database opens; decoded strictly, so a misspelled key fails `build()`. Refused on a read-only handle |
| `.xervo_catalog_from_file(path)` | Configure Xervo models from a JSON file |
| `.xervo_catalog_from_str(json)` | Configure Xervo models from a JSON string |
| `.xervo_runtime(runtime)` | Reuse an existing `ModelRuntime` instead of building one ([sharing models](#sharing-models-across-databases)) |
| `.cloud_config(config_dict)` | Cloud storage credentials (`s3`, `gcs`, `azure`). Applies to remote-only and hybrid stores; unset fields fall back to the environment |
| `.storage_options(dict)` | Raw storage options (`aws_endpoint`, `azure_storage_use_emulator`, …) for both storage clients of an object-store URI; override `cloud_config` and the environment. A key that is neither an `object_store` option of the provider nor a Lance storage option is refused; `lance.<key>` passes `<key>` to Lance unchecked |
| `.config(config_dict)` | Database options (`query_timeout`, `max_query_memory`, `lance_metadata_cache_bytes`, `lance_index_cache_bytes`, etc.) |
| `.batch_size(n)` | Rows per page a query cursor hands back (default 1024) |
| `.wal_enabled(bool)` | Enable/disable write-ahead log (default `True`) |
| `.strict_schema(bool)` | Reject writes with undeclared labels/edge types (default `False`) |
| `.read_only()` | Open in read-only mode |
| `.skip_invalid_locy_rules(bool)` | Skip persisted Locy rules that no longer compile instead of failing the open |
| `.max_forks(n)` | Cap on the number of forks (Active, Pending and Tombstoned); `None` is unbounded |
| `.fork_default_ttl(timedelta)` | TTL for forks created without `.ttl(...)`; `None` for no TTL |
| `.fork_sweeper_interval(timedelta)` | How often the TTL sweeper checks for expired forks |
| `.disable_fork_sweeper(bool)` | Do not start the TTL sweeper |
| `.set_aside_stale_wal()` | Hybrid mode: when the local WAL belongs to an earlier writer of the store (`UniStaleWalError`, attributes `store`, `wal`, `segments`), move it to `wal_set_aside/` and open |
| `.write_lease(lease)` | Single-writer enforcement: `WriteLease.LOCAL()` (default lock or lease), `WriteLease.UNENFORCED()` (none, one writer by convention), `WriteLease.DYNAMODB(table)` (not implemented: the open fails); a second writable open raises `UniStoreLockedError`, a fenced handle `UniWriterFencedError` |
| `.hybrid(local_path, remote_url)` | Hybrid storage: WAL and ID allocator in `local_path` (must be the opened path), everything else at `remote_url` |
| `.build()` | Build and return the `Uni` instance |

```python
db = (
    uni_db.UniBuilder.open("./tuned")
    .cache_size(1024 * 1024 * 100)   # 100 MB cache
    .parallelism(4)
    .wal_enabled(True)
    .build()
)
db.shutdown()
```

---

### Database configuration

`UniBuilder.config({...})` and `AsyncUniBuilder.config({...})` accept every active
Rust `UniConfig` field. Calls merge, including nested dictionaries; omitted
settings retain their values, the last setter wins, and a rejected call leaves
earlier settings intact. `db.config()` returns the same keys and may be passed
to another builder. Unknown keys raise `ValueError`. The deprecated
`partial_lance_writes` no-op is deliberately rejected.

Durations accept non-negative, finite seconds or `datetime.timedelta`; readback
uses seconds. An optional duration or limit accepts `None`. Cloud credentials
still belong in `.cloud_config(...)`; `object_store` below configures request
timeouts and retries. Cloud credential dictionaries accept the same optional
fields as Rust (including `None`) and reject unknown provider-specific keys.

| Config key | Python value |
|---|---|
| `cache_size` | non-negative `int` |
| `parallelism` | non-negative `int` |
| `batch_size` | non-negative `int` |
| `execution_batch_size` | `int` or `None` |
| `max_frontier_size` | non-negative `int` |
| `auto_flush_threshold` | non-negative `int` |
| `commit_channel_capacity` | non-negative `int` |
| `auto_flush_interval` | seconds, `timedelta`, or `None` |
| `auto_flush_min_mutations` | non-negative `int` |
| `wal_enabled` | `bool` |
| `compaction` | nested `dict` (below) |
| `throttle` | nested `dict` (below) |
| `file_sandbox` | nested `dict` (below) |
| `query_timeout` | seconds or `timedelta` |
| `commit_timeout` | seconds or `timedelta` |
| `max_query_memory` | non-negative `int` |
| `regex_backtrack_limit` | non-negative `int` |
| `max_transaction_memory` | non-negative `int` |
| `max_compaction_rows` | non-negative `int` |
| `max_recursive_cte_iterations` | non-negative `int` |
| `vector_knn_default_k` | non-negative `int` |
| `lance_metadata_cache_bytes` | `int` or `None` |
| `lance_index_cache_bytes` | `int` or `None` |
| `object_store` | nested `dict` (below) |
| `index_rebuild` | nested `dict` (below) |
| `strict_schema` | `bool` |
| `defer_embeddings` | `bool` |
| `fork_fragment_warn_threshold` | non-negative `int` |
| `tx_id_reservoir_batch` | non-negative `int` |
| `async_flush_enabled` | `bool` |
| `max_pending_flushes` | non-negative `int` |
| `flush_stream_timeout` | seconds or `timedelta` |
| `drop_fork_drain_timeout` | seconds or `timedelta` |
| `flush_drain_timeout` | seconds or `timedelta` |
| `read_cut_refresh` | seconds, `timedelta`, or `None`: how often a read-only handle picks up newer flushes |
| `max_forks` | `int` or `None` |
| `fork_default_ttl` | seconds, `timedelta`, or `None` |
| `fork_sweeper_interval` | seconds or `timedelta` |
| `disable_fork_sweeper` | `bool` |
| `fork_index_build_threshold` | non-negative `int` |
| `fork_index_builder_interval` | seconds or `timedelta` |
| `disable_fork_index_builder` | `bool` |
| `ssi_enabled` | `bool` |
| `ec_flush_interval` | seconds or `timedelta` |
| `ec_flush_threshold` | non-negative `int` |
| `crdt_decode_mode` | `"strict"` (default) or `"lenient"`: how reads treat a stored CRDT that fails validation (typed error, or quarantine: logged and returned unchanged) |

Nested dictionaries accept only the following fields, merging fields individually:

| Nested config | Fields |
|---|---|
| `compaction` | `enabled`, `max_l1_runs`, `max_l1_size_bytes`, `max_l1_age`, `check_interval`, `worker_threads` (deprecated; only `1` is accepted, anything else fails at build), `frozen_segments_compact_threshold`, `version_retention` |
| `throttle` | `soft_limit`, `hard_limit`, `base_delay` |
| `file_sandbox` | `enabled`, `allowed_paths` |
| `object_store` | `connect_timeout`, `read_timeout`, `write_timeout`, `max_retries`, `retry_backoff_base`, `retry_backoff_max` |
| `index_rebuild` | `max_retries`, `retry_delay`, `worker_check_interval`, `growth_trigger_ratio`, `max_index_age`, `auto_rebuild_enabled` |
| `writer_lease` | `ttl`, `renew_interval`, `acquire_grace`, `clock_skew` (seconds; `renew_interval` must be below `ttl`, and for an object store `clock_skew + renew_interval` too) |
| `plugin_limits` | `call_timeout`, `fuel_per_call`, `max_memory_bytes`, `max_output_bytes`, `max_call_depth`, `max_concurrent_calls`: the default and the ceiling of every guest plugin load; `None` leaves the runtime's default ([Quotas](../plugins/trust-and-capabilities.md#quotas)) |
| `plugin_runtime_limits` | `rhai`, `wasm`, `extism`, `python`, each a dict of the `plugin_limits` keys: the exceptions of one runtime. A key left out inherits, `None` lifts the limit for that runtime ([One runtime apart](../plugins/trust-and-capabilities.md#one-runtime-apart)) |

Disabling `ssi_enabled` is suitable only for single-writer workloads or callers
that coordinate concurrent read-modify-write operations themselves, matching the
Rust configuration contract.

```python
from datetime import timedelta

builder = uni_db.UniBuilder.temporary().config({
    "commit_timeout": timedelta(seconds=30),
    "auto_flush_interval": None,
    "max_recursive_cte_iterations": 256,
    "object_store": {"read_timeout": 20.0, "max_retries": 3},
    "index_rebuild": {"auto_rebuild_enabled": True, "max_index_age": 3600.0},
})
db = builder.build()
effective = db.config()
```

`LocyConfig` and the dictionary passed to `locy_with(...).with_config(...)`
also accept `classifier_cache_max`, `neural_predicates_preview`, and `semiring`.
A semiring is `"add_mult_prob"`, `"max_min_prob"`, `"bdd_exact"`, or
`{"top_k_proofs": k}`. Rust's restrictions on combining semirings with
`exact_probability` still apply. Dictionary durations use `timeout`; the
`LocyConfig` constructor retains its existing `timeout_secs` keyword.

`session.compile_locy_with_config(program, config)` applies the same compiler
configuration as evaluation. Both session flavors expose
`build_fork_local_index(label, column, kind)` with `scalar_btree`, `sorted`,
`vid_uid`, `vector`, `full_text`, or `sparse`. Index building flushes and delegates
to the fork branch; it is refused on a primary session.

`session.execute_with_retry(cypher)` uses Rust's default conflict retry policy.
For Python callbacks or custom retry settings, use the existing
`uni_db.transact_with_retry` / `async_transact_with_retry` helpers.
Transaction execute and Locy builders both accept `.params({...})`.

### Plugins

`db.load_python_plugin(module_src, module_name, grants=None)` registers for every
session of that database. `session.load_python_plugin(...)` retains its
session-local scope. Async database and session methods are awaitable.
`grants` is a list of capability names (`ScalarFn`, `Procedure`, `Network`, …;
default `ScalarFn`, `AggregateFn`, `Procedure`). Every loader (Python, WASM,
Extism, Rhai, `finalize_plugin`) raises `ValueError` naming a grant that is not
a grantable capability; such a name used to be dropped. A bare quota name, such as
`"FuelPerCall"`, stands for the default of the runtime and is refused where there is
none; `limits` gives a number.

`limits` is a dict of the `plugin_limits` keys, for this plugin only:
`db.load_rhai_plugin(script, limits={"fuel_per_call": 200_000_000, "call_timeout": 60.0})`.
Every loader takes it, sync and async, and returns the limits in force under
`"limits"`. A value above `plugin_limits`, zero, or a limit the runtime cannot
enforce raises `UniInvalidArgumentError`.

`load_rhai_plugin` and `load_python_plugin` are in every published wheel.
`load_wasm_component` and `load_wasm_extism` exist only in a build from source with
their feature: `maturin develop --release --features wasm-plugins,extism-plugins`. In a
published wheel the methods are missing, so the call raises `AttributeError`.

`session.scalar_fn(...)`, `session.aggregate_fn(...)` and `session.procedure(...)` declare
functions of a plugin that is written in the program itself;
`session.finalize_plugin(plugin_id)` then loads it for that session:

```python
session = db.session()

@session.scalar_fn("fahrenheit", args=["float"], returns="float")
def fahrenheit(celsius):
    return celsius * 9 / 5 + 32

session.finalize_plugin("example.weather")
print(session.query("RETURN example.weather.fahrenheit(20.0) AS f")[0]["f"])  # 68.0
```

See [Python plugins](../plugins/loaders/pyo3.md).

`db.plugins()` returns `[(plugin_id, generation, state)]` for every plugin loaded
on the database (state lowercase, e.g. `"active"`), and
`db.remove_plugin(plugin_id)` unloads one. On `AsyncUni` both are awaitable.
Loading an id that is already installed raises `UniPluginError`.

---

### Session

The primary scope for reads and the factory for transactions. Created via `db.session()`.

Sessions are lightweight and can be created freely. Each session maintains its own plan cache, parameter store, rule registry, and version pin state.

`session.query()` is **read-only** — mutation clauses (CREATE, SET, DELETE, MERGE, REMOVE) return an error. Use `session.tx()` for writes.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int") \
  .property_nullable("tenant", "string").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()
-->

```python
session = db.session()
```

#### Query Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `session.query(cypher, params=None)` | `QueryResult` | Execute a read-only query. Rejects mutations with an error. |
| `session.query_with(cypher)` | `SessionQueryBuilder` | Fluent read query builder |
| `session.run(cypher)` | `QueryResult` | Run one statement: a read runs as `query()`, a write in its own auto-committed transaction |
| `session.flush()` | `None` | Write what is committed from memory to storage |

```python
# Simple query
result = session.query("MATCH (n:Person) RETURN n.name AS name")

# Parameterized
result = session.query(
    "MATCH (n:Person) WHERE n.age > $min RETURN n",
    {"min": 21}
)

# Builder pattern with timeout (seconds; negative, NaN, infinite or
# unrepresentable values raise ValueError)
result = (
    session.query_with("MATCH (n:Person) WHERE n.age > $min RETURN n")
    .param("min", 21)
    .timeout(5.0)
    .max_memory(50_000_000)
    .fetch_all()
)
```

#### Locy Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `session.locy(program, params=None)` | `LocyResult` | Evaluate a Locy program |
| `session.locy_with(program)` | `SessionLocyBuilder` | Fluent Locy builder |
| `session.compile_locy(program)` | `CompiledProgram` | Compile without executing |

#### Transaction Factory

| Method | Returns | Description |
|--------|---------|-------------|
| `session.tx()` | `Transaction` | Create a new transaction |
| `session.tx_with()` | `TransactionBuilder` | Transaction with options (timeout, isolation) |
| `session.scratch()` | `Transaction` | Like `tx()`, but `commit()` is refused, so its writes are always discarded |

```python
# Default transaction
tx = session.tx()
tx.rollback()

# Configured transaction
tx = session.tx_with().timeout(30.0).isolation("serialized").start()
tx.rollback()
```

A session has one open transaction at a time: starting a second one before the first is
committed or rolled back raises `UniWriteContextAlreadyActiveError`. Use a second session
for a second transaction.

#### Prepared Statements

| Method | Returns | Description |
|--------|---------|-------------|
| `session.prepare(cypher)` | `PreparedQuery` | Prepare a Cypher query |
| `session.prepare_locy(program)` | `PreparedLocy` | Prepare a Locy program |

#### Registry and Parameters

| Method | Returns | Description |
|--------|---------|-------------|
| `session.rules()` | `RuleRegistry` | Session-scoped rule registry |
| `session.params()` | `Params` | Session-scoped parameter store |

Cypher and Locy read a session parameter as `$session.<key>`, also in a transaction of the session
and from a prepared statement. Each statement reads the values set when it starts. A dict passed as
the parameter `session` wins key by key; another value under that name raises
`UniInvalidArgumentError` while the session has parameters:

```python
session.params().set("tenant", "acme")
session.query("MATCH (n:Person) WHERE n.tenant = $session.tenant RETURN n")
session.locy("CREATE RULE t AS MATCH (n:Person) WHERE n.tenant = $session.tenant YIELD KEY n")
```

| `Params` | Returns | Description |
|---|---|---|
| `.set(key, value)`, `.set_all(dict)` | `None` | Set one parameter, or several beside those there are |
| `.get(key)` | `Any \| None` | One value |
| `.get_all()` | `dict` | A copy of all |
| `.unset(key)` | `Any \| None` | Remove one; its value |

A `RuleRegistry` keeps compiled Locy rules that later programs use without declaring them.
There is one for the database (`db.rules()`), which is stored and outlives the handle, one for each session, which starts with a copy
of the database's, and one for each transaction, whose rules the commit adds to those of
its session:

| `RuleRegistry` | Returns | Description |
|---|---|---|
| `.register(program)` | `None` | Compile the rules of a program and keep them |
| `.list()`, `.count()` | `list[str]`, `int` | The names of the rules, their number |
| `.get(name)` | `RuleInfo \| None` | `name`, `clause_count`, `is_recursive` |
| `.remove(name)` | `bool` | Whether there was such a rule |
| `.clear()` | `None` | Remove all |

#### Version Pinning

| Method | Description |
|--------|-------------|
| `session.pin_to_version(snapshot_id)` | Pin to a specific snapshot version |
| `session.pin_to_timestamp(epoch_secs)` | Pin to a specific timestamp |
| `session.refresh()` | Unpin and refresh to latest version |
| `session.is_pinned()` | Check if session is pinned |

#### Notifications

| Method | Returns | Description |
|--------|---------|-------------|
| `session.watch()` | `CommitStream` | Subscribe to commit notifications |
| `session.watch_with()` | `WatchBuilder` | Filtered commit notifications |

```python
# Watch all commits
with session.watch() as stream:
    db.session().run("CREATE (:Person {name: 'Alice', age: 30})")
    for notification in stream:
        print(f"Version {notification.version}: {notification.labels_affected}")
        break  # just one

# Watch specific labels
stream = session.watch_with().labels(["Person"]).build()
stream.close()
```

`stream.close()` ends the wait of a reader in another thread or task.

#### Hooks

| Method | Description |
|--------|-------------|
| `session.add_hook(name, hook_obj)` | Register a named session hook |
| `session.remove_hook(name)` | Remove a hook by name (returns `bool`) |
| `session.list_hooks()` | List all registered hook names |
| `session.clear_hooks()` | Remove all hooks |

Hooks can implement `before_query(ctx)`, `after_query(ctx, metrics)`, `before_commit(ctx)`, and `after_commit(ctx, result)`. See [Session Hooks](#session-hooks).

```python
class AuditHook:
    def before_query(self, ctx):
        print(f"Query: {ctx['query_text']}")

    def after_commit(self, ctx, result):
        print(f"Committed version {result.version}")

session.add_hook("audit", AuditHook())
```

#### Metrics and Introspection

| Method | Returns | Description |
|--------|---------|-------------|
| `session.metrics()` | `SessionMetrics` | Session lifetime metrics |
| `session.capabilities()` | `SessionCapabilities` | Session capabilities snapshot |
| `session.id()` | `str` | Session identifier |
| `session.cancellation_token()` | `CancellationToken` | Cooperative cancellation token |
| `session.cancel()` | `None` | Cancel in-progress operations, also those of other threads; does not wait for them |

| Class | Attributes |
|---|---|
| `SessionMetrics` | `session_id`, `active_since_secs` (how long it has been open), `queries_executed`, `locy_evaluations`, `total_query_time_secs`, `total_rows_returned`, `total_rows_scanned`, `transactions_committed`, `transactions_rolled_back`, `plan_cache_hits`, `plan_cache_misses`, `plan_cache_size` |
| `SessionCapabilities` | `can_write`, `can_pin`, `isolation`, `has_notifications`, `write_lease` |

Context manager support cancels in-progress operations on exit:

```python
with db.session() as session:
    result = session.query("MATCH (n) RETURN n LIMIT 10")
```

Threads may share a session. While one of them runs a statement, `pin_to_version()`,
`pin_to_timestamp()`, `refresh()` and changes of the hooks raise `RuntimeError`, and
while one pins the session every other call does.

---

### Transaction

ACID transactions for atomic writes. Created via `session.tx()`. Supports context manager protocol (auto-rollback on exception).

```python
session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (n:Person {name: 'Alice', age: 30})")
    tx.execute("CREATE (n:Person {name: 'Bob', age: 25})")
    result = tx.query("MATCH (n:Person) RETURN count(n) AS cnt")
    tx.commit()
# If an exception occurs before commit(), the transaction is rolled back automatically.
```

#### Read Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.query(cypher, params=None)` | `QueryResult` | Read query within the transaction |
| `tx.query_with(cypher)` | `TxQueryBuilder` | Fluent query builder |

#### Write Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.execute(cypher, params=None)` | `ExecuteResult` | Execute a mutation |
| `tx.execute_with(cypher)` | `TxExecuteBuilder` | Fluent mutation builder |

#### Locy Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.locy(program, params=None)` | `LocyResult` | Evaluate Locy within the transaction |
| `tx.locy_with(program)` | `TxLocyBuilder` | Fluent Locy builder |
| `tx.apply(derived_fact_set)` | `ApplyResult` | Materialize a `DerivedFactSet` |
| `tx.apply_with(derived_fact_set)` | `ApplyBuilder` | Apply with options (`require_fresh`, `max_version_gap`) |

#### Prepared Statements

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.prepare(cypher)` | `PreparedQuery` | Prepare a Cypher query |
| `tx.prepare_locy(program)` | `PreparedLocy` | Prepare a Locy program |

#### Bulk Loading

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.bulk_writer()` | `TxBulkWriterBuilder` | High-throughput bulk data loader |
| `tx.appender(label)` | `StreamingAppender` | Streaming single-label appender |
| `tx.appender_builder(label)` | `TxAppenderBuilder` | Configurable appender builder |

#### Lifecycle

| Method | Returns | Description |
|--------|---------|-------------|
| `tx.commit()` | `CommitResult` | Commit the transaction |
| `tx.rollback()` | `None` | Rollback the transaction |
| `tx.cancel()` | `None` | Cancel in-progress operations, also those of other threads |
| `tx.rules()` | `RuleRegistry` | Transaction-scoped rule registry |
| `tx.id()` | `str` | Transaction identifier |
| `tx.started_at_version()` | `int` | Database version when started |
| `tx.is_dirty()` | `bool` | Whether the transaction has uncommitted changes |
| `tx.is_completed()` | `bool` | Whether committed or rolled back, or being committed by another thread |
| `tx.cancellation_token()` | `CancellationToken` | Cooperative cancellation token |

Threads may share a transaction. While one of them runs a statement, `commit()` and
`rollback()` raise `RuntimeError` and the transaction goes on. Leaving the `with` block
cancels such a statement, waits for its end and rolls back. Once one thread commits, every
other call raises `UniTransactionAlreadyCompletedError`.

A Python callback (a plugin function, a session hook, a classifier, a progress callback) runs
while a statement waits for it, so it cannot wait for a statement in turn. Leaving the `with`
block there, or ending an async transaction, raises `RuntimeError` while a statement of that
transaction runs, and changes nothing. The same holds for a cursor or a commit stream that is
being read. Do not work around it by waiting in the callback for another thread that makes the
call: that waits forever.

---

### Builder Classes

#### SessionQueryBuilder

Returned by `session.query_with(cypher)`. Supports chaining.

| Method | Returns | Description |
|--------|---------|-------------|
| `.param(name, value)` | self | Bind a parameter |
| `.params(dict)` | self | Bind multiple parameters |
| `.timeout(seconds)` | self | Set query timeout |
| `.max_memory(bytes)` | self | Set memory limit |
| `.cancellation_token(token)` | self | Attach cancellation token |
| `.fetch_all()` | `QueryResult` | Execute and return all rows |
| `.fetch_one()` | `Row \| None` | Execute and return first row |
| `.cursor()` | `QueryCursor` | Open a streaming cursor |
| `.explain()` | `ExplainOutput` | Explain without executing |
| `.profile()` | `(QueryResult, ProfileOutput)` | Execute with profiling |

#### SessionLocyBuilder

Returned by `session.locy_with(program)`. Supports chaining.

| Method | Returns | Description |
|--------|---------|-------------|
| `.param(name, value)` | self | Bind a parameter |
| `.params(dict)` | self | Bind multiple parameters |
| `.timeout(seconds)` | self | Set evaluation timeout |
| `.max_iterations(n)` | self | Set fixpoint iteration limit |
| `.max_memory(bytes)` | self | Set memory limit |
| `.with_config(config)` | self | Apply a `LocyConfig` or config dict |
| `.cancellation_token(token)` | self | Attach cancellation token |
| `.run()` | `LocyResult` | Execute the evaluation |
| `.explain()` | `LocyExplainOutput` | Explain without executing |
| `.profile()` | `(LocyResult, LocyProfileOutput)` | Execute with profiling |

Cancellation is enforced against the whole evaluation, not just the Cypher
statements the program dispatches, so a long-running fixpoint is interruptible.
A cancelled evaluation raises `UniCancelledError`. `session.cancel()` applies in
addition to any token passed to `.cancellation_token(token)`.

#### TransactionBuilder

Returned by `session.tx_with()`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.timeout(seconds)` | self | Set transaction timeout |
| `.isolation(level)` | self | Set isolation level (currently `"serialized"`) |
| `.start()` | `Transaction` | Start the transaction |

#### TxQueryBuilder

Returned by `tx.query_with(cypher)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.param(name, value)` | self | Bind a parameter |
| `.timeout(seconds)` | self | Set query timeout |
| `.max_memory(bytes)` | self | Set memory limit |
| `.cancellation_token(token)` | self | Attach cancellation token |
| `.fetch_all()` | `QueryResult` | Execute and return all rows |
| `.fetch_one()` | `Row \| None` | Execute and return first row |
| `.execute()` | `ExecuteResult` | Execute as a mutation |
| `.cursor()` | `QueryCursor` | Open a streaming cursor |
| `.profile()` | `(QueryResult, ProfileOutput)` | Execute with profiling |

#### TxExecuteBuilder

Returned by `tx.execute_with(cypher)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.param(name, value)` | self | Bind a parameter |
| `.params(dict)` | self | Bind multiple parameters |
| `.timeout(seconds)` | self | Set execution timeout (replaces the database `query_timeout`, up or down) |
| `.max_memory(bytes)` | self | Cap the memory the mutation may reserve |
| `.cancellation_token(token)` | self | Attach a cancellation token |
| `.run()` | `ExecuteResult` | Execute the mutation |
| `.profile()` | `(ExecuteResult, ProfileOutput)` | Execute the mutation with profiling |

```python
# Profile a transaction write end-to-end
with db.session().tx() as tx:
    res, prof = (
        tx.execute_with("CREATE (p:Person {name: $name}) RETURN p")
        .param("name", "Alice")
        .profile()
    )
    tx.commit()
    print(f"nodes_created={res.nodes_created}, total_time_ms={prof.total_time_ms}")
```

The async equivalent (`AsyncTxExecuteBuilder.profile()`) returns an awaitable that resolves to the same `(ExecuteResult, ProfileOutput)` tuple.

#### TxLocyBuilder

Returned by `tx.locy_with(program)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.param(name, value)` | self | Bind a parameter |
| `.params(dict)` | self | Bind multiple parameters |
| `.timeout(seconds)` | self | Set evaluation timeout |
| `.max_iterations(n)` | self | Set fixpoint iteration limit |
| `.max_memory(bytes)` | self | Set memory limit |
| `.with_config(config)` | self | Apply a `LocyConfig` or config dict |
| `.cancellation_token(token)` | self | Attach cancellation token |
| `.run()` | `LocyResult` | Execute the evaluation |
| `.profile()` | `(LocyResult, LocyProfileOutput)` | Execute with profiling |

As with `SessionLocyBuilder`, cancellation races the whole evaluation and raises
`UniCancelledError`. `tx.cancel()` applies in addition to any token passed to
`.cancellation_token(token)`, and also reaches `tx.apply(...)`.

#### ApplyBuilder

Returned by `tx.apply_with(derived_fact_set)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.require_fresh(bool)` | self | Fail if version gap is non-zero (the default is `True`) |
| `.allow_stale()` | self | Accept any version gap |
| `.max_version_gap(n)` | self | Maximum allowed version gap |
| `.run()` | `ApplyResult` | Execute the apply |

---

## Schema Management

### SchemaBuilder

Returned by `db.schema()`. Accumulates label and edge type definitions, then applies them atomically.

!!! note "Required and optional properties"
    `.property()` and `.vector()` declare a value that every write must supply: a node
    without it is refused with `UniConstraintError`. Declare one that may be missing with
    `.property_nullable()`, a vector as `.property_nullable(name, "vector:N")`.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
-->

```python
db.schema() \
  .label("Person") \
      .property("name", "string") \
      .property("age", "int") \
      .property_nullable("email", "string") \
      .vector("embedding", 128) \
      .index("name", "btree") \
      .done() \
  .label("Company") \
      .property("name", "string") \
      .done() \
  .edge_type("WORKS_AT", ["Person"], ["Company"]) \
      .property("since", "int") \
      .done() \
  .apply()
```

| Method | Returns | Description |
|--------|---------|-------------|
| `.label(name)` | `LabelBuilder` | Start defining a label |
| `.edge_type(name, from_labels, to_labels)` | `EdgeTypeBuilder` | Start defining an edge type |
| `.current()` | `dict` | Get the current schema as a dictionary |
| `.current_typed()` | `Schema` | Get the current schema as a typed object |
| `.apply()` | `None` | Apply all pending schema changes |

### LabelBuilder

Returned by `schema.label(name)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.property(name, data_type)` | self | Add a required property |
| `.property_nullable(name, data_type)` | self | Add a nullable property |
| `.vector(name, dimensions)` | self | Add a required (NOT NULL) vector property; use `.property_nullable(name, "vector:N")` for an optional one |
| `.index(property, index_type)` | self | Add an index on a property |
| `.unique(properties)` | self | Declare a UNIQUE constraint over a property name or a list of names, named `{label}_{properties}_unique`; `apply()` raises `UniConstraintError` and records nothing when existing vertices break it; applying it again is a no-op |
| `.done()` | `SchemaBuilder` | Return to parent builder |
| `.apply()` | `None` | Apply schema changes immediately |

The `index_type` parameter is a string or, to set options, a dict with the string as its
`"type"`:

| `index_type` | Property | Index |
|---|---|---|
| `"btree"`, `"scalar"` | scalar | B-tree: equality, ranges, prefixes |
| `"hash"` | scalar | Equality; built as a B-tree |
| `"bitmap"` | scalar with few values | Bitmap |
| `"label_list"` | `list:T` | Which lists hold a value |
| `"fulltext"` | `string` | Full-text search with BM25 |
| `"inverted"` | `list:string` | `ANY(x IN n.tags WHERE x IN [...])` |
| `"vector"` | `vector:N`, `list:vector:N` | Nearest neighbors |
| `{"type": "sparse"}` | `sparse_vector:N` | Sparse vector search. As a plain string it is refused |

An index needs a declared property of a fitting type, and a property has one vector index.
In the example, `embedding` and `tokens` show one configuration each.

```python
# Indexed properties must be declared on the label first
builder = (
    db.schema().label("Document")
    .property("name", "string")
    .vector("embedding", 768)               # VECTOR(768)
    .vector("title_embedding", 768)
    .property("tokens", "list:vector:128")  # multi-vector, for MUVERA
    .property("content", "string")
    .property("terms", "sparse_vector:30522")
)

# Simple index
builder.index("name", "btree")

# Vector index (default algorithm is ivf_pq when "algorithm" is omitted)
builder.index("embedding", {
    "type": "vector",
    "algorithm": "ivf_pq",
    "partitions": 256,
    "sub_vectors": 16,  # must divide the dimension; omit it for a fitting default
    "metric": "cosine"
})

# HNSW configuration
builder.index("title_embedding", {
    "type": "vector",
    "algorithm": "hnsw",
    "m": 32,
    "ef_construction": 400,
    "metric": "cosine"
})

# MUVERA index on a multi-vector ("list:vector:N") property (ColBERT / MaxSim)
builder.index("tokens", {
    "type": "vector",
    "algorithm": "muvera",
    "k_sim": 4,
    "reps": 20,
    "d_proj": 16,
    "inner": "ivf_pq"
})

# Full-text index with n-gram tokenizer
builder.index("content", {
    "type": "fulltext",
    "tokenizer": "ngram",
    "ngram_min": 2,
    "ngram_max": 4
})

# Sparse vector index
builder.index("terms", {"type": "sparse"})

builder.apply()
```

`"tokenizer"` is one of `"standard"` (default), `"whitespace"`, `"ngram"` or `"custom"`
(with `"custom_name"`); any other name raises `ValueError`. `ngram_min` defaults to 3 and
`ngram_max` to `max(ngram_min, 3)`. Each name builds the same index as Cypher's
`OPTIONS {tokenizer: ...}` with no other option (see
[Full-text tokenizers](../concepts/indexing.md#tokenizers)).

### EdgeTypeBuilder

Returned by `schema.edge_type(name, from_labels, to_labels)`.

| Method | Returns | Description |
|--------|---------|-------------|
| `.property(name, data_type)` | self | Add a required property |
| `.property_nullable(name, data_type)` | self | Add a nullable property |
| `.unique(properties)` | self | Declare a UNIQUE constraint over edge properties, named `{edge_type}_{properties}_unique`; checked against existing edges as for labels |
| `.done()` | `SchemaBuilder` | Return to parent builder |
| `.apply()` | `None` | Apply schema changes immediately |

---

## Bulk Loading

Bulk loading APIs are accessed through a **Transaction**.

### BulkWriter

High-throughput bulk data ingestion. Created via `tx.bulk_writer().build()`.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int") \
  .property_nullable("tenant", "string").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()
-->

```python
session = db.session()
with session.tx() as tx:
    writer = tx.bulk_writer().batch_size(10000).build()

    # Insert vertices — returns list of allocated VIDs
    vids = writer.insert_vertices("Person", [
        {"name": "Alice", "age": 30},
        {"name": "Bob", "age": 25},
    ])

    # Insert edges — (source_vid, target_vid, properties)
    writer.insert_edges("KNOWS", [
        (vids[0], vids[1], {"since": 2020}),
    ])

    # Commit bulk data and rebuild indexes
    stats = writer.commit()
    print(f"Inserted {stats.vertices_inserted} vertices, {stats.edges_inserted} edges")

    tx.commit()
```

#### TxBulkWriterBuilder

Returned by `tx.bulk_writer()`. All methods are chainable.

| Method | Description |
|--------|-------------|
| `.batch_size(n)` | Set batch size for writes |
| `.defer_vector_indexes(bool)` | `True`: vector, multi-vector and sparse-vector indexes are marked stale at commit and rebuilt by the background index worker; `False`: rebuilt before `commit()` returns. Unset: follows `async_indexes` |
| `.defer_scalar_indexes(bool)` | The same for every other index |
| `.async_indexes(bool)` | Rebuild every index kind whose `defer_*` flag is unset in the background (default `False`) |
| `.validate_constraints(bool)` | Enable/disable constraint validation |
| `.max_buffer_size_bytes(n)` | Maximum in-memory buffer size |
| `.on_progress(callback)` | Register a progress callback (receives a `BulkProgress`: `phase`, `rows_processed`, `total_rows`, `current_label`, `elapsed_secs`). It runs inside the insert or commit: calling the same writer from it raises `RuntimeError`, and an exception it raises goes to `sys.unraisablehook` while the load goes on |
| `.skip_before_triggers(bool)` | Load even though a synchronous before-trigger subscribes to what it writes, without running that trigger (by default such a load is refused) |
| `.build()` | Build the `BulkWriter` |

#### BulkWriter Methods

| Method | Returns | Description |
|--------|---------|-------------|
| `.insert_vertices(label, props_list)` | `list[int]` | Insert vertices, returns VIDs. Each row gets defaults, its declared form and its auto-embedded columns (as a Cypher `CREATE`); raises if auto-embedding fails (e.g. no embedding runtime), a CRDT is invalid or a vector has the wrong length |
| `.insert_edges(edge_type, edges)` | `None` | Insert edges as `(src, dst, props)` tuples |
| `.stats()` | `BulkStats` | Current load statistics |
| `.touched_labels()` | `list[str]` | Labels written to |
| `.touched_edge_types()` | `list[str]` | Edge types written to |
| `.commit()` | `BulkStats` | Commit data and rebuild indexes (see the outcomes below) |
| `.abort()` | `None` | Discard uncommitted changes |
| `.load_id` *(property)* | `str` | The load's id; readable before and after `commit()`/`abort()` |

Threads (and, on `AsyncBulkWriter`, tasks) may share one writer or streaming appender; their
calls run one after the other. On the async classes `stats()`, `touched_labels()`,
`touched_edge_types()` and `buffered_count()` are plain methods: called while an insert is
running, they block the calling thread, and so an event loop, until the insert has ended.

`BulkStats` carries `load_id` and `warnings` (steps after the commit point that
failed without affecting the load). What `commit()` raising means:

| Raised | Applied? | What to do |
|--------|----------|------------|
| nothing | yes | inspect `stats.warnings` if you like |
| `UniBulkCommitIncompleteError` | yes (committed) | **do not retry**; the next open completes it |
| `UniBulkCommitOutcomeUnknownError` | unknown | reopen, then retry only if `db.bulk_load_applied(e.load_id)` is `False` |
| `UniBulkLoadFailedError` | no | an earlier call failed after taking rows (`e.reason`); start a new load |
| any other `UniError` | no | nothing is visible; retrying is safe |

`Uni.bulk_load_applied(load_id) -> bool` (and `await AsyncUni.bulk_load_applied(load_id)`)
says whether a load reached its commit point; it raises `UniInvalidArgumentError`
for a string that is not a load id.

Context manager support (auto-aborts on exception):

```python
with session.tx() as tx:
    with tx.bulk_writer().build() as writer:
        writer.insert_vertices("Person", [{"name": "Carol", "age": 28}])
        writer.commit()
    tx.commit()
```

### StreamingAppender

Single-label streaming appender for incremental loading. Created via `tx.appender(label)`.

```python
data_source = [{"name": "Dana", "age": 41}, {"name": "Eli", "age": 19}]

with session.tx() as tx:
    appender = tx.appender("Person")
    for record in data_source:
        appender.append({"name": record["name"], "age": record["age"]})
    stats = appender.finish()
    tx.commit()
```

| Method | Description |
|--------|-------------|
| `.append(properties)` | Append a single row |
| `.write_batch(batch)` | Append a PyArrow `RecordBatch` of rows |
| `.buffered_count()` | Number of rows currently buffered |
| `.finish()` | Flush remaining rows (returns `BulkStats`) |
| `.abort()` | Discard the appended rows without committing |

#### TxAppenderBuilder

Returned by `tx.appender_builder(label)`. Configurable variant of `tx.appender()`.

| Method | Description |
|--------|-------------|
| `.batch_size(n)` | Set batch size |
| `.defer_vector_indexes(bool)` | `True`: the label's vector indexes are rebuilt in the background after `finish()` (default: before `finish()` returns) |
| `.defer_scalar_indexes(bool)` | The same for every other index |
| `.max_buffer_size_bytes(n)` | Maximum buffer size |
| `.skip_before_triggers(bool)` | As on `TxBulkWriterBuilder` |
| `.build()` | Build the `StreamingAppender` |

---

## Vector Search

Vector similarity search is exposed via Cypher using the `uni.vector.query` procedure. First, define a vector property and index in the schema:

```python
db.schema() \
  .label("Document") \
      .property("title", "string") \
      .vector("embedding", 128) \
      .index("embedding", {"type": "vector", "metric": "cosine"}) \
      .done() \
  .apply()
```

Then query:

```python
session = db.session()
query_vec = [0.1] * 128  # as many numbers as the property has dimensions
result = session.query(
    "CALL uni.vector.query('Document', 'embedding', $vec, 10) "
    "YIELD vid, distance RETURN vid, distance",
    {"vec": query_vec}
)
for row in result:
    print(row["vid"], row["distance"])
```

---

## Forks

Named, durable, isolated branches of the graph. A fork sees primary state plus
its own writes; primary is unaffected until you explicitly promote.

Every method below exists on both `Uni` and `AsyncUni` (await the async form).
Fork builders return **synchronously** — only `.build()` / `.apply()` is
awaitable — so the `await session.fork(name).ttl(td).build()` chain works as
written.

### Creating and using a fork

```python
from datetime import timedelta

session = db.session()

# Builders are synchronous; only .build() awaits.
fork = session.fork("scenario_1").ttl(timedelta(hours=1)).build()

tx = fork.tx()
tx.execute("CREATE (:Person {name: 'fork-only'})")
tx.commit()

# The fork sees primary state + its own writes; primary is unchanged.
fork.query("MATCH (p:Person) RETURN count(p) AS n")
session.is_forked()      # False on the primary session
```

`session.fork(name)` opens the fork if there is one of that name. `.new_()` demands a new
one: `build()` then raises `UniForkAlreadyExistsError` for a name that is taken.

### Session methods

| Method | Returns | Description |
|---|---|---|
| `session.fork(name)` | `ForkBuilder` | Open or create a fork. `.ttl(timedelta)` and `.new_()` if wanted, then `.build()` |
| `session.fork_schema()` | `ForkSchemaBuilder` | Fork-local schema additions: `.label(name)`, `.edge_type(name, from_labels, to_labels)`, `.apply()` |
| `session.is_forked()` | `bool` | Whether this session is scoped to a fork |

### Lifecycle and admin (on `Uni` / `AsyncUni`)

| Method | Returns | Description |
|---|---|---|
| `list_forks()` | `list[ForkInfo]` | Every known fork |
| `fork_info(name)` | `ForkInfo \| None` | One fork's metadata |
| `check_forks(name=None)` | `list[ForkCheck]` | Whether one fork, or every fork, finds the files it inherited: `sound`, `at_risk`, `copied`, `moved` or `damaged`. See [Moving and copying a store](../features/forks.md#moving-and-copying-a-store) |
| `drop_fork(name)` | `None` | Drop a leaf fork. **Refuses a fork with children or tags** |
| `drop_fork_cascade(name)` | `None` | Drop a fork and its whole subtree; refuses if any fork in it has tags |

A `ForkInfo` has `id`, `name`, `parent_fork_id`, `parent_snapshot_id`, `created_at`,
`ttl_expires_at`, `schema_version_at_creation`, `datasets` (the branch of each table that
the fork has written) and `status` (`ForkStatus.Active`, `.Pending` or `.Tombstoned`).

### Tags

Tags pin the fork branch's version. `tag_fork` flushes the fork first, so its
unflushed writes are in the tagged version, and raises `UniForkLifecycleError`
(stage `tag`) for a fork that has branched nothing yet. A tagged fork cannot be
dropped: `drop_fork` raises `UniForkTaggedError` (with `name` and `tags`) and
leaves the fork as it was, so `untag_fork` each tag first. Tags belong to their
fork: two forks can use the same tag name, and each lists and removes only its own.
A tag name has ASCII letters, digits, `.`, `-` and `_`, 64 bytes at least; another one
raises `UniInvalidArgumentError`.

| Method | Returns | Description |
|---|---|---|
| `tag_fork(fork_name, tag)` | `None` | Flush the fork and pin its current version |
| `untag_fork(fork_name, tag)` | `None` | Remove this fork's tag |
| `list_fork_tags(fork_name)` | `list[str]` | This fork's tags |

```python
db.tag_fork("scenario_1", "audit-2026-q1")
db.list_fork_tags("scenario_1")   # tags of the live fork

# Later: untag. Only a fork without tags can be dropped.
db.untag_fork("scenario_1", "audit-2026-q1")
```

### Diff and promote

| Method | Returns | Description |
|---|---|---|
| `diff_fork_primary(fork_name)` | `ForkDiff` | Fork vs primary |
| `diff_forks(a, b)` | `ForkDiff` | Two forks against each other |
| `promote_from_fork(fork_name, patterns)` | `PromoteReport` | Apply fork changes to primary |
| `promote_from_fork_with_options(fork_name, patterns, options)` | `PromoteReport` | As above, with a `PromoteOptions` |

Diff identity is a **content-addressed UID**, not a VID, so sibling forks and
entirely unrelated forks compare correctly even when their VIDs collide. An
edited row pairs back into `changed` (a `VertexPropertyChange` /
`EdgePropertyChange` with one `PropertyChange(key, before, after)` per
property): vertices by `(label, ext_id)` always, and, when one side is the
other's ancestor (primary against a fork, or a fork against its descendant),
vertices by inherited `vid` and edges by inherited `eid` too. Ids never pair
between unrelated forks.

```python
diff = db.diff_fork_primary("scenario_1")
for c in diff.vertices.changed:
    print(c.label, c.ext_id, c.vid, [(p.key, p.before, p.after) for p in c.changes])
```

A `ForkDiff` has `vertices` and `edges`, each with the lists `added`, `deleted` and
`changed`. `is_empty()` and `total_rows()` sum it up, and `invert()` gives the diff seen
from the other side.

Promote runs inside **one** primary transaction across every pattern, so a
failure on pattern *N* rolls back patterns 1..*N*-1. Mix vertex and edge patterns
in a single call when edges need their endpoints promoted alongside them —
otherwise fork-only endpoints surface as `edges_skipped_no_endpoint`.

```python
from uni_db import PromotePattern

report = db.promote_from_fork("scenario_1", [
    PromotePattern.label("Person"),
    PromotePattern.edge_type("KNOWS"),
])
print(report.vertices_inserted, report.edges_inserted, report.per_pattern_inserted)

# A dropped fork is gone for good. Close its sessions first.
del fork
db.drop_fork("scenario_1")
```

Both patterns take a second argument, `where_clause`, which selects rows: a Cypher
condition over the vertex `n`, or over the relationship `r` and its ends `a` and `b`, as in
`PromotePattern.label("Person", "n.age > 30")`.

A plain promote only adds rows. `PromoteOptions(upsert=False, delete_promotion=False,
on_conflict=ConflictPolicy.Skip)` changes that:

| Option | Effect |
|---|---|
| `upsert=True` | A vertex that primary has under the same label and `ext_id` is updated instead of added a second time |
| `delete_promotion=True` | What the fork deleted is deleted on primary too, and rows that primary changed since the fork are found as conflicts |
| `on_conflict` | For such a conflict: `ConflictPolicy.Skip` keeps primary's row, `ConflictPolicy.Overwrite` takes the fork's |

| `PromoteReport` | Counts |
|---|---|
| `vertices_inserted`, `vertices_updated`, `vertices_deleted`, `edges_inserted`, `per_pattern_inserted` | What was written; the last one a list with a number for each pattern |
| `vertices_skipped_uid_conflict`, `edges_skipped_duplicate`, `vertices_skipped_no_op` | Primary has the same row already |
| `vertices_conflicting` | Primary changed the row since the fork |
| `vertices_skipped_no_ext_id_for_delete` | Deleted vertices without an `ext_id`, which primary cannot be searched for |
| `edges_skipped_no_endpoint` | Primary lacks an endpoint |
| `edges_skipped` | Relationships of types that no pattern named |

A label or edge type the fork *declared* (through `fork_schema()`) must be
declared on primary first; promote checks for it before opening the transaction
and raises `UniLabelNotFoundError` / `UniEdgeTypeNotFoundError` rather than
half-committing. A schemaless label or edge type (undeclared on both sides) is
promoted as is.

---

## Locy Reasoning

Locy is Uni's built-in Datalog-based reasoning engine. Evaluate programs through a Session or Transaction.

### Basic Evaluation

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int") \
  .property_nullable("tenant", "string").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()
-->

<!-- doc-run: setup
db.session().run("CREATE (:Person {name: 'Alice', age: 30})-[:KNOWS]->(:Person {name: 'Bob', age: 25})")
-->

```python
session = db.session()
result = session.locy("""
    CREATE RULE reachable AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        YIELD KEY b

    CREATE RULE reachable AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        WHERE a IS reachable
        YIELD KEY b

    QUERY reachable
""")

# Access command results (QUERY output)
rows = result.rows()
if rows:
    for row in rows:
        print(row)

# Access derived relations
derived = result.derived  # dict: rule_name -> list[dict]

# Access evaluation statistics
print(result.stats)  # LocyStats(strata=..., iterations=..., time=...)
```

### Builder Pattern

```python
program = """
    CREATE RULE influences AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        WHERE a.name = $start_node
        DERIVE (a)-[:INFLUENCES]->(b)

    DERIVE influences
"""
result = (
    session.locy_with(program)
    .param("start_node", "Alice")
    .timeout(30.0)
    .max_iterations(500)
    .with_config({
        "strict_probability_domain": True,
        "exact_probability": True,
        "max_bdd_variables": 1000,
    })
    .run()
)
```

### Materializing Derived Facts

After evaluating a Locy program at the session level, materialize its writes into the graph. `result.derived_fact_set` holds every write of the program — `DERIVE` output and Cypher write commands, in program order — and `tx.apply` replays them in one transaction. (The program's own later commands already read those writes; see [Commands run in sequence](../locy/rule-semantics.md#commands-run-in-sequence).)

```python
result = session.locy(program, {"start_node": "Alice"})

with session.tx() as tx:
    apply_result = tx.apply(result.derived_fact_set)
    print(f"Applied {apply_result.facts_applied} facts")
    for warning in apply_result.warnings:  # e.g. changes that matched nothing
        print(warning.message)
    tx.commit()
```

A `DerivedFactSet` can be looked at first: `evaluated_at_version`, `vertex_count`,
`edge_count`, `fact_count`, `vertices` (rows by label), `edges` and `is_empty()`.

For controlled application with version gap checks:

```python
result = session.locy(program, {"start_node": "Alice"})

with session.tx() as tx:
    apply_result = (
        tx.apply_with(result.derived_fact_set)
        .require_fresh(True)
        .max_version_gap(5)
        .run()
    )
    tx.commit()
```

### LocyConfig

`with_config` takes a dict or a `LocyConfig`, whose constructor has these keyword
arguments, all optional. In a dict the timeout is called `timeout`.

| Argument | Default | Meaning |
|---|---|---|
| `max_iterations` | 1000 | Iterations of one recursive stratum |
| `timeout_secs` | not set | Limit of the whole evaluation. Not set: 300 s, and the database's `query_timeout` for each operator |
| `allow_partial` | `False` | At a limit return what there is, with `incomplete` set, instead of raising `UniLocyIncompleteError` |
| `max_explain_depth` | 100 | Depth of a derivation tree |
| `max_abduce_candidates`, `max_abduce_results` | 20, 10 | Changes that `ABDUCE` tries, and those it returns |
| `max_derived_bytes` | 256 MiB | Memory of the facts of one relation |
| `deterministic_best_by` | `True` | `BEST BY` settles a tie by the other columns |
| `strict_probability_domain` | `False` | Refuse a probability outside 0 to 1 instead of clamping it |
| `probability_epsilon` | 1e-15 | Products below this are summed as logarithms |
| `exact_probability` | `False` | Exact probabilities where facts share evidence |
| `max_bdd_variables` | 1000 | Base facts per group that the exact way may use |
| `top_k_proofs` | 0 (all) | Proofs kept for each fact |
| `semiring` | `"add_mult_prob"` | Also `"max_min_prob"`, `"bdd_exact"`, `{"top_k_proofs": k}` |
| `goal_directed` | `"auto"` | Evaluate a `QUERY` from its condition: `"on"`, `"off"`, `"shadow"` |
| `returned_rules` | `"all"` | Rules whose facts `derived` has: `"none"` or a list of names |
| `neural_predicates_preview` | `True` | Accept `CREATE MODEL` |
| `classifier_cache_max` | 100000 | Answers of classifiers that are kept |
| `max_slg_depth` | | Deprecated, without effect |

`register_classifier(alias, callable, calibrator=None)` gives a `CREATE MODEL` its
function, `classifier_aliases()` lists those registered.

```python
config = uni_db.LocyConfig(max_iterations=500, allow_partial=True)
result = (
    session.locy_with(program).param("start_node", "Alice").with_config(config).run()
)
```

### LocyResult

| Attribute/Method | Type | Description |
|------------------|------|-------------|
| `.derived` | `dict` | Derived relations: `rule_name -> list[dict]`, converted on first use |
| `.derived_async()` | awaitable of `dict` | The same without blocking the event loop |
| `.stats` | `LocyStats` | Evaluation statistics |
| `.command_results` | `list` | One result per command; an ASSUME's `AssumeCommandResult` has `.results` (one per body command), `.derived` and `.rows` |
| `.warnings` | `list[dict]` | Runtime warnings; `.warnings_list()` returns the same |
| `.compile_warnings` | `list[dict]` | What the compiler warns of: `code`, `message`, `rule_name` |
| `.notices` | `list[str]` | A bound that cut an answer, and the warnings of the program's Cypher statements |
| `.incomplete` | `dict \| None` | With `allow_partial`, what a limit cut; `None` for a complete result |
| `.timed_out` | `bool` | Whether a limit cut the evaluation: `True` exactly when `incomplete` is set |
| `.metrics` | `QueryMetrics` | Times and scan counters |
| `.approximate_groups` | `dict` | Groups with approximate probabilities: `rule_name -> list[str]` |
| `.derived_fact_set` | `DerivedFactSet \| None` | Opaque fact set for `tx.apply()`; `None` when there is nothing to apply, and always from `tx.locy(...)`, which writes into its transaction directly |
| `.rows()` | `list \| None` | Rows from the first QUERY or Cypher command, searching an ASSUME's body results depth first |
| `.columns()` | `list[str] \| None` | Column names of those rows |
| `.derived_facts(rule)` | `list \| None` | Facts for a specific rule |
| `.has_warning(code)` | `bool` | Check for a specific warning code |
| `.iterations` | `int` | Total fixpoint iterations (property) |

See [Locy Overview](../locy/index.md) for the language reference.

---

## Xervo (Embedding & Generation)

Access the configured model runtime via `db.xervo()`. Requires a Xervo catalog configured at database open time.

<!-- doc-run: skip reason="needs a model" -->
```python
db = (
    uni_db.UniBuilder.open("./graph")
    .xervo_catalog_from_file("./models.json")
    .build()
)

xervo = db.xervo()

# Check availability
if xervo.is_available():
    # Embed text -> list[list[float]]
    vectors = xervo.embed("embed/default", ["graph databases", "vector search"])

    # Generate with Message objects
    from uni_db import Message
    result = xervo.generate(
        "llm/default",
        [
            Message.system("You are a concise technical assistant."),
            Message.user("What is snapshot isolation?"),
        ],
        max_tokens=256,
        temperature=0.7,
    )
    print(result.text)    # Generated string
    print(result.usage)   # TokenUsage | None

    # Convenience wrapper -- single prompt string
    result = xervo.generate_text("llm/default", "Explain hybrid search in one sentence.")

    # NOTE: `Xervo` has no `rerank()` method. Cross-encoder reranking is a
    # *query option*, applied by the retrieval procedure:
    #
    #   CALL uni.vector.query('Doc', 'embedding', $q, 10, null, null,
    #        {reranker: 'rerank/minilm', reranker_property: 'content',
    #         reranker_query: 'How do graph databases work?'})
    #   YIELD node, score, rerank_score

    # Prefetch models at startup (best practice)
    xervo.prefetch(["embed/default", "llm/default"])   # specific aliases
    xervo.prefetch_all()                                # everything in catalog
```

### NLP Extraction

With a kniv v7 model under an `nlp` alias, `extract_facts()` and
`extract_entities()` return the same rows as the `uni.nlp.extract` and
`uni.nlp.entities` procedures, as `ExtractedFact` / `ExtractedEntity` objects.
See [NLP Extraction](../features/nlp-extraction.md) for the attributes and
their meaning.

<!-- doc-run: skip reason="needs a model" -->
```python
xervo = db.xervo()

facts = xervo.extract_facts(
    "Ada Lovelace lived in London.",           # str, list[str], or [{"speaker", "text"}]
    relations=[{"name": "lives in", "description": "the place where the head resides"}],
    entity_types=["person", "location"],
    # alias="nlp/default", schema="graph", top_per_pair=None, rel_offsets={"lives in": -0.5}
)
for f in facts:
    print(f.head_text, f.relation, f.tail_text, f.polarity, f.modality, f.margin,
          f.tail_start, f.tail_end)

entities = xervo.extract_entities("Ada Lovelace met Charles Babbage.")
for e in entities:
    print(e.text, e.entity_type, e.mentions, e.mention_starts, e.mention_ends)
```

| Method | Returns | Notes |
|---|---|---|
| `extract_facts(input, *, alias, relations, entity_types, schema, top_per_pair, rel_offsets)` | `list[ExtractedFact]` | Needs `relations` or `schema` |
| `extract_entities(input, *, alias, entity_types, schema)` | `list[ExtractedEntity]` | Skips the relation pass |

`alias=None` (the default) uses `"nlp/default"`. Span offsets count
characters, so `text[f.head_start:f.head_end]` is the mention.
Malformed arguments raise `UniInvalidArgumentError` before any model call; a
database without a Xervo runtime raises `UniInternalError`. `AsyncXervo` has
the same methods as coroutines.

`analyze_words()` and `analyze_sentences()` return the rows of
`uni.nlp.words` and `uni.nlp.sentences`, as `AnalyzedWord` /
`AnalyzedSentence` objects. They take the same `input` and only `alias`.

<!-- doc-run: skip reason="needs a model" -->
```python
for w in xervo.analyze_words("Ada Lovelace wrote the first program."):
    print(w.word, w.text, w.pos, w.lemma, w.head, w.deprel, w.morph)

for s in xervo.analyze_sentences("I love it! Did Babbage build the engine?"):
    print(s.sentence, s.text, s.sentiment, s.acts, s.act_scores)
```

| Method | Returns | Notes |
|---|---|---|
| `analyze_words(input, *, alias)` | `list[AnalyzedWord]` | `head` is another word's `word`; `None` for a sentence root |
| `analyze_sentences(input, *, alias)` | `list[AnalyzedSentence]` | `act_scores` maps every dialogue act to its probability |

### Prefetch (Best Practice)

Pre-load models at startup to avoid cold-start latency on first inference. Without prefetch, the first call to `embed()`, `generate()`, or a query that reranks pays the full model load cost (download, session init, warmup).

<!-- doc-run: skip reason="needs a model" -->
```python
xervo = db.xervo()
xervo.prefetch(["embed/default", "llm/default"])  # blocks until loaded
# All subsequent calls are instant
```

Both methods are **blocking/awaitable** and **fail-fast** — they return when all models are loaded, or raise on the first failure. Models already loaded are skipped.

### Sharing models across databases

Each database built from a catalog gets its **own** model runtime, and a runtime
holds its own copy of the loaded weights. Opening N databases on the same catalog
therefore costs N copies of every model.

Build the runtime once and pass the handle to each builder to share one resident
copy:

<!-- doc-run: skip reason="needs a model" -->
```python
runtime = uni_db.ModelRuntime.from_catalog_str(catalog_json)
# or: uni_db.ModelRuntime.from_catalog_file("./models.json")

tenants = {
    name: uni_db.UniBuilder.open(f"./kb/{name}").xervo_runtime(runtime).build()
    for name in ("alice", "bob", "carol")
}
```

Measured with `all-MiniLM-L6-v2` (22M parameters — the *smallest* useful
embedder), four databases in one process:

| | first instance | each additional |
|---|---|---|
| `xervo_catalog_from_str` | 205 MiB | **+107 MiB** |
| `xervo_runtime` | 194 MiB | **+5 MiB** |

The residual 5 MiB is the database itself; the model is no longer duplicated.
With a larger embedder, a reranker, or a generator, the saving scales with the
model rather than staying flat.

A runtime can also come from a database that already has one, which is useful
when a bootstrap database owns the catalog:

<!-- doc-run: skip reason="needs a model" -->
```python
runtime = bootstrap.xervo().raw_runtime()   # None if no Xervo is configured
db = uni_db.UniBuilder.open("./graph").xervo_runtime(runtime).build()
```

`xervo_runtime()` and the two `xervo_catalog_*` methods are mutually exclusive —
the last one called wins. The same handle works with `AsyncUniBuilder`; use
`ModelRuntime.from_catalog_str_async(...)` to build it without blocking an event
loop, which matters when the catalog uses `"warmup": "eager"`.

!!! note "Alias checking on a shared runtime"

    Opening a database whose schema binds a vector index to an embedding alias
    verifies that the alias exists in the runtime's catalog. It cannot yet verify
    that the alias's *task* produces the embedding heads those columns need — that
    check runs only on the `xervo_catalog_*` path, so a task mismatch on a shared
    runtime surfaces at first inference rather than at open.

### Async Xervo

<!-- doc-run: skip reason="needs a model" -->
```python
db = await uni_db.AsyncUni.builder() \
    .open("./graph") \
    .xervo_catalog_from_file("./models.json") \
    .build()

xervo = db.xervo()
await xervo.prefetch(["embed/default"])  # async prefetch
vectors = await xervo.embed("embed/default", ["hello"])
result = await xervo.generate_text("llm/default", "Hello!")
```

### Message Constructors

```python
from uni_db import Message

Message.user("content")        # role = "user"
Message.assistant("content")   # role = "assistant"
Message.system("content")      # role = "system"
Message("user", "content")     # explicit
```

`generate()` also accepts plain dicts with `"role"` and `"content"` keys instead of `Message` objects.

---

## Prepared Statements

Prepare a query or Locy program once, then execute it many times with different parameters. Avoids repeated parsing and planning.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int") \
  .property_nullable("tenant", "string").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()
-->

### PreparedQuery

```python
session = db.session()

# Prepare once
prepared = session.prepare("MATCH (n:Person) WHERE n.name = $name RETURN n")

# Execute many times
result1 = prepared.execute({"name": "Alice"})
result2 = prepared.execute({"name": "Bob"})

# Fluent binder pattern
result = prepared.bind().param("name", "Carol").execute()

# Get the original query text
print(prepared.query_text())
```

### PreparedLocy

```python
prepared = session.prepare_locy("""
    CREATE RULE reachable AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        WHERE a.name = $start
        YIELD KEY b

    QUERY reachable
""")

result = prepared.execute({"start": "Alice"})

# Fluent binder
result = prepared.bind().param("start", "Bob").execute()
```

Prepared statements are also available on Transactions via `tx.prepare()` and `tx.prepare_locy()`. A Locy program prepared on a transaction runs as `tx.locy()` does: it reads the transaction's uncommitted writes and snapshot, and its writes land in the transaction.

A statement prepared on a transaction is a statement of it. Once the transaction committed or rolled back, `execute()` raises `UniTransactionAlreadyCompletedError`, and a failed `execute()` makes the transaction rollback-only (a Locy program only if it had written something).

A statement prepared on a session resolves procedures and functions as `session.query()` and `session.locy()` do: plugins loaded on that session first (`session.load_python_plugin(...)`, the session's `@session.scalar_fn` / `@session.procedure` decorators), then the database's. A session's plugins are not visible to statements prepared on another session.

---

## Notifications & Hooks

### Commit Notifications (Watch)

Subscribe to real-time commit notifications from any session.

!!! note "Best-effort delivery, not a change feed"

    `watch()` runs over a bounded broadcast channel
    (`commit_channel_capacity`, default 256). A consumer that falls behind loses
    the **oldest** commits and always still receives the newest — which is correct
    for the intended use, invalidate-and-re-read, and is why `debounce()` also
    drops notifications on purpose.

    If you do **non-idempotent per-commit work** (an audit mirror, a counter),
    check `notification.dropped_before`: it reports how many commits were lost
    immediately before this one. Filter skips are never counted there, so
    `labels()` or `debounce()` cannot raise a false alarm.

    <!-- doc-run: skip reason="reads the stream opened below" -->
    ```python
    for notification in stream:
        if notification.dropped_before:
            raise RuntimeError(
                f"lost {notification.dropped_before} commits before v{notification.version}"
            )
        audit_log.append(notification)
    ```

    **If you need a contiguous feed, use CDC instead** — it guarantees contiguity,
    checkpoints, and halts on a gap rather than continuing past one.

```python
session = db.session()

# Watch with filters
stream = (
    session.watch_with()
    .labels(["Person", "Company"])
    .edge_types(["WORKS_AT"])
    .exclude_session(session.id())   # not what this session commits
    .build()
)
stream.close()

# Watch all commits. The loop ends when another thread calls stream.close().
with session.watch() as stream:
    db.session().run("CREATE (:Person {name: 'Alice'})")
    for notification in stream:
        print(f"v{notification.version}: {notification.labels_affected}")
        break
```

| `WatchBuilder` | Description |
|---|---|
| `.labels(list)`, `.edge_types(list)` | Only commits that touch one of them |
| `.exclude_session(session_id)` | Leave out what that session commits |
| `.debounce(seconds)` | At most one notification in that time; the others are dropped |
| `.build()` | A `CommitStream`, whose loop blocks the thread |
| `.build_async()` | An `AsyncCommitStream` for `async for`, from a `Session` and an `AsyncSession` alike |

`CommitNotification` fields:

| Field | Type | Description |
|-------|------|-------------|
| `version` | `int` | Database version after commit |
| `mutation_count` | `int` | Number of mutations |
| `labels_affected` | `list[str]` | Vertex labels affected |
| `edge_types_affected` | `list[str]` | Edge types affected |
| `rules_promoted` | `int` | Locy rules promoted |
| `timestamp` | `str` | ISO 8601 commit timestamp |
| `tx_id` | `str` | Transaction ID |
| `session_id` | `str` | Committing session ID |
| `causal_version` | `int` | Version when the transaction started |
| `dropped_before` | `int` | Commits lost just before this one because the reader was too slow |
| `redacted` | `bool` | Whether an authorization policy hides labels or types of this commit from the reader |

### Session Hooks

Register Python callbacks for query and commit lifecycle events:

```python
class MyHook:
    def before_query(self, ctx):
        """Called before each statement. Raise to reject."""
        if "DROP" in ctx["query_text"]:
            raise ValueError("DROP queries are forbidden")

    def after_query(self, ctx, metrics):
        """Called when a statement ends, also by failing."""
        if ctx["outcome"] == "failed":
            print(f"Failed: {ctx['query_text']}")
        if metrics.total_time_ms > 1000:
            print(f"Slow query: {ctx['query_text']}")

    def before_commit(self, ctx):
        """Called before commit. Raise to reject."""
        pass

    def after_commit(self, ctx, result):
        """Called after successful commit."""
        print(f"Committed v{result.version}: {result.mutations_committed} mutations")

session.add_hook("my_hook", MyHook())
```

`before_query` and `after_query` run once for every statement of the session and
its transactions: queries, writes, cursors, `explain`, `profile`, prepared
statements and Locy programs. `apply` is one statement with the text
`<locy-apply>`. `after_query` finds `"completed"`, `"failed"` or `"cancelled"` in
`ctx["outcome"]`. For a statement that fails or is cancelled, `metrics` holds its
duration only.

`ctx` is a dict:

| Hook | Keys |
|---|---|
| `before_query` | `session_id`, `query_text`, `query_type`, `params` |
| `after_query` | `session_id`, `query_text`, `query_type`, `outcome` |
| `before_commit`, `after_commit` | `session_id`, `tx_id`, `mutation_count` |

`after_query` and `after_commit` may also take `ctx` alone. What they raise changes
nothing any more and is passed to `sys.unraisablehook`.

---

## Data Types

### Schema Type Strings

When defining properties with strings in `SchemaBuilder`:

| Type String | Python Type | Description |
|-------------|-------------|-------------|
| `"string"` | `str` | UTF-8 string |
| `"int"` / `"int64"` | `int` | 64-bit signed integer |
| `"int32"` | `int` | 32-bit signed integer |
| `"float"` / `"float64"` | `float` | 64-bit float |
| `"float32"` | `float` | 32-bit float |
| `"bool"` | `bool` | Boolean |
| `"vector:N"` | `list[float]` | N-dimensional float vector |
| `"sparse_vector:N"` | `SparseVector` | Learned sparse vector with N terms |
| `"binary_vector:N"` | `list[int]` | N integers from 0 to 255, compared bit by bit: 64 bits are `"binary_vector:8"` |
| `"list:T"` | `list` | List of a type, as `"list:string"` or `"list:vector:128"` (a multi-vector) |
| `"map:string:T"` | `dict` | Map of a type; the keys are always strings |
| `"point:geographic"`, `"point:cartesian2d"`, `"point:cartesian3d"` | `dict` | Point |
| `"crdt:T"` | `dict` | `GCounter`, `GSet`, `ORSet`, `LWWRegister`, `LWWMap`, `Rga`, `VectorClock` or `VCRegister`, in any case |
| `"btic"` | `Btic` | Time interval with a granularity and a certainty |
| `"timestamp"` | `datetime` | Timestamp |
| `"date"` | `date` | Calendar date |
| `"time"` | `time` | Time of day |
| `"datetime"` | `datetime` | Date and time |
| `"duration"` | `timedelta` or `Duration` | Duration |
| `"json"` | `Any` | Arbitrary JSON-like value |
| `"bytes"` | `bytes` | Raw byte buffer |

The types in a name can be nested: `"map:string:list:int"`. Declare a property with
`.property(name, type)` if every write supplies it, else with
`.property_nullable(name, type)`.

### Value Limits

A Python value is stored as it is or refused; it is never rounded or wrapped.

| Python value | Result |
|--------------|--------|
| `int` beyond 64 bits | `OverflowError` |
| `Decimal`, `Fraction` or another number with an exact 64-bit float, such as `Decimal("1.5")` | stored as a float |
| The same with no exact 64-bit float, such as `Decimal("0.1")` | `ValueError`; pass `float(x)` to round it or `str(x)` to keep every digit |
| `datetime` before 1677-09-21 or after 2262-04-11 | `OverflowError` |
| `datetime` or `time` whose UTC offset has a fraction of a second | `ValueError` |
| `datetime` in a zone with rules but no name (`key` or `zone`), or one the database does not know | `ValueError`; use `zoneinfo.ZoneInfo(name)`, or a fixed offset with `astimezone()` |
| Lists and dicts nested more than 200 levels deep, or one that holds itself | `UniInvalidArgumentError` |

A string is always a string, whatever it looks like: `"123"` and `"[1,2]"` are text.

### Dates, times and durations

A value comes back as Python's own type if that holds it exactly. A finer one is of
a subclass of that type, so code written for a `datetime` or a `timedelta` works
with every value. Nothing is rounded.

| Value | Python type | Is a |
|-------|-------------|------|
| Date, time or datetime of whole microseconds | `date`, `time`, `datetime` | |
| Time or datetime with nanoseconds | `uni_db.Time`, `uni_db.DateTime` | `time`, `datetime` |
| Duration of days and less than a day of whole microseconds, of one sign | `timedelta` | |
| Any other duration without months: `PT24H`, `P1DT-1H`, nanoseconds | `uni_db.Duration` | `timedelta` |
| Duration with months, or longer than a `timedelta` (2.7 million years) | `uni_db.CalendarDuration` | |
| Date before year 1 or after 9999 | `uni_db.WideDate` | |

```python
from datetime import datetime, timedelta
from uni_db import CalendarDuration, DateTime, Duration

day = session.query("RETURN duration('PT24H') AS d")[0]["d"]
isinstance(day, timedelta)       # True
day == timedelta(days=1)         # True: Python goes by the length
day.parts                        # (months=0, days=0, seconds=86400, nanoseconds=0)

at = session.query("RETURN datetime('2024-05-06T12:30:00.123456789Z') AS t")[0]["t"]
isinstance(at, datetime)         # True
at.microsecond, at.nanosecond    # (123456, 789)
at.isoformat()                   # '2024-05-06T12:30:00.123456789+00:00'

month = CalendarDuration(months=1)
session.query("RETURN date('2024-01-31') + $m AS d", {"m": month})   # 2024-02-29
```

**Durations.** To the database 24 hours are not a day, and `parts` of a `Duration`
has the counts as they were written; those are what goes back to the database.
Everything Python does with it goes by the length, as with a `timedelta`:
comparison, `hash`, `total_seconds()`, `days`, `seconds`. `nanoseconds` is what lies
past `microseconds`, 0 to 999. A sum, a difference and a multiple by an integer keep
the counts apart. A month has no fixed length, so a `CalendarDuration` has no order
and no `total_seconds()`; add it to a date in a query.

**Times and datetimes.** `nanosecond` is 0 to 999, past `microsecond`. A value with
`nanosecond=0` equals the plain one and has its hash. Adding a `Duration` keeps the
nanoseconds, and the difference of two is a `Duration`. Python itself does the sum
when a *plain* `datetime` comes first, and rounds it down to the microsecond: write
`duration + at`, or `DateTime.of(at) + duration`.

**One type for every value.** `of` takes Python's own type, the finer one or ISO 8601
text: `Duration.of(d)`, `DateTime.of(t)`, `Time.of(t)`, `CalendarDuration.of(d)`,
`WideDate.of(d)`. `fromisoformat` and `isoformat` read and write text. All of them
can be parameters, and can be copied and pickled. A constructor takes the arguments
of Python's own type, and `nanosecond` or `nanoseconds`.

A `CalendarDuration` never equals a `timedelta`, so one you pass without months
comes back as a type it is not equal to: compare `CalendarDuration.of(result)`.

A `datetime` in a `zoneinfo.ZoneInfo` keeps the zone's name both ways. One with a
fixed offset (`datetime.timezone`) keeps the offset; its label is not stored. If this
Python has no rules for a stored zone, or others than the database used, the `tzinfo`
is a `uni_db.ZoneOffset`: the zone's name in `key`, and the offset of that value.

A datetime outside 1677 to 2262 is text to the database
([why](../guides/cypher-querying.md#datetimes-outside-the-supported-range)), and
arrives as a `str`.

### DataType Class

For programmatic type definitions, use `uni_db.DataType`:

```python
from uni_db import DataType

db.schema().label("Player") \
    .property("name", DataType.STRING()) \
    .property("age", DataType.INT64()) \
    .property("score", DataType.FLOAT64()) \
    .property("active", DataType.BOOL()) \
    .property("embedding", DataType.vector(128)) \
    .property("tags", DataType.list(DataType.STRING())) \
    .property("metadata", DataType.map(DataType.STRING(), DataType.JSON())) \
    .apply()
```

Available constructors:

| Constructor | Description |
|-------------|-------------|
| `DataType.STRING()` | UTF-8 string |
| `DataType.INT32()` | 32-bit integer |
| `DataType.INT64()` | 64-bit integer |
| `DataType.FLOAT32()` | 32-bit float |
| `DataType.FLOAT64()` | 64-bit float |
| `DataType.BOOL()` | Boolean |
| `DataType.TIMESTAMP()` | Timestamp |
| `DataType.DATE()` | Calendar date |
| `DataType.TIME()` | Time of day |
| `DataType.DATETIME()` | Date and time |
| `DataType.DURATION()` | Duration |
| `DataType.JSON()` | Arbitrary value |
| `DataType.BYTES()` | Raw byte buffer (images, audio, blobs) |
| `DataType.BTIC()` | Time interval with a granularity and a certainty |
| `DataType.vector(dimensions)` | N-dimensional float vector |
| `DataType.sparse_vector(dimensions)` | Learned sparse vector |
| `DataType.list(element_type)` | Typed list |
| `DataType.map(key_type, value_type)` | Typed map. The key type must be `DataType.STRING()`; any other is refused |
| `DataType.crdt(crdt_type)` | CRDT type |

---

## Query Results

### QueryResult

Returned by `session.query()` and `tx.query()`. Implements the sequence protocol.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
db.schema() \
  .label("Person").property("name", "string").property_nullable("age", "int") \
  .property_nullable("tenant", "string").done() \
  .edge_type("KNOWS", ["Person"], ["Person"]).property_nullable("since", "int").done() \
  .apply()
-->

<!-- doc-run: setup
db.session().run("CREATE (:Person {name: 'Alice', age: 30})-[:KNOWS]->(:Person {name: 'Bob', age: 25})")
session = db.session()
-->

```python
result = session.query("MATCH (n:Person) RETURN n.name AS name, n.age AS age")

# Iterate rows (each row is a Row; index it by column name or position)
for row in result:
    print(row["name"], row["age"])

# Index access
first = result[0]
last = result[-1]
slice = result[1:3]

# Length
print(len(result))

# Boolean (true if non-empty)
if result:
    print("Got results")
```

| Attribute | Type | Description |
|-----------|------|-------------|
| `.rows` | `list[Row]` | Result rows (`row["col"]`, `row[0]`, `row.to_dict()`) |
| `.columns` | `list[str]` | Column names |
| `.metrics` | `QueryMetrics` | Performance metrics |
| `.warnings` | `list[QueryWarning]` | Execution warnings |

### QueryMetrics

| Attribute | Type | Description |
|-----------|------|-------------|
| `.parse_time_ms` | `float` | Parse time in ms |
| `.plan_time_ms` | `float` | Planning time in ms |
| `.exec_time_ms` | `float` | Execution time in ms |
| `.total_time_ms` | `float` | Total time in ms |
| `.rows_returned` | `int` | Number of rows returned |
| `.rows_scanned` | `int` | Number of rows scanned |
| `.bytes_read` | `int` | Bytes read from storage |
| `.plan_cache_hit` | `bool` | Whether the plan was cached |
| `.l0_reads` | `int` | In-memory reads |
| `.storage_reads` | `int` | Persistent storage reads |
| `.cache_hits` | `int` | Cache hits (always 0; not populated) |
| `.branch_scans` | `int` | Scans that executed against a fork's Lance branch |
| `.snapshot_reads` | `int` | Reads that executed against a pinned snapshot |
| `.index_scans` | `int` | Lance scans whose executed plan searched a scalar index |
| `.index_comparisons` | `int` | Index comparisons across those scans |
| `.scans_reported` | `int` | Lance scans that reported stats (denominator for `index_scans`) |
| `.lance_iops` | `int` | Lance I/O operations issued (physical reads; moves across a compaction) |
| `.vector_index_scans` | `int` | Vector searches that consulted a vector index |
| `.fts_index_scans` | `int` | Full-text searches that consulted an inverted index |
| `.searches_reported` | `int` | Vector/FTS searches that reported stats (denominator for the two above) |
| `.subquery_executions` | `int` | Sub-plan executions per outer row: a correlated `EXISTS {}` / `COUNT {}` / `COLLECT {}` / `CALL {}` evaluated per row, or a correlated pattern comprehension; 0 for a subquery planned as a join |
| `.physical_plans` | `int` | Physical plans built: one for the query plus one per execution-time sub-plan |
| `.physical_plan_time_ms` | `float` | Time building those plans; part of `exec_time_ms`, distinct from `plan_time_ms` |
| `.shortest_path_searches` | `int` | BFS searches started by `shortestPath`/`allShortestPaths`, one per distinct source |
| `.shortest_path_adjacency_reads` | `int` | Per-vertex adjacency lookups by `shortestPath`/`allShortestPaths`; bounded by the vertices searched, not the paths emitted |
| `.rewrites_declined` | `int` | Optimizer rewrites the planner tried and declined (EXPLAIN lists the reasons) |
| `.rewrites_declined_by_reason` | `dict[str, int]` | `rewrites_declined` by reason code, e.g. `decorrelate.correlated_predicate` |

A counter that grows with the data where it should not is the signal these
exist for: `physical_plans` growing with the row count is a re-plan per row,
`shortest_path_searches` growing with the number of targets is a search
per row, and `shortest_path_adjacency_reads` growing with the length or number
of returned paths is output re-reading the graph.

### ExecuteResult

Returned by `tx.execute()`.

| Attribute | Type | Description |
|-----------|------|-------------|
| `.affected_rows` | `int` | Total rows affected |
| `.nodes_created` | `int` | Nodes created |
| `.nodes_deleted` | `int` | Nodes deleted |
| `.relationships_created` | `int` | Relationships created |
| `.relationships_deleted` | `int` | Relationships deleted |
| `.properties_set` | `int` | Properties added, or overwritten with a different value (`+properties`) |
| `.properties_removed` | `int` | Properties removed by `REMOVE`, set to null, or overwritten; not the properties of a deleted node or relationship |
| `.labels_added` | `int` | Labels added, counted per node (see [Write Counters](../guides/cypher-querying.md#write-counters)) |
| `.labels_removed` | `int` | Labels removed, counted per node |
| `.metrics` | `dict` | Execution metrics, with the same keys as `QueryMetrics` |

### CommitResult

Returned by `tx.commit()`.

| Attribute | Type | Description |
|-----------|------|-------------|
| `.mutations_committed` | `int` | Number of mutations committed |
| `.rules_promoted` | `int` | Locy rules promoted |
| `.version` | `int` | Database version after commit |
| `.started_at_version` | `int` | Version when the transaction started |
| `.wal_lsn` | `int` | WAL log sequence number |
| `.duration_secs` | `float` | Commit duration in seconds |
| `.rule_promotion_errors` | `list[RulePromotionError]` | Any rule promotion errors |
| `.version_gap()` | `int` | Versions between start and commit |

### ApplyResult

Returned by `tx.apply()`.

| Attribute | Type | Description |
|-----------|------|-------------|
| `.facts_applied` | `int` | Changes applied, without the unmatched ones |
| `.facts_unmatched` | `int` | Changes that did nothing, because what they match is not in the transaction's snapshot |
| `.version_gap` | `int` | Version gap at apply time |
| `.warnings` | `list[QueryWarning]` | Warnings of the replayed statements, and one that says how many changes matched nothing |

### Graph Element Types

Query results can contain graph elements with rich object types:

**Node** -- returned when a query returns a node variable (e.g., `RETURN n`):

| Attribute/Method | Type | Description |
|------------------|------|-------------|
| `.id` | `Vid` | Internal vertex identifier |
| `.labels` | `list[str]` | Node labels |
| `.properties` | `dict` | Property dictionary |
| `.get(key, default=None)` | `Any` | Get a property with default |
| `.keys()` / `.values()` / `.items()` | | Dict-like access |
| `node["key"]` | | Dict-style property access |
| `"key" in node` | | Membership test |

**Edge** -- returned when a query returns a relationship variable:

| Attribute/Method | Type | Description |
|------------------|------|-------------|
| `.id` | `Eid` | Internal edge identifier |
| `.type` | `str` | Relationship type name |
| `.start_id` | `Vid` | Source vertex ID |
| `.end_id` | `Vid` | Target vertex ID |
| `.properties` | `dict` | Property dictionary |
| `.get(key, default=None)` | `Any` | Get a property with default |

**Path** -- returned for path expressions:

| Attribute/Method | Type | Description |
|------------------|------|-------------|
| `.nodes` | `list[Node]` | Nodes along the path |
| `.edges` | `list[Edge]` | Edges connecting the nodes |
| `.start` | `Node \| None` | First node |
| `.end` | `Node \| None` | Last node |
| `.is_empty()` | `bool` | True if no edges |
| `len(path)` | `int` | Number of hops |
| `path[i]` | `Node \| Edge` | Interleaved access (even=node, odd=edge) |

### QueryCursor

Streaming cursor for large result sets. Created via `session.query_with(cypher).cursor()`.

```python
with session.query_with("MATCH (n) RETURN n").cursor() as cursor:
    print(cursor.columns)           # Column names
    row = cursor.fetch_one()        # Single Row or None
    batch = cursor.fetch_many(100)  # Up to 100 Rows
    rest = cursor.fetch_all()       # All remaining Rows
```

Every read returns `Row`, the type a `QueryResult` holds and the builders'
`fetch_one()` returns (`row["col"]`, `row[0]`, `row.get("col")`,
`row.to_dict()` for a plain dict), on the sync and the async cursor alike.

Also supports Python iterator protocol:

```python
with session.query_with("MATCH (n) RETURN n").cursor() as cursor:
    for row in cursor:
        print(row)
```

Threads, or the tasks of an async cursor, may share a cursor: their calls run one after the
other, and each row is returned once.

---

## EXPLAIN and PROFILE

Analyze query execution plans without (or with) running the query.

### EXPLAIN

```python
explain = session.query_with("MATCH (n:Person) RETURN n").explain()

print(explain.plan_text)       # Human-readable plan
print(explain.warnings)        # Declined rewrites, filters no index serves, unavailable indexes
print(explain.cost_estimates)  # Estimated rows and cost
print(explain.index_usage)     # Index usage details
print(explain.suggestions)     # Index suggestions
```

### PROFILE

```python
result, profile = session.query_with("MATCH (n:Person) RETURN n").profile()

print(f"Total time: {profile.total_time_ms}ms")
print(f"Peak memory: {profile.peak_memory_bytes} bytes")
print(profile.plan_text)   # Plan with actual row counts
print(profile.operators)   # Per-operator statistics; actual_rows / time_ms are None when unmeasured

# Planning cost. Logical planning happens before execution and is not part of
# total_time_ms; physical planning (including execution-time sub-plans) is.
print(profile.logical_planning_ms, profile.physical_planning_ms)
print(profile.physical_plans)  # 1 + one per execution-time sub-plan
print(profile.warnings)  # EXPLAIN's warnings plus rewrites declined at physical planning
```

### Locy EXPLAIN

```python
program = """
    CREATE RULE knows AS
        MATCH (a:Person)-[:KNOWS]->(b:Person)
        YIELD KEY a, KEY b

    QUERY knows
"""
explain = session.locy_with(program).explain()

print(explain.plan_text)
print(f"Strata: {explain.strata_count}")
print(f"Rules: {explain.rule_names}")
print(f"Recursive: {explain.has_recursive_strata}")
print(f"Commands: {explain.command_count}")
```

### Locy PROFILE

```python
result, profile = session.locy_with(program).profile()

print(profile)  # readable stratum -> rule -> iteration report
for stratum in profile.strata:
    for rule in stratum["rules"]:
        for it in rule["iterations"]:
            # Clause bodies are re-planned every fixpoint pass; planning_ms and
            # plans are that rule's physical planning in that iteration.
            print(rule["name"], it["iteration"], it["delta_facts"],
                  it["elapsed_ms"], it["planning_ms"], it["plans"])
```

---

## Snapshots

Point-in-time snapshots for backup and recovery.

```python
# Create a named snapshot
snapshot_id = db.create_snapshot("before-migration")

# List all snapshots
for snap in db.list_snapshots():
    print(snap.snapshot_id, snap.name, snap.created_at, snap.version_hwm)

# Restore to a snapshot (data and schema)
db.restore_snapshot(snapshot_id)
```

`db.delete_snapshot(snapshot_id)` removes one; compaction then reclaims the versions only
it kept.

### Time-Travel Reads

Pin a session to a historical version:

```python
session = db.session()
session.pin_to_version(snapshot_id)

# All queries now read from the snapshot
result = session.query("MATCH (n:Person) RETURN n")

# Or pin to a timestamp (seconds since epoch)
import time
session.pin_to_timestamp(time.time())

# Unpin and return to latest
session.refresh()
```

### Async Snapshots

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = await uni_db.AsyncUni.temporary()
await db.schema().label("Person").property("name", "string").apply()
tx = await db.session().tx()
await tx.execute("CREATE (:Person {name: 'Alice'})")
await tx.commit()
-->

```python
snapshot_id = await db.create_snapshot("pre-migration")
snapshots = await db.list_snapshots()
await db.restore_snapshot(snapshot_id)
await db.delete_snapshot(snapshot_id)
```

`SnapshotInfo` fields: `snapshot_id`, `name`, `created_at`, `version_hwm`.

---

## Error Handling

All exceptions inherit from `uni_db.UniError`, which inherits from Python's `Exception`.

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
db = uni_db.Uni.temporary()
-->

```python
import uni_db

try:
    session = db.session()
    result = session.query("INVALID CYPHER")
except uni_db.UniParseError as e:
    print(f"Parse error: {e}")
except uni_db.UniQueryError as e:
    print(f"Query error: {e}")
except uni_db.UniError as e:
    print(f"Database error: {e}")
```

### Exception Hierarchy

An error raised behind a boundary raises the class of the error itself, not
`UniQueryError`: a constraint violation inside a `CALL { }` subquery, a
procedure, a batch of `uni.periodic.iterate` or a Locy program's Cypher
command raises `UniConstraintError`, an option a nested procedure refuses
raises `UniInvalidArgumentError`, and so on. `UniQueryError` is for errors
with no more specific class.

[Errors](errors.md) lists every exception: when it occurs, the class it extends and the
attributes it carries. What a program most often tells apart:

| To catch | Class |
|---|---|
| Text that is not valid Cypher or Locy | `UniParseError` |
| A statement that cannot be planned or run, a missing `$parameter` included | `UniQueryError` |
| A refused value, option or argument | `UniTypeError`, `UniInvalidArgumentError` |
| A broken uniqueness, required value, `CHECK` or edge endpoint | `UniConstraintError` |
| A limit of time or memory | `UniTimeoutError`, `UniMemoryLimitExceededError` |
| What running the transaction again can cure | `uni_db.RETRIABLE_EXCEPTIONS`, a tuple of classes for `except` |
| Another writer has the store open | `UniStoreLockedError` |
| A Locy program that does not compile, or fails while it runs | `UniLocyCompileError`, `UniLocyRuntimeError`, both `UniQueryError`s |
| A model that names a calibration its classifier lacks | `UniModelCalibrationNotRegisteredError`, a `UniQueryError` |

### Retrying

`transact_with_retry` runs a function in a transaction, commits, and starts again after a
retriable error; `async_transact_with_retry` does the same with an `AsyncSession`.

```python
def add_person(tx):
    return tx.execute("CREATE (:Person {name: 'Alice'})")

uni_db.transact_with_retry(session, add_person, max_attempts=5)
```

---

## About the Installed Wheel

| Name | Description |
|---|---|
| `uni_db.VARIANT` | The name of the installed package, such as `uni-db` or `uni-db-cuda` |
| `uni_db.probe()` | A dict: `variant`, `platform`, `python_version` and `checks`, whether what the variant needs from the machine is there |
| `uni_db.recommend()` | The name of the package that fits this machine |

---

## Async API

The async API mirrors the sync API with classes prefixed by `Async`. A method that reads or
writes the database is awaited. One that only hands out another object is not:

| Class | Not awaited |
|---|---|
| `AsyncUni` | `session()`, `session_template()`, `schema()`, `rules()`, `xervo()`, `indexes()`, `compaction()`, `metrics()`, `config()`, `write_lease()`, `uri`, `builder()`, `recovery_trigger_skips()`, `background_task_count()` |
| `AsyncSession` | `params()`, `rules()`, `query_with()`, `locy_with()`, `tx_with()`, `fork()`, `fork_schema()` |
| `AsyncTransaction` | `rules()`, `query_with()`, `execute_with()`, `locy_with()`, `apply_with()`, `bulk_writer()`, `appender_builder()` |
| Every builder | all but the last call (`fetch_all()`, `run()`, `start()`, `build()`, `apply()`, ...) |
| `AsyncIndexes`, `AsyncXervo` | `list()`; `is_available()`, `raw_runtime()` |

Some classes have no async form and are shared:

- `Params`, and the `RuleRegistry` of a session or a transaction: their methods are plain
  calls. `AsyncUni.rules()` gives an `AsyncRuleRegistry`, whose `register()`, `remove()`
  and `clear()` are awaited, because they store the rules.
- `PreparedQuery` and `PreparedLocy`: `execute()` blocks the event loop until the
  statement has ended. Use `session.query()`, whose plan is cached as well, or call
  `execute` through `asyncio.to_thread`.
- `WatchBuilder`, from `await session.watch_with()`: `build()` gives the blocking `CommitStream`, `build_async()` an
  `AsyncCommitStream` for `async for`.

| Sync | Async |
|------|-------|
| `Uni` | `AsyncUni` |
| `UniBuilder` | `AsyncUniBuilder` |
| `Session` | `AsyncSession` |
| `Transaction` | `AsyncTransaction` |

<!-- doc-run: fresh -->
<!-- doc-run: setup
import uni_db
-->

```python
db = await uni_db.AsyncUni.open("./graph")
async with db:
    session = db.session()

    # Reads
    result = await session.query("MATCH (n:Person) RETURN n.name AS name")

    # Writes
    tx = await session.tx()
    await tx.execute("CREATE (:Person {name: 'Dave', age: 35})")
    await tx.commit()

    # Locy
    result = await session.locy(
        "CREATE RULE adult AS MATCH (p:Person) WHERE p.age >= 18 YIELD KEY p.name AS name"
    )
```

---

## See Also

- [Python Symbols](python-api-symbols.md): every class and method with its signature
- [Errors](errors.md), [Procedures](procedures.md) and [Functions](functions.md)
- [Configuration](configuration.md): every setting with its default
- [Generated documentation of the package](../api/python/index.md)
