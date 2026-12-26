# Uni Python API Reference

**Package:** `uni-db` | **Async:** prefix with `async`/`await`, use `AsyncUni`/`AsyncSession`/`AsyncTransaction`. Every sync type has an `Async` counterpart; result/data types are shared.

---

## 1. Quick Start

```python
from uni_db import Uni, DataType

db = Uni.open("./my_db")
db.schema() \
    .label("Person") \
        .property("name", DataType.STRING()) \
        .property("age", DataType.INT64()) \
    .apply()

session = db.session()
with session.tx() as tx:
    tx.execute("CREATE (:Person {name: 'Alice', age: 30})")
    tx.commit()

result = session.query("MATCH (p:Person) RETURN p.name, p.age")
for row in result:
    print(f"{row['p.name']}: {row['p.age']}")
db.shutdown()
```

---

## 2. Architecture Overview

- **Uni** -- database handle. Opens/creates DB, manages schema & storage, provides session factory. No direct queries.
- **Session** -- read scope. Holds parameters, runs queries/Locy, creates transactions.
- **Transaction** -- write scope. ACID reads+writes, bulk loading, commit/rollback. Auto-rollback via context manager.

---

## 3. Uni / AsyncUni

```python
class Uni:
    def background_task_count(self) -> int: ...
    def load_python_plugin(self, module_src: str, module_name: str, grants: list[str] | None=None) -> dict[str, Any]: ...
    def load_rhai_plugin(self, script: str, grants: list[str] | None=None) -> dict[str, Any]: ...
    def plugins(self) -> list[tuple[str, int, str]]: ...   # (plugin_id, generation, state), state lowercase e.g. "active"
    def remove_plugin(self, plugin_id: str) -> None: ...    # unloads a loaded plugin; AsyncUni: awaitable
    # Loading an id already installed raises UniPluginError (reason "already_installed").
    # Only in a build with the `wasm-plugins` / `extism-plugins` features (not the default wheel):
    def load_wasm_component(self, wasm_bytes: bytes, grants: list[str] | None=None) -> dict[str, Any]: ...
    def load_wasm_extism(self, wasm_bytes: bytes, grants: list[str] | None=None) -> dict[str, Any]: ...
    @staticmethod
    def open(path: str) -> Uni: ...
    @staticmethod
    def create(path: str) -> Uni: ...
    @staticmethod
    def open_existing(path: str) -> Uni: ...
    @staticmethod
    def temporary() -> Uni: ...
    @staticmethod
    def in_memory() -> Uni: ...
    @staticmethod
    def builder() -> UniBuilder: ...

    def session(self) -> Session: ...
    def session_template(self) -> SessionTemplateBuilder: ...

    def schema(self) -> SchemaBuilder: ...
    def label_exists(self, name: str) -> bool: ...
    def edge_type_exists(self, name: str) -> bool: ...
    def list_labels(self) -> list[str]: ...
    def list_edge_types(self) -> list[str]: ...
    def get_label_info(self, name: str) -> LabelInfo | None: ...
    def get_edge_type_info(self, name: str) -> EdgeTypeInfo | None: ...
    def load_schema(self, path: str) -> None: ...
    def save_schema(self, path: str) -> None: ...

    def rules(self) -> RuleRegistry: ...
    def xervo(self) -> Xervo: ...
    def compaction(self) -> Compaction: ...
    def indexes(self) -> Indexes: ...

    def flush(self) -> None: ...
    def create_snapshot(self, name: str) -> str: ...
    def list_snapshots(self) -> list[SnapshotInfo]: ...
    def restore_snapshot(self, snapshot_id: str) -> None: ...
    def metrics(self) -> DatabaseMetrics: ...
    def config(self) -> dict[str, Any]: ...
    def write_lease(self) -> WriteLease | None: ...
    def shutdown(self) -> None: ...
    # Context manager: __enter__ / __exit__
```

> **AsyncUni:** `open/create/temporary/flush/shutdown` and schema inspection are `async`. `session()/builder()/rules()` stay sync.

---

## 4. UniBuilder / AsyncUniBuilder

`.config(dict)` accepts every active `UniConfig` field (the Python parity test
checks the set against the Rust struct), including nested `compaction`,
`throttle`, `file_sandbox`, `object_store`, `index_rebuild` and
`writer_lease`.
Unknown fields and deprecated `partial_lance_writes` raise `ValueError`.
Durations accept seconds or `datetime.timedelta`; optional durations accept
`None`. Nested overrides merge and later setters win. `db.config()` returns
these fields with durations in seconds. Use `.cloud_config(...)` separately
for S3/GCS/Azure credentials.

`crdt_decode_mode` is `"strict"` (default) or `"lenient"`. It governs how a
read decodes a CRDT value already in storage that fails validation: strict
raises a typed error, lenient logs a warning and returns the stored value
unchanged. Writes always reject an invalid CRDT payload.

`plugin_limits` is a dict of `call_timeout` (seconds), `fuel_per_call`,
`max_memory_bytes`, `max_output_bytes`, `max_call_depth` and
`max_concurrent_calls`: the default and the ceiling of every guest plugin load.
`plugin_runtime_limits` makes exceptions for `rhai`, `wasm`, `extism` or `python`:
`{"python": {"fuel_per_call": None}}` lifts a limit Python cannot enforce, which
otherwise refuses every Python plugin.
Every plugin load method takes `limits=` with the same keys for one plugin, e.g.
`db.load_rhai_plugin(script, limits={"fuel_per_call": 200_000_000})`. A call over
a limit raises `UniPluginLimitError` (`.plugin`, `.limit`). A call over
`max_concurrent_calls` waits up to `call_timeout` instead; one made inside another
call of the same plugin raises at once.

Locy `.with_config(...)` accepts a `LocyConfig` or dictionary. Dictionary
`timeout` uses seconds/timedelta; the object constructor uses `timeout_secs`.
`semiring` accepts `"add_mult_prob"`, `"max_min_prob"`, `"bdd_exact"`, or
`{"top_k_proofs": positive_u32}`. `goal_directed` defaults to `"auto"`;
`neural_predicates_preview` defaults to `True`, and `classifier_cache_max` to
100,000. Use `.compile_locy_with_config(program, config)` for configured
compile-only checks; `.compile_locy(program)` disables neural syntax.
Classifier registration uses `.register_classifier(...)`; internal cache and
provenance-store handles are not Python config keys.

```python
class UniBuilder:
    @staticmethod
    def open(path: str) -> UniBuilder: ...
    @staticmethod
    def create(path: str) -> UniBuilder: ...
    @staticmethod
    def open_existing(path: str) -> UniBuilder: ...
    @staticmethod
    def temporary() -> UniBuilder: ...
    @staticmethod
    def in_memory() -> UniBuilder: ...

    def config(self, config: dict[str, Any]) -> UniBuilder: ...
    def cache_size(self, bytes: int) -> UniBuilder: ...
    def parallelism(self, n: int) -> UniBuilder: ...
    def batch_size(self, size: int) -> UniBuilder: ...
    def wal_enabled(self, enabled: bool) -> UniBuilder: ...
    def schema_file(self, path: str) -> UniBuilder: ...  # declared at build; strict JSON; refused when read-only
    def hybrid(self, local_path: str, remote_url: str) -> UniBuilder: ...
    def cloud_config(self, config: dict[str, Any]) -> UniBuilder: ...
    def storage_options(self, options: dict[str, str]) -> UniBuilder: ...  # raw object-store options, over cloud_config and the environment; an unknown key is refused (`lance.<key>` passes through)
    def xervo_catalog_from_str(self, json: str) -> UniBuilder: ...
    def xervo_catalog_from_file(self, path: str) -> UniBuilder: ...
    def read_only(self) -> UniBuilder: ...
    def set_aside_stale_wal(self) -> UniBuilder: ...  # hybrid: move an earlier writer's WAL aside instead of raising UniStaleWalError
    def write_lease(self, lease: WriteLease) -> UniBuilder: ...
    def xervo_runtime(self, runtime: ModelRuntime) -> UniBuilder: ...  # share one runtime across databases
    def skip_invalid_locy_rules(self, skip: bool) -> UniBuilder: ...
    def strict_schema(self, enabled: bool) -> UniBuilder: ...  # reject undeclared labels / edge types
    def max_forks(self, cap: int | None) -> UniBuilder: ...
    def fork_default_ttl(self, ttl: timedelta | None) -> UniBuilder: ...
    def fork_sweeper_interval(self, interval: timedelta) -> UniBuilder: ...
    def disable_fork_sweeper(self, disabled: bool) -> UniBuilder: ...
    def build(self) -> Uni: ...  # AsyncUniBuilder: same methods, async def build() -> AsyncUni
```

---

## 5. Session / AsyncSession

```python
class Session:
    def compile_locy_with_config(self, program: str, config: LocyConfig | dict[str, Any]) -> CompiledProgram: ...
    def build_fork_local_index(self, label: str, column: str, kind: str) -> None: ...
    def execute_with_retry(self, cypher: str) -> ExecuteResult: ...
    def replacement_scans_enabled(self) -> bool: ...
    def set_replacement_scans(self, enabled: bool) -> None: ...
    def params(self) -> Params: ...

    def query(self, cypher: str, params: dict[str, Any] | None = None) -> QueryResult: ...
    def query_with(self, cypher: str) -> SessionQueryBuilder: ...

    def locy(self, program: str, params: dict[str, Any] | None = None) -> LocyResult: ...
    def locy_with(self, program: str) -> SessionLocyBuilder: ...
    def rules(self) -> RuleRegistry: ...
    def compile_locy(self, program: str) -> CompiledProgram: ...


    def prepare(self, cypher: str) -> PreparedQuery: ...
    def prepare_locy(self, program: str) -> PreparedLocy: ...

    def tx(self) -> Transaction: ...
    def tx_with(self) -> TransactionBuilder: ...

    def pin_to_version(self, snapshot_id: str) -> None: ...
    def pin_to_timestamp(self, epoch_secs: float) -> None: ...
    def refresh(self) -> None: ...
    def is_pinned(self) -> bool: ...

    def add_hook(self, name: str, hook: Any) -> None: ...   # also remove_hook(name) -> bool, list_hooks(), clear_hooks()
    def watch(self) -> CommitStream: ...
    def watch_with(self) -> WatchBuilder: ...
    def cancel(self) -> None: ...
    def cancellation_token(self) -> CancellationToken: ...
    def id(self) -> str: ...
    def capabilities(self) -> SessionCapabilities: ...
    def metrics(self) -> SessionMetrics: ...
    # Context manager: __enter__ / __exit__
```

> **AsyncSession:** `query/run/locy/compile_locy/prepare*/tx/scratch/flush/pin_*/refresh/is_pinned/*_hook*/watch/watch_with/cancel/cancellation_token/id/capabilities/metrics/execute_with_retry` are `async`. Builder factories (`query_with/locy_with/tx_with/rules/fork/fork_schema`) stay sync.

---

## 6. Transaction / AsyncTransaction

```python
class Transaction:
    def query(self, cypher: str, params: dict[str, Any] | None = None) -> QueryResult: ...
    def query_with(self, cypher: str) -> TxQueryBuilder: ...

    def execute(self, cypher: str, params: dict[str, Any] | None = None) -> ExecuteResult: ...
    def execute_with(self, cypher: str) -> TxExecuteBuilder: ...

    def locy(self, program: str, params: dict[str, Any] | None = None) -> LocyResult: ...
    def locy_with(self, program: str) -> TxLocyBuilder: ...

    def apply(self, derived: DerivedFactSet) -> ApplyResult: ...
    def apply_with(self, derived: DerivedFactSet) -> ApplyBuilder: ...

    def commit(self) -> CommitResult: ...
    def rollback(self) -> None: ...
    def rules(self) -> RuleRegistry: ...
    def id(self) -> str: ...
    def started_at_version(self) -> int: ...
    def is_dirty(self) -> bool: ...
    def is_completed(self) -> bool: ...

    def prepare(self, cypher: str) -> PreparedQuery: ...
    def prepare_locy(self, program: str) -> PreparedLocy: ...
    def cancel(self) -> None: ...
    def cancellation_token(self) -> CancellationToken: ...

    def bulk_writer(self) -> TxBulkWriterBuilder: ...
    def appender(self, label: str) -> StreamingAppender: ...
    def appender_builder(self, label: str) -> TxAppenderBuilder: ...
    # Context manager: __enter__ / __exit__ (auto-rollback if not committed)
```

> **AsyncTransaction:** `query/execute/locy/apply/commit/rollback/prepare*/cancel/appender` are `async`, and so are the accessors `id/started_at_version/is_dirty/is_completed/cancellation_token` (`await tx.id()`). Builder factories (`query_with/execute_with/locy_with/apply_with/bulk_writer/appender_builder`) and `rules()` stay sync.

**Gotcha:** Always call `tx.commit()` explicitly -- the context manager auto-rollbacks on exception, it does NOT auto-commit.

---

## 7. Query Builders

### SessionQueryBuilder (`session.query_with(cypher)`)

| Method | Returns | Terminal? |
|---|---|---|
| `.param(name, value)` | self | |
| `.params(dict)` | self | |
| `.timeout(seconds)` | self | |
| `.max_memory(bytes)` | self | |
| `.cancellation_token(token)` | self | |
| `.fetch_all()` | `QueryResult` | yes |
| `.fetch_one()` | `Row \| None` | yes |
| `.cursor()` | `QueryCursor` | yes |

### TxQueryBuilder (`tx.query_with(cypher)`)

| Method | Returns | Terminal? |
|---|---|---|
| `.param(name, value)` | self | |
| `.timeout(seconds)` | self | |
| `.fetch_all()` | `QueryResult` | yes |
| `.fetch_one()` | `Row \| None` | yes |
| `.execute()` | `ExecuteResult` | yes |
| `.cursor()` | `QueryCursor` | yes |

### TxExecuteBuilder (`tx.execute_with(cypher)`)

`.param(name, value)`, `.params(dict)`, `.timeout(seconds)` -> self. Terminals:
- `.run()` -> `ExecuteResult` (mutation counters from the tx's private L0).
- `.profile()` -> `tuple[ExecuteResult, ProfileOutput]` (counters + per-operator timings/memory). The async variant on `AsyncTxExecuteBuilder.profile()` is awaitable.

`ProfileOutput` has `total_time_ms`, `peak_memory_bytes`, `plan_text`, `logical_planning_ms`, `physical_planning_ms` and `operators`: one dict per physical operator (children first) with `operator`, `actual_rows: int | None`, `time_ms: float | None`, `memory_bytes` and, when reported, `index_hits`. `None` means unmeasured, never zero (an operator that ran and produced nothing reports `0`). `time_ms` is the operator's own compute time, excluding children; it is `None` for a full sort and for hash, cross and nested-loop joins, whose engine metric is known to be wrong.

### TransactionBuilder (`session.tx_with()`)

`.timeout(seconds)`, `.isolation(level)` -> self. Terminal: `.start()` -> `Transaction`.

### Query analysis

Use `session.query_with(cypher).explain()` or
`session.query_with(cypher).profile()`. Streaming reads use
`session.query_with(cypher).cursor()`; Locy compile-only analysis uses
`session.locy_with(program).explain()`. These are builder terminals, not
methods directly on Session. Register Python UDFs with `session.scalar_fn(...)`.
A session-scoped plugin is visible to everything that session runs (queries,
its transactions, prepared statements, Locy, rule registration), resolved
before the instance's plugins; other sessions do not see it.


---

## 8. Locy Builders

### SessionLocyBuilder (`session.locy_with(program)`)

| Method | Returns | Terminal? |
|---|---|---|
| `.param(name, value)` | self | |
| `.params(dict)` | self | |
| `.timeout(seconds)` | self | |
| `.max_iterations(n)` | self | |
| `.with_config(dict \| LocyConfig)` | self | |
| `.cancellation_token(token)` | self | |
| `.run()` | `LocyResult` | yes |

### TxLocyBuilder (`tx.locy_with(program)`)

Same methods as SessionLocyBuilder, including `.params(dict)`. Terminal: `.run()` -> `LocyResult`.

`.cancellation_token(token)` races the token against the whole evaluation, so a long-running fixpoint is cancellable, not merely at statement boundaries; it raises `UniCancelledError`. `Transaction.cancel()` likewise reaches `tx.locy()` / `tx.locy_with()` and `tx.apply()`, not just the transaction's Cypher statements.

### ApplyBuilder (`tx.apply_with(derived)`)

`.require_fresh(bool)`, `.max_version_gap(int)` -> self. Terminal: `.run()` -> `ApplyResult`.

---

## 9. Schema Builders

```python
class SchemaBuilder:
    def current(self) -> dict[str, Any]: ...
    def current_typed(self) -> Schema: ...
    def label(self, name: str) -> LabelBuilder: ...
    def edge_type(self, name: str, from_labels: list[str], to_labels: list[str]) -> EdgeTypeBuilder: ...
    def apply(self) -> None: ...

class LabelBuilder:
    def property(self, name: str, data_type: str | DataType) -> LabelBuilder: ...
    def property_nullable(self, name: str, data_type: str | DataType) -> LabelBuilder: ...
    def vector(self, name: str, dimensions: int) -> LabelBuilder: ...
    def index(self, property: str, index_type: str | dict[str, Any]) -> LabelBuilder: ...
    def unique(self, properties: str | list[str]) -> LabelBuilder: ...  # UNIQUE constraint; apply() raises UniConstraintError over existing duplicates
    def done(self) -> SchemaBuilder: ...
    def apply(self) -> None: ...

class EdgeTypeBuilder:
    def property(self, name: str, data_type: str | DataType) -> EdgeTypeBuilder: ...
    def property_nullable(self, name: str, data_type: str | DataType) -> EdgeTypeBuilder: ...
    def unique(self, properties: str | list[str]) -> EdgeTypeBuilder: ...
    def done(self) -> SchemaBuilder: ...
    def apply(self) -> None: ...
```

---

## 10. BulkWriter & StreamingAppender

### TxBulkWriterBuilder (`tx.bulk_writer()`)

| Method | Returns |
|---|---|
| `.defer_vector_indexes(bool)` | self (True: vector indexes rebuilt in background after commit; unset follows `async_indexes`) |
| `.defer_scalar_indexes(bool)` | self (same, every non-vector index) |
| `.batch_size(int)` | self |
| `.async_indexes(bool)` | self (default for unset `defer_*`; default False) |
| `.validate_constraints(bool)` | self |
| `.max_buffer_size_bytes(int)` | self |
| `.on_progress(Callable[[BulkProgress], None])` | self |
| `.build()` | `BulkWriter` |

### BulkWriter

```python
class BulkWriter:
    def insert_vertices(self, label: str, vertices: list[dict[str, Any]]) -> list[int]: ...
    def insert_edges(self, edge_type: str, edges: list[tuple[int, int, dict[str, Any]]]) -> None: ...
    def stats(self) -> BulkStats: ...
    def commit(self) -> BulkStats: ...
    def abort(self) -> None: ...
    # Context manager: __enter__ / __exit__
```

`insert_vertices` applies defaults, the declared form and **auto-embedding** like a Cypher `CREATE`: with an `embedding` index config and no Xervo runtime it raises (supply the vector or configure a runtime). Vector dimensions are checked even with `validate_constraints(False)`. A call refused before it takes its rows has no effect; one that fails while storing them ends the load (`UniBulkLoadFailedError` from every later call, `commit()` included), as any failed `append` does. `TxAppenderBuilder` has the same `defer_vector_indexes` / `defer_scalar_indexes`.

### StreamingAppender (`tx.appender_builder(label).build()`)

```python
class StreamingAppender:
    def append(self, properties: dict[str, Any]) -> None: ...
    def write_batch(self, batch: Any) -> None: ...  # Arrow RecordBatch
    def finish(self) -> BulkStats: ...
    def abort(self) -> None: ...
    def buffered_count(self) -> int: ...
    # Context manager
```

---

## 11. Facade Types

### RuleRegistry (`db.rules()`, `session.rules()`, `tx.rules()`)

```python
class RuleRegistry:
    def register(self, program: str) -> None: ...
    def remove(self, name: str) -> bool: ...
    def list(self) -> list[str]: ...
    def get(self, name: str) -> RuleInfo | None: ...
    def clear(self) -> None: ...
    def count(self) -> int: ...
```

### Compaction (`db.compaction()`)

`compact(name: str) -> CompactionStats`, `wait() -> None`.

### Indexes (`db.indexes()`)

`list(label=None) -> list[IndexDefinitionInfo]`, `rebuild(label, background=False) -> str|None`, `rebuild_status() -> list[IndexRebuildTaskInfo]`, `retry_failed() -> list[str]`.

---

## 12. Result Types

### QueryResult

Sequence protocol: `for row in result`, `result[0]`, `len(result)`, `bool(result)`. Fields: `metrics: QueryMetrics`, `warnings: list[QueryWarning]`, `columns: list[str]`, `.rows: list[Row]`.

### Row

Dict-like: `row["col"]`, `row[0]`, `"col" in row`, `row.to_dict()`, `row.get("col")`.

### QueryCursor

`columns: list[str]`, `fetch_one() -> Row|None`, `fetch_many(n) -> list[Row]`, `fetch_all() -> list[Row]`, `close()`. Iterable (yields `Row`) + context manager; the async cursor returns the same types.

### ExecuteResult

`affected_rows`, `nodes_created`, `nodes_deleted`, `relationships_created`, `relationships_deleted`, `properties_set`, `properties_removed`, `labels_added`, `labels_removed`: all `int`. `metrics: dict[str, Any]`.

### CommitResult

`mutations_committed: int`, `version: int`, `started_at_version: int`, `wal_lsn: int`, `duration_secs: float`, `rules_promoted: int`, `rule_promotion_errors: list[RulePromotionError]`, `.version_gap() -> int`.

### ApplyResult

`facts_applied: int`, `facts_unmatched: int` (changes that matched nothing in the snapshot), `version_gap: int`, `warnings: list[QueryWarning]`.

### BulkStats

`vertices_inserted`, `edges_inserted`, `indexes_rebuilt`: `int`. `duration_secs`, `index_build_duration_secs`: `float`. `index_task_ids: list[str]`, `indexes_pending: bool`, `load_id: str` (pass to `db.bulk_load_applied(id)` after a crash or an ambiguous commit), `warnings: list[str]`.

### LocyResult

```python
class LocyResult:
    async def derived_async(self) -> dict[str, list[dict[str, Any]]]: ...
    derived: Any; stats: Any; command_results: Any; warnings: Any
    approximate_groups: Any; derived_fact_set: Any

    def has_warning(self, code: str) -> bool: ...
    def derived_facts(self, rule: str) -> list[dict[str, Any]] | None: ...
    def rows(self) -> list[dict[str, Any]] | None: ...
    def columns(self) -> list[str] | None: ...
    @property
    def iterations(self) -> int: ...
```

`.derived` materializes full rule relations synchronously and can raise an
execution error; async callers can use `await result.derived_async()`.
`rows()` and `columns()` are methods. Do not confuse these with the
`QueryResult.rows` property or with `derived_fact_set`, the mutations for apply.

### LocyStats

`strata_evaluated`, `total_iterations`, `derived_nodes`, `derived_edges`, `queries_executed`, `mutations_executed`: `int`. `evaluation_time_secs: float`, `peak_memory_bytes: int`.

### DerivedFactSet

Opaque wrapper from `LocyResult.derived_fact_set`, passed to `tx.apply()`. Properties: `evaluated_at_version`, `vertex_count`, `edge_count`, `fact_count`: `int`. `vertices: dict[str, list[dict]]`, `edges: list[dict]`, `is_empty() -> bool`.

### Node

`.id`/`.element_id: Vid`, `.labels: list[str]`, `.properties: dict[str, Any]`. Dict-like access, hashable.

### Edge

`.id`/`.element_id: Eid`, `.type: str`, `.start_id: Vid`, `.end_id: Vid`, `.properties: dict[str, Any]`. Dict-like access.

### Path

`.nodes: list[Node]`, `.edges: list[Edge]`, `.start`/`.end: Node|None`, `.is_empty() -> bool`, `len(path)` = hops.

### QueryMetrics

`parse_time_ms`, `plan_time_ms`, `exec_time_ms`, `total_time_ms`: `float`. `rows_returned`, `rows_scanned`, `bytes_read`, `l0_reads`, `storage_reads`, `cache_hits`: `int`. `plan_cache_hit: bool`.

---

## 13. Configuration

### LocyConfig

```python
class LocyConfig:
    def __new__(
        cls,
        max_iterations: int | None = None,
        timeout_secs: float | None = None,
        allow_partial: bool | None = None,
        max_explain_depth: int | None = None,
        max_slg_depth: int | None = None,
        max_abduce_candidates: int | None = None,
        max_abduce_results: int | None = None,
        max_derived_bytes: int | None = None,
        deterministic_best_by: bool | None = None,
        strict_probability_domain: bool | None = None,
        probability_epsilon: float | None = None,
        exact_probability: bool | None = None,
        max_bdd_variables: int | None = None,
        top_k_proofs: int | None = None,
        goal_directed: str | None = None,        # "auto" | "off" | "on" | "shadow"
        semiring: str | dict[str, int] | None = None,  # e.g. {"top_k_proofs": 8}
        neural_predicates_preview: bool | None = None,
        classifier_cache_max: int | None = None,
        returned_rules: str | list[str] | None = None,  # "all" | "none" | rule names
    ) -> LocyConfig: ...
    # All params available as read-only properties
```

### DataType

Simple: `STRING()`, `INT32()`, `INT64()`, `FLOAT32()`, `FLOAT64()`, `BOOL()`, `TIMESTAMP()`, `DATE()`, `TIME()`, `DATETIME()`, `DURATION()`, `JSON()`, `BTIC()`, `BYTES()`. Parameterized: `vector(dimensions)`, `sparse_vector(dimensions)`, `list(element_type)`, `map(key_type, value_type)`, `crdt(crdt_type)`.

### CrdtType

`G_COUNTER`, `G_SET`, `OR_SET`, `LWW_REGISTER`, `LWW_MAP`, `RGA`, `VECTOR_CLOCK`, `VC_REGISTER` -- all static factories.

### WriteLease

`WriteLease.LOCAL()` (default: OS lock for a local store, renewed lease for an object store), `WriteLease.UNENFORCED()` (no lock; one writer by convention), `WriteLease.DYNAMODB(table: str)` (not implemented; the open fails). A second writable open raises `UniStoreLockedError`.

### Schema Info Types

```python
class LabelInfo:
    name: str; count: int; properties: list[PropertyInfo]
    indexes: list[IndexInfo]; constraints: list[ConstraintInfo]
class EdgeTypeInfo:
    name: str; count: int; source_labels: list[str]; target_labels: list[str]
    properties: list[PropertyInfo]; indexes: list[IndexInfo]
class PropertyInfo:
    name: str; data_type: str; nullable: bool; is_indexed: bool
class IndexInfo:
    name: str; index_type: str; properties: list[str]; status: str
class SnapshotInfo:
    snapshot_id: str; name: str | None; created_at: str; version_hwm: int
```

### Prepared Statements

```python
class PreparedQuery:
    def execute(self, params: dict[str, Any] | None = None) -> QueryResult: ...
    def query_text(self) -> str: ...
    def bind(self) -> PreparedQueryBinder: ...
class PreparedLocy:
    def execute(self, params: dict[str, Any] | None = None) -> LocyResult: ...
    def program_text(self) -> str: ...
    def bind(self) -> PreparedLocyBinder: ...
```

### Session Templates

```python
class SessionTemplateBuilder:
    def param(self, key: str, value: Any) -> SessionTemplateBuilder: ...
    def rules(self, program: str) -> SessionTemplateBuilder: ...
    def hook(self, name: str, hook: Any) -> SessionTemplateBuilder: ...
    def query_timeout(self, seconds: float) -> SessionTemplateBuilder: ...
    def transaction_timeout(self, seconds: float) -> SessionTemplateBuilder: ...
    def build(self) -> SessionTemplate: ...
class SessionTemplate:
    def create(self) -> Session: ...
```

### Commit Notifications

```python
class CommitNotification:
    version: int; mutation_count: int; labels_affected: list[str]
    edge_types_affected: list[str]; rules_promoted: int; timestamp: str
    tx_id: str; session_id: str; causal_version: int; dropped_before: int
class WatchBuilder:
    def labels(self, labels: list[str]) -> WatchBuilder: ...
    def edge_types(self, types: list[str]) -> WatchBuilder: ...
    def debounce(self, seconds: float) -> WatchBuilder: ...
    def build(self) -> CommitStream: ...
    def build_async(self) -> AsyncCommitStream: ...
class CancellationToken:
    def cancel(self) -> None: ...
    def is_cancelled(self) -> bool: ...
```

### ID Types

`Vid(id: int)` / `Eid(id: int)` -- `.as_int() -> int`, `int(vid)`; supports `==` and hashing, not ordering.

---

## 14. Xervo ML Runtime

Returned by `db.xervo()`.

```python
class Xervo:
    def is_available(self) -> bool: ...
    def embed(self, alias: str, texts: list[str]) -> list[list[float]]: ...
    def generate(
        self, alias: str,
        messages: list[Message | dict[str, Any]],
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...
    def generate_text(
        self, alias: str, prompt: str,
        max_tokens: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
    ) -> GenerationResult: ...

class Message:
    role: str; content: str
    @staticmethod
    def user(text: str) -> Message: ...
    @staticmethod
    def assistant(text: str) -> Message: ...
    @staticmethod
    def system(text: str) -> Message: ...

class GenerationResult:
    text: str; usage: TokenUsage | None
class TokenUsage:
    prompt_tokens: int; completion_tokens: int; total_tokens: int
```

---

## 15. Exception Hierarchy

Every class below subclasses `UniError` (itself an `Exception`) directly, except the nested ones shown.

```
UniError (base)
  +-- UniNotFoundError
  +-- UniDatabaseLockedError   (compatibility only; never raised)
  +-- UniStoreLockedError      (another writer holds the store; .holder)
  +-- UniWriterFencedError     (this handle lost the store; .reason)
  +-- UniStaleWalError         (hybrid: an earlier writer's WAL; .store, .wal, .segments)
  +-- UniSchemaError
  +-- UniLabelNotFoundError / UniEdgeTypeNotFoundError / UniPropertyNotFoundError / UniIndexNotFoundError
  +-- UniLabelAlreadyExistsError / UniEdgeTypeAlreadyExistsError
  +-- UniInvalidIdentifierError
  +-- UniConstraintError                  (non-retriable violation)
  |     +-- UniEdgeEndpointError          (endpoint lacks the edge type's declared labels)
  |     +-- UniEdgeIdentityError          (SET/REMOVE named other endpoints or type)
  +-- UniConstraintConflictError          (commit-time uniqueness race; retriable)
  +-- UniParseError
  +-- UniQueryError
  |     +-- UniParameterMissingError      (a $param was not supplied)
  |     +-- UniEphemeralWriteError        (write to a return-only vNode/vRelationship; .kind, .id)
  +-- UniTriggerRejectedError             (a before-trigger vetoed the commit; .trigger, .reason)
  +-- UniTypeError
  +-- UniRegexBacktrackLimitError
  +-- UniTransactionError
  |     +-- UniUncommittedWritesError     (operation cannot run with uncommitted writes)
  |     +-- UniTransactionRollbackOnlyError (a statement failed; only rollback() succeeds)
  +-- UniTransactionConflictError / UniTransactionAlreadyCompletedError / UniTransactionExpiredError
  +-- UniCommitTimeoutError
  +-- UniLockTimeoutError                 (FOR UPDATE row lock wait; retriable)
  +-- UniStoreRestoredError               (a snapshot restored, or a property renamed/dropped, since it began; retriable)
  +-- UniWriteStalledError                (write throttle hard limit with compaction disabled)
  +-- UniMemoryLimitExceededError
  +-- UniTimeoutError
  +-- UniGraphComputeIncompleteError      (graph algorithm out of time/iterations/work; .reason, ...)
  +-- UniReadOnlyError
  +-- UniPermissionDeniedError
  |     +-- UniAuthorizationDeniedError   (an authz policy denied it; .reason)
  +-- UniAuthenticationError              (credentials refused; .reason)
  +-- UniWriteContextAlreadyActiveError
  +-- UniCancelledError
  +-- UniStorageError
  +-- UniIOError
  +-- UniInternalError
  +-- UniSnapshotNotFoundError
  +-- UniRestoreBlockedByForksError       (restore_snapshot refused while forks exist)
  +-- UniRestoreBlockedError              (open transaction, publishing load, failed flush; .reason)
  +-- UniPropertyChangeBlockedError       (RENAME/DROP PROPERTY refused; .entity .property .change .blockers)
  +-- UniInvalidArgumentError
  |     +-- UniForkNameInvalidError       (empty / too long / control characters; .reason)
  +-- UniStaleDerivedFactsError
  +-- UniRuleConflictError
  +-- UniHookRejectedError
  +-- UniLocyCompileError
  +-- UniLocyRuntimeError
  +-- UniLocyIncompleteError              (timeout or iteration/depth limit; .reason, ...)
  +-- UniBulkCommitIncompleteError        (committed, publish finishing in background; do not retry)
  +-- UniBulkCommitOutcomeUnknownError    (reopen, then check bulk_load_applied(load_id))
  +-- UniBulkLoadFailedError              (an insert/append failed after taking rows; nothing stored, start a new load; .load_id, .reason)
  +-- UniBulkLoadBlockedByTriggerError    (a sync before-trigger watches the load; .trigger, .target)
  +-- UniBulkLoadUnsupportedError         (backend cannot stage; .reason)
  +-- UniForkNotFoundError / UniForkAlreadyExistsError / UniForkInUseError
  +-- UniForkInflightTxError / UniForkHasChildrenError / UniForkSubtreeInUseError
  +-- UniForkTaggedError                  (drop refused while the fork has tags; .name, .tags)
  +-- UniForkDamagedError                 (files of the fork are not there; .name, .state, .tables, .missing)
  +-- UniForkBudgetExceededError / UniForkLifecycleError (.name, .stage) / UniForkCorruptRegistryError
  +-- UniForkWritesNotYetSupportedError
  +-- UniPluginError                      (plugin refused; .plugin, .reason = snake_case tag)
        +-- UniPluginInitError / UniPluginInUseError / UniPluginDependencyError / UniPluginAbiError
  +-- UniPluginLimitError                 (a guest call stopped at a limit; .plugin, .limit)
```

An error raised behind a boundary raises the class of the error itself, not
`UniQueryError`: a constraint violation inside a `CALL { }` subquery, a
procedure, a batch of `uni.periodic.iterate` or a Locy program's Cypher
command raises `UniConstraintError`, an option a nested procedure refuses
raises `UniInvalidArgumentError`, and so on. `UniQueryError` is for errors
with no more specific class.

---

## 16. Examples

### RAG Pipeline

`db.xervo()` needs a model catalog configured on the builder; a database opened
without one raises "Uni-Xervo runtime is not configured". This catalog uses the
OpenAI provider (reads `OPENAI_API_KEY`); see `references/xervo.md` for local
providers.

```python
import json
from uni_db import UniBuilder, DataType

catalog = json.dumps([
    {"alias": "embed/default", "task": "embed",
     "provider_id": "remote/openai", "model_id": "text-embedding-3-small"},
    {"alias": "llm/default", "task": "generate",
     "provider_id": "remote/openai", "model_id": "gpt-4o-mini"},
])
db = UniBuilder.open("./rag_db").xervo_catalog_from_str(catalog).build()
xervo = db.xervo()

# text-embedding-3-small returns 1536-dimensional vectors
db.schema().label("Document") \
    .property("text", DataType.STRING()).vector("embedding", 1536).apply()

session = db.session()
with session.tx() as tx:
    docs = ["Uni is a graph database.", "Locy is a Datalog rule language."]
    embs = xervo.embed("embed/default", docs)
    for text, emb in zip(docs, embs):
        tx.execute("CREATE (:Document {text: $t, embedding: $e})", {"t": text, "e": emb})
    tx.commit()

qe = xervo.embed("embed/default", ["How does Locy work?"])[0]
result = session.query(
    """MATCH (d:Document)
       WITH d, vector_similarity(d.embedding, $qe) AS score
       WHERE score > 0.5 RETURN d.text, score ORDER BY score DESC LIMIT 5""",
    {"qe": qe},
)
context = "\n".join(row["d.text"] for row in result)
print(xervo.generate_text("llm/default", f"Context:\n{context}\n\nQ: How does Locy work?").text)
```

### Bulk Ingest + Query

```python
from uni_db import Uni, DataType

db = Uni.open("./social_db")
db.schema() \
    .label("Person").property("name", DataType.STRING()).property("age", DataType.INT64()) \
        .index("name", "btree") \
    .done().edge_type("KNOWS", ["Person"], ["Person"]).property("since", DataType.INT32()) \
    .apply()

session = db.session()
with session.tx() as tx:
    with tx.bulk_writer().batch_size(10000).build() as writer:
        vids = writer.insert_vertices("Person", [
            {"name": f"user_{i}", "age": 20 + (i % 50)} for i in range(100_000)
        ])
        writer.insert_edges("KNOWS", [
            (vids[i], vids[(i+1) % len(vids)], {"since": 2020}) for i in range(100_000)
        ])
        writer.commit()
    tx.commit()

for row in session.query("""
    MATCH (a:Person {name: 'user_0'})-[:KNOWS]->(b)-[:KNOWS]->(c)
    WHERE a <> c RETURN DISTINCT c.name LIMIT 10"""):
    print(row["c.name"])
```

### Locy Derivation + Apply

```python
session = db.session()
locy_result = session.locy("""
    CREATE RULE reachable AS
        MATCH (x:Person)-[:KNOWS]->(y:Person)
        YIELD KEY x, KEY y
    CREATE RULE reachable AS
        MATCH (x:Person)-[:KNOWS]->(z:Person)
        WHERE z IS reachable TO y
        YIELD KEY x, KEY y
    CREATE RULE link AS
        MATCH (x:Person)
        WHERE x IS reachable TO y
        DERIVE (x)-[:REACHES]->(y)
    DERIVE link
""")

derived = locy_result.derived_fact_set
if derived and not derived.is_empty():
    with session.tx() as tx:
        tx.apply(derived)
        tx.commit()
```
